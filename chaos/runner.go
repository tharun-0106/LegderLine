package chaos

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/tharun-0106/LegderLine/internal/faults"
	"github.com/tharun-0106/LegderLine/internal/ledger"
)

// Result is one seed's run.
type Result struct {
	Seed uint64
	// WriteMode is the ledger write path the seed ran on.
	WriteMode ledger.WriteMode
	Duration  time.Duration
	// Workload and Settle are how long those phases took.
	Workload, Settle time.Duration
	// Ops is how many operations the clients started, Requests how many
	// HTTP requests they sent, and Unresolved how many operations were
	// still indeterminate after the clients' retries (the settle phase
	// resolves them).
	Ops, Requests, Unresolved int64
	// Outcomes counts the definite answers the clients got, by status
	// and error code.
	Outcomes map[string]int
	// Payments counts payments by final status.
	Payments map[string]int
	// Faults counts the faults that fired, by point.
	Faults map[faults.Point]int
	// WorkerRestarts counts restarts of the workers after api crashes;
	// RelayRestarts counts relays replaced after relay crashes.
	WorkerRestarts, RelayRestarts int64
	// LinOps is how many operations the linearizability histories hold,
	// and LinHistories how many per-account histories were checked.
	LinOps, LinHistories int
	// Tamper is the journal.tamper applied after the checks (nil if
	// none), and TamperDetected whether both verifiers caught it.
	Tamper         *TamperCase
	TamperDetected bool
	// Violations are broken invariants, contract breaks and
	// non-linearizable histories.
	Violations []string
	// KeptDB names the seed's database when it was kept after a failure.
	KeptDB string
	// Err is a failure of the harness itself, not of the system.
	Err error
}

// Failed reports whether the seed found a violation or could not run.
func (r Result) Failed() bool { return len(r.Violations) > 0 || r.Err != nil }

// Run runs one seed: a fresh database and deployment, the workload, the
// settle phase, then every invariant (CLAUDE.md rule 7).
func Run(ctx context.Context, cfg Config, js jetstream.JetStream, runID string, seed uint64) (res Result) {
	start := time.Now()
	res.Seed, res.WriteMode = seed, WriteModeFor(cfg.WriteMode, seed)
	defer func() { res.Duration = time.Since(start) }()

	e, err := newEnv(ctx, cfg, js, runID, seed)
	if err != nil {
		res.Err = err
		return res
	}
	w := newWorkload(e)
	if err := w.setup(ctx); err != nil {
		res.Err = err
		e.close(context.WithoutCancel(ctx), !cfg.KeepFailedDB)
		if cfg.KeepFailedDB {
			res.KeptDB = e.dbName
		}
		return res
	}
	began := time.Now()
	w.run(ctx)
	res.Workload = time.Since(began)
	began = time.Now()
	if err := e.settle(ctx); err != nil {
		res.Err = err
	}
	res.Settle = time.Since(began)
	// Nothing may write while the state is checked. Seal what the sealer
	// left, so the checks cover as many manifests as possible.
	e.quiet()
	if res.Err == nil {
		if _, err := e.ledger.SealAvailable(ctx, sealSegment); err != nil {
			res.Violations = append(res.Violations, "sealer: "+err.Error())
		}
	}
	if res.Err == nil {
		var vs []string
		vs, res.Err = e.check(ctx)
		res.Violations = append(res.Violations, vs...)
	}
	if res.Err == nil && cfg.LinClients > 0 {
		var lc linCheck
		lc, res.Err = e.checkLin(ctx, w.lin)
		res.LinOps, res.LinHistories = lc.ops, lc.histories
		res.Violations = append(res.Violations, lc.violations...)
	}
	res.Violations = append(w.violations, res.Violations...)
	// The tamper damages the database for good, so it runs last, and only
	// on a clean one: its expected report assumes an intact chain.
	if res.Err == nil && cfg.Tamper && len(res.Violations) == 0 {
		var vs []string
		vs, res.Err = e.tamper(ctx, &res)
		res.Violations = append(res.Violations, vs...)
	}
	res.Ops, res.Requests, res.Unresolved = w.ops.Load(), w.requests.Load(), w.unresolved.Load()
	res.Outcomes = w.outcomes
	res.Faults = e.inj.seeded.Counts()
	if res.Tamper != nil {
		res.Faults[faults.JournalTamper]++
	}
	res.WorkerRestarts, res.RelayRestarts = e.workers.restarts.Load(), e.workers.relays.Load()
	if res.Err == nil {
		res.Payments, res.Err = e.paymentsByStatus(ctx)
	}

	keep := res.Failed() && cfg.KeepFailedDB
	if keep {
		res.KeptDB = e.dbName
	}
	e.close(context.WithoutCancel(ctx), !keep)
	return res
}

func (e *env) paymentsByStatus(ctx context.Context) (map[string]int, error) {
	rows, err := e.pool.Query(ctx, `SELECT status, count(*) FROM payments GROUP BY status`)
	if err != nil {
		return nil, fmt.Errorf("chaos: payments by status: %w", err)
	}
	defer rows.Close()
	out := map[string]int{}
	for rows.Next() {
		var s string
		var n int
		if err := rows.Scan(&s, &n); err != nil {
			return nil, fmt.Errorf("chaos: payments by status: %w", err)
		}
		out[s] = n
	}
	return out, rows.Err()
}

// RunMany runs seeds, up to parallel at a time, and calls report with each
// result as it finishes. It returns the results ordered by seed. An error
// means the harness could not start (no template, no NATS); a seed's own
// failure is in its Result.
func RunMany(ctx context.Context, cfg Config, seeds []uint64, parallel int, report func(Result)) ([]Result, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	if parallel < 1 {
		parallel = 1
	}
	if err := checkTemplate(ctx, cfg.DatabaseURL, cfg.MigrationsDir); err != nil {
		return nil, err
	}
	nc, err := nats.Connect(cfg.NATSURL, nats.Name("ledgerline-chaos"), nats.Timeout(5*time.Second))
	if err != nil {
		return nil, fmt.Errorf("chaos: nats: %w", err)
	}
	defer nc.Close()
	js, err := jetstream.New(nc)
	if err != nil {
		return nil, fmt.Errorf("chaos: jetstream: %w", err)
	}
	runID, err := newRunID()
	if err != nil {
		return nil, err
	}

	results := make([]Result, len(seeds))
	next := make(chan int)
	var mu sync.Mutex
	var wg sync.WaitGroup
	for range parallel {
		wg.Go(func() {
			for i := range next {
				r := Run(ctx, cfg, js, runID, seeds[i])
				results[i] = r
				if report != nil {
					mu.Lock()
					report(r)
					mu.Unlock()
				}
			}
		})
	}
	for i := range seeds {
		if ctx.Err() != nil {
			break
		}
		next <- i
	}
	close(next)
	wg.Wait()
	sort.SliceStable(results, func(i, j int) bool { return results[i].Seed < results[j].Seed })
	return results, ctx.Err()
}

// newRunID names a run's databases and streams, so concurrent runs (say,
// `make chaos` beside `make test`) never collide.
func newRunID() (string, error) {
	b := make([]byte, 4)
	if _, err := rand.Read(b); err != nil {
		return "", fmt.Errorf("chaos: run id: %w", err)
	}
	return hex.EncodeToString(b), nil
}
