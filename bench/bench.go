package bench

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"math"
	mrand "math/rand/v2"
	"net/url"
	"slices"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/tharun-0106/LegderLine/internal/clock"
	"github.com/tharun-0106/LegderLine/internal/invariants"
	"github.com/tharun-0106/LegderLine/internal/ledger"
	"github.com/tharun-0106/LegderLine/internal/testdb"
)

// Config configures a benchmark.
type Config struct {
	// DatabaseURL is the admin connection; each run clones the migrated
	// template (testdb.TemplateDB) on the same server and drops it after.
	DatabaseURL string
	// Modes are the write paths to measure, Skews the hot-account write
	// skews in percent: the share of transfers that credit the one hot
	// account. Every mode runs at every skew.
	Modes []ledger.WriteMode
	Skews []int
	// Concurrency is the number of closed-loop clients.
	Concurrency int
	// Warmup is discarded; Duration is measured.
	Warmup, Duration time.Duration
	// Accounts is the number of funded wallets besides the hot account.
	Accounts int
	// Shards and BatchSize configure the singlewriter path.
	Shards, BatchSize int
	// Seed seeds the clients' account and amount choices.
	Seed uint64
}

// DefaultConfig is what `make bench` runs; DatabaseURL is left to the
// caller.
func DefaultConfig() Config {
	return Config{
		Modes:       []ledger.WriteMode{ledger.WriteRowLock, ledger.WriteSingleWriter},
		Skews:       []int{0, 50, 90},
		Concurrency: 64,
		Warmup:      3 * time.Second,
		Duration:    15 * time.Second,
		Accounts:    1000,
		Shards:      ledger.DefaultShards,
		BatchSize:   ledger.DefaultBatchSize,
		Seed:        1,
	}
}

func (c Config) validate() error {
	switch {
	case c.DatabaseURL == "":
		return errors.New("bench: DatabaseURL is required (DATABASE_URL)")
	case len(c.Modes) == 0 || len(c.Skews) == 0:
		return errors.New("bench: at least one mode and one skew are required")
	case c.Concurrency < 1 || c.Accounts < 2:
		return errors.New("bench: Concurrency must be ≥ 1 and Accounts ≥ 2")
	case c.Duration <= 0 || c.Warmup < 0:
		return errors.New("bench: Duration must be positive and Warmup not negative")
	case c.Shards < 1 || c.BatchSize < 1:
		return errors.New("bench: Shards and BatchSize must be positive")
	}
	for _, m := range c.Modes {
		if _, err := ledger.ParseWriteMode(string(m)); err != nil || m == "" {
			return fmt.Errorf("bench: unknown write mode %q", m)
		}
	}
	for _, s := range c.Skews {
		if s < 0 || s > 100 {
			return fmt.Errorf("bench: skew %d is not a percentage", s)
		}
	}
	return nil
}

// Result is one measured run.
type Result struct {
	Mode        ledger.WriteMode
	Skew        int
	Concurrency int
	// Transfers succeeded and Errors failed among the operations started
	// in the measured window.
	Transfers, Errors int64
	// Throughput is Transfers per second of the measured window.
	Throughput float64
	// Latencies of the successful transfers, nearest-rank percentiles.
	P50, P99, P999 time.Duration
}

// Run measures every mode at every skew, one fresh database per run, and
// calls progress after each. It stops at the first error.
func Run(ctx context.Context, cfg Config, progress func(Result)) ([]Result, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	var out []Result
	for _, skew := range cfg.Skews {
		for _, mode := range cfg.Modes {
			r, err := runOne(ctx, cfg, mode, skew)
			if err != nil {
				return out, fmt.Errorf("bench: %s at %d%% skew: %w", mode, skew, err)
			}
			out = append(out, r)
			if progress != nil {
				progress(r)
			}
		}
	}
	return out, nil
}

// fundingPerWallet keeps every wallet far from insufficient_funds: a run
// moves at most 100 per transfer.
const fundingPerWallet = 1_000_000_000_000

func runOne(ctx context.Context, cfg Config, mode ledger.WriteMode, skew int) (_ Result, err error) {
	pool, drop, err := freshDB(ctx, cfg.DatabaseURL, int32(cfg.Concurrency+cfg.Shards+4)) //nolint:gosec // G115: small config values
	if err != nil {
		return Result{}, err
	}
	defer func() {
		if derr := drop(); err == nil {
			err = derr
		}
	}()

	l, err := ledger.Open(pool, clock.Real{}, slog.New(slog.DiscardHandler),
		ledger.Options{WriteMode: mode, Shards: cfg.Shards, BatchSize: cfg.BatchSize})
	if err != nil {
		return Result{}, err
	}
	defer l.Close()

	hot, wallets, err := setup(ctx, l, cfg.Accounts)
	if err != nil {
		return Result{}, fmt.Errorf("setup: %w", err)
	}

	start := time.Now()
	from, until := start.Add(cfg.Warmup), start.Add(cfg.Warmup+cfg.Duration)
	type tally struct {
		lat    []time.Duration
		errors int64
		first  error
	}
	tallies := make([]tally, cfg.Concurrency)
	var wg sync.WaitGroup
	for c := range cfg.Concurrency {
		wg.Go(func() {
			rng := mrand.New(mrand.NewPCG(cfg.Seed, uint64(c))) //nolint:gosec // G115: c ≥ 0
			t := &tallies[c]
			for ctx.Err() == nil {
				t0 := time.Now()
				if !t0.Before(until) {
					return
				}
				_, _, err := l.CreateTransfer(ctx, pick(rng, hot, wallets, skew))
				if t0.Before(from) {
					continue
				}
				if err != nil {
					t.errors++
					if t.first == nil {
						t.first = err
					}
					continue
				}
				t.lat = append(t.lat, time.Since(t0))
			}
		})
	}
	wg.Wait()
	if err := ctx.Err(); err != nil {
		return Result{}, err
	}

	r := Result{Mode: mode, Skew: skew, Concurrency: cfg.Concurrency}
	var lat []time.Duration
	var firstErr error
	for _, t := range tallies {
		lat = append(lat, t.lat...)
		r.Errors += t.errors
		if firstErr == nil {
			firstErr = t.first
		}
	}
	if firstErr != nil {
		return Result{}, fmt.Errorf("%d transfers failed, first: %w", r.Errors, firstErr)
	}
	slices.Sort(lat)
	r.Transfers = int64(len(lat))
	r.Throughput = float64(r.Transfers) / cfg.Duration.Seconds()
	r.P50, r.P99, r.P999 = Percentile(lat, 0.50), Percentile(lat, 0.99), Percentile(lat, 0.999)

	// The benchmark must not have bought its speed with correctness.
	if err := invariants.Check(ctx, pool); err != nil {
		return Result{}, fmt.Errorf("invariants after the run: %w", err)
	}
	return r, nil
}

// pick chooses the next transfer: with probability skew% a wallet pays the
// hot account, otherwise one wallet pays another.
func pick(rng *mrand.Rand, hot ledger.Account, wallets []ledger.Account, skew int) ledger.NewTransfer {
	n := len(wallets)
	from := rng.IntN(n)
	to := hot
	if rng.IntN(100) >= skew {
		to = wallets[(from+1+rng.IntN(n-1))%n]
	}
	return ledger.NewTransfer{
		ID: uuid.New(), DebitAccount: wallets[from].ID, CreditAccount: to.ID,
		Amount: 1 + rng.Int64N(100), Currency: "INR",
	}
}

// setup creates the hot account and n wallets funded from an
// allow-negative source. It is not measured.
func setup(ctx context.Context, l *ledger.Ledger, n int) (hot ledger.Account, wallets []ledger.Account, err error) {
	src, err := l.CreateAccount(ctx, ledger.NewAccount{Currency: "INR", NormalBalance: ledger.NormalCredit, AllowNegative: true})
	if err != nil {
		return hot, nil, err
	}
	if hot, err = l.CreateAccount(ctx, ledger.NewAccount{Currency: "INR", NormalBalance: ledger.NormalCredit}); err != nil {
		return hot, nil, err
	}
	wallets = make([]ledger.Account, n)
	errs := make(chan error, n)
	var wg sync.WaitGroup
	sem := make(chan struct{}, 16)
	for i := range wallets {
		wg.Go(func() {
			sem <- struct{}{}
			defer func() { <-sem }()
			w, err := l.CreateAccount(ctx, ledger.NewAccount{Currency: "INR", NormalBalance: ledger.NormalCredit})
			if err == nil {
				_, _, err = l.CreateTransfer(ctx, ledger.NewTransfer{ID: uuid.New(), DebitAccount: src.ID,
					CreditAccount: w.ID, Amount: fundingPerWallet, Currency: "INR"})
			}
			wallets[i] = w
			errs <- err
		})
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			return hot, nil, err
		}
	}
	return hot, wallets, nil
}

// Percentile returns the nearest-rank p-quantile of sorted (0 if empty).
func Percentile(sorted []time.Duration, p float64) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	rank := int(math.Ceil(p * float64(len(sorted))))
	return sorted[min(max(rank, 1), len(sorted))-1]
}

// freshDB clones the migrated template into a new database and connects
// to it; drop closes the pool and drops the database.
func freshDB(ctx context.Context, baseURL string, conns int32) (*pgxpool.Pool, func() error, error) {
	var b [6]byte
	if _, err := rand.Read(b[:]); err != nil {
		return nil, nil, err
	}
	name := "ledgerline_bench_" + hex.EncodeToString(b[:])
	if err := testdb.Clone(ctx, baseURL, name); err != nil {
		return nil, nil, err
	}
	dropDB := func() error {
		conn, err := pgx.Connect(context.WithoutCancel(ctx), baseURL)
		if err != nil {
			return fmt.Errorf("drop %s: %w", name, err)
		}
		defer func() { _ = conn.Close(context.WithoutCancel(ctx)) }()
		if _, err := conn.Exec(context.WithoutCancel(ctx), `DROP DATABASE IF EXISTS `+pgx.Identifier{name}.Sanitize()+` WITH (FORCE)`); err != nil {
			return fmt.Errorf("drop %s: %w", name, err)
		}
		return nil
	}
	u, err := url.Parse(baseURL)
	if err != nil {
		return nil, nil, errors.Join(fmt.Errorf("parse database url: %w", err), dropDB())
	}
	u.Path = "/" + name
	pcfg, err := pgxpool.ParseConfig(u.String())
	if err != nil {
		return nil, nil, errors.Join(fmt.Errorf("parse database url: %w", err), dropDB())
	}
	pcfg.MaxConns = conns
	pool, err := pgxpool.NewWithConfig(ctx, pcfg)
	if err != nil {
		return nil, nil, errors.Join(fmt.Errorf("connect %s: %w", name, err), dropDB())
	}
	return pool, func() error {
		pool.Close()
		return dropDB()
	}, nil
}
