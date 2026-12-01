package chaos

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/tharun-0106/LegderLine/internal/clock"
	"github.com/tharun-0106/LegderLine/internal/faults"
	"github.com/tharun-0106/LegderLine/internal/httpapi"
	"github.com/tharun-0106/LegderLine/internal/idempotency"
	"github.com/tharun-0106/LegderLine/internal/ledger"
	"github.com/tharun-0106/LegderLine/internal/notifications"
	"github.com/tharun-0106/LegderLine/internal/outbox"
	"github.com/tharun-0106/LegderLine/internal/payments"
	"github.com/tharun-0106/LegderLine/internal/psp"
	"github.com/tharun-0106/LegderLine/internal/psp/mock"
)

// epoch is where every seed's fake clock starts.
var epoch = time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)

// Worker timing, in fake time.
const (
	recoveryInterval = 5 * time.Second
	sweeperInterval  = 5 * time.Second
	sealInterval     = time.Second
	sealSegment      = 64 // small, so every seed seals several segments
	relayInterval    = time.Second
	cleanerInterval  = time.Hour
	claimTimeout     = 30 * time.Second
	webhookDelay     = 20 * time.Second
	pspLatency       = 2 * time.Second
	workerBatch      = 50
	clockTick        = 20 * time.Millisecond // real time per clock step
)

// env is one seed's in-process deployment: its own database, ledgerd's
// HTTP API on a loopback port, a mock PSP and the background workers.
type env struct {
	seed   uint64
	cfg    Config
	log    *slog.Logger
	dbName string

	pool  *pgxpool.Pool
	clock *clock.Fake
	inj   *injector

	ledger *ledger.Ledger
	keys   *idempotency.Store
	svc    *payments.Service
	psp    *mock.PSP
	pspSrv *mock.Server
	srv    *http.Server
	srvErr chan error
	url    string

	js     jetstream.JetStream
	stream string
	prefix string
	cons   jetstream.Consumer

	workers *supervisor

	idMu  sync.Mutex
	idNth map[string]int

	stopClock func()
}

// newEnv builds the deployment for seed. The caller must call close.
func newEnv(ctx context.Context, cfg Config, js jetstream.JetStream, runID string, seed uint64) (_ *env, err error) {
	e := &env{seed: seed, cfg: cfg, log: cfg.Log.With("seed", seed), js: js, idNth: map[string]int{}}
	defer func() {
		if err != nil {
			e.close(context.WithoutCancel(ctx), true)
		}
	}()

	e.dbName = fmt.Sprintf("ledgerline_chaos_%s_%d", runID, seed)
	if err := cloneDB(ctx, cfg.DatabaseURL, e.dbName); err != nil {
		return e, err
	}
	dbURL, err := withDB(cfg.DatabaseURL, e.dbName)
	if err != nil {
		return e, err
	}
	pcfg, err := pgxpool.ParseConfig(dbURL)
	if err != nil {
		return e, fmt.Errorf("chaos: parse database url: %w", err)
	}
	pcfg.MaxConns = cfg.MaxConns
	if e.pool, err = pgxpool.NewWithConfig(ctx, pcfg); err != nil {
		return e, fmt.Errorf("chaos: connect to %s: %w", e.dbName, err)
	}

	seeded, err := faults.NewSeeded(seed, Schedule(seed))
	if err != nil {
		return e, err
	}
	e.inj = &injector{seeded: seeded}
	e.clock = clock.NewFake(epoch)
	e.stopClock = driveClock(e.clock, time.Duration(cfg.Dilation)*clockTick)

	if e.ledger, err = ledger.Open(e.pool, e.clock, e.log, ledger.Options{
		WriteMode: WriteModeFor(cfg.WriteMode, seed), Shards: chaosShards, BatchSize: chaosBatchSize,
	}); err != nil {
		return e, err
	}
	e.keys = idempotency.NewStore(e.pool, e.clock, e.log)

	// The mock PSP sends webhooks to the API, which is not listening yet.
	e.psp = mock.New(mock.Options{
		Clock: e.clock, Faults: e.inj, Latency: pspLatency, WebhookDelay: webhookDelay,
		Log: e.log.With("component", "mock_psp"),
	})
	if e.pspSrv, err = mock.Serve(ctx, e.psp); err != nil {
		return e, err
	}
	e.svc, err = payments.New(e.pool, e.ledger, psp.NewHTTPClient(e.pspSrv.URL, cfg.PSPTimeout), e.clock, e.log,
		payments.Options{HoldTimeout: cfg.HoldTimeout, Faults: e.inj, NewPaymentID: e.paymentID})
	if err != nil {
		return e, err
	}

	var lc net.ListenConfig
	ln, err := lc.Listen(ctx, "tcp", "127.0.0.1:0")
	if err != nil {
		return e, fmt.Errorf("chaos: listen: %w", err)
	}
	e.url = "http://" + ln.Addr().String()
	e.srv = &http.Server{
		Handler:           httpapi.NewRouter(httpapi.Config{Ledger: e.ledger, Keys: e.keys, Payments: e.svc, Log: e.log}),
		ReadHeaderTimeout: 5 * time.Second,
		ErrorLog:          slog.NewLogLogger(slog.DiscardHandler, slog.LevelError),
	}
	e.srvErr = make(chan error, 1)
	go func() { e.srvErr <- e.srv.Serve(ln) }()
	e.psp.SetWebhookURL(e.url + "/v1/webhooks/psp")

	id := fmt.Sprintf("%s_%d", runID, seed)
	e.stream, e.prefix = "CHAOS_"+id, "chaos"+id
	stream, err := outbox.EnsureStream(ctx, js, e.stream, e.prefix)
	if err != nil {
		return e, err
	}
	if e.cons, err = notifications.Subscribe(ctx, stream, e.prefix); err != nil {
		return e, err
	}

	e.workers = &supervisor{env: e}
	e.inj.setOnCrash(e.workers.crash)
	e.workers.start(ctx)
	return e, nil
}

// paymentID derives a payment's ID from the seed and the request, so the
// mock PSP's faults, decided by charge key = payment ID, follow the seed.
// nth counts creations per key: a correct build creates one payment per
// key, while a broken one still gets distinct IDs (and is caught by I4)
// rather than a primary-key clash that hides the bug.
func (e *env) paymentID(merchantID, key string) uuid.UUID {
	e.idMu.Lock()
	k := merchantID + "\x00" + key
	n := e.idNth[k]
	e.idNth[k] = n + 1
	e.idMu.Unlock()
	return uuid.NewSHA1(uuid.NameSpaceOID, fmt.Appendf(nil, "ledgerline-chaos/%d/%s/%s/%d", e.seed, merchantID, key, n))
}

// quiet stops everything that writes: the workers, the API (cutting off
// webhooks still on their way) and the mock PSP. It is idempotent.
func (e *env) quiet() {
	if e.workers != nil {
		e.workers.stop()
	}
	if e.srv != nil {
		// Shutdown waits for running handlers, such as a webhook, so
		// nothing writes once quiet returns.
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		if e.srv.Shutdown(ctx) != nil {
			_ = e.srv.Close()
		}
		cancel()
		if err := <-e.srvErr; !errors.Is(err, http.ErrServerClosed) {
			e.log.Warn("chaos: api server stopped with an error", "error", err)
		}
		e.srv = nil
	}
	if e.psp != nil {
		e.psp.Close()
	}
	if e.pspSrv != nil {
		_ = e.pspSrv.Close()
		e.pspSrv = nil
	}
}

// close tears the deployment down and drops the database if drop.
func (e *env) close(ctx context.Context, drop bool) {
	e.quiet()
	if e.stopClock != nil {
		e.stopClock()
	}
	if e.ledger != nil {
		e.ledger.Close()
	}
	if e.pool != nil {
		e.pool.Close()
	}
	if e.stream != "" {
		_ = e.js.DeleteStream(ctx, e.stream)
	}
	if drop && e.dbName != "" {
		if err := dropDB(ctx, e.cfg.DatabaseURL, e.dbName); err != nil {
			e.log.WarnContext(ctx, "dropping seed database failed", "db", e.dbName, "error", err)
		}
	}
}

// driveClock advances clk by step every clockTick of real time until the
// returned stop function is called.
func driveClock(clk *clock.Fake, step time.Duration) (stop func()) {
	done := make(chan struct{})
	finished := make(chan struct{})
	go func() {
		defer close(finished)
		t := time.NewTicker(clockTick)
		defer t.Stop()
		for {
			select {
			case <-done:
				return
			case <-t.C:
				clk.Advance(step)
			}
		}
	}()
	return func() {
		close(done)
		<-finished
	}
}

// supervisor runs ledgerd's background workers: payment recovery, the
// expiry sweeper, the journal sealer, the idempotency cleaner, the outbox
// relay and the notifications consumer. A crashed relay is replaced by a fresh one; an
// api crash restarts every worker with fresh instances, dropping their
// in-memory state, as a restarted process would.
type supervisor struct {
	env *env

	mu       sync.Mutex
	ctx      context.Context
	cancel   context.CancelFunc
	wg       sync.WaitGroup
	stopped  bool
	restarts atomic.Int64 // worker-set restarts after api crashes
	relays   atomic.Int64 // relay restarts after relay crashes
}

func (s *supervisor) start(parent context.Context) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.ctx = context.WithoutCancel(parent)
	s.launchLocked()
}

// launchLocked starts a fresh set of workers.
func (s *supervisor) launchLocked() {
	e := s.env
	ctx, cancel := context.WithCancel(s.ctx)
	s.cancel = cancel
	log := e.log.With("component", "worker")
	run := func(f func(context.Context)) { s.wg.Go(func() { f(ctx) }) }

	if rec, err := payments.NewRecovery(e.svc, e.keys, recoveryInterval, workerBatch, log); err == nil {
		run(rec.Run)
	}
	if sw, err := ledger.NewSweeper(e.ledger, sweeperInterval, workerBatch, log); err == nil {
		run(sw.WithFaults(e.inj).Run)
	}
	if se, err := ledger.NewSealer(e.ledger, sealInterval, sealSegment, log); err == nil {
		run(se.Run)
	}
	if cl, err := idempotency.NewCleaner(e.keys, cleanerInterval, workerBatch, log); err == nil {
		run(cl.Run)
	}
	run(func(ctx context.Context) {
		for ctx.Err() == nil {
			r, err := outbox.NewRelay(e.pool, outbox.NewJetStreamPublisher(e.js), e.clock, e.inj, log,
				outbox.RelayOptions{SubjectPrefix: e.prefix, Interval: relayInterval, Batch: workerBatch, ClaimTimeout: claimTimeout})
			if err != nil {
				return
			}
			r.Run(ctx) // returns on cancel or after an injected crash
			if ctx.Err() == nil {
				s.relays.Add(1)
			}
		}
	})
	h := notifications.NewHandler(e.pool, e.clock, log)
	run(func(ctx context.Context) {
		h.Run(ctx, e.cons, outbox.ConsumeOptions{MaxWait: 200 * time.Millisecond, RetryDelay: 50 * time.Millisecond})
	})
}

// crash restarts the workers. It runs inside the crashing request, so the
// restart happens on its own goroutine.
func (s *supervisor) crash() {
	s.restarts.Add(1)
	go func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		if s.stopped {
			return
		}
		s.cancel()
		s.wg.Wait()
		s.launchLocked()
	}()
}

func (s *supervisor) stop() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopped {
		return
	}
	s.stopped = true
	if s.cancel != nil {
		s.cancel()
	}
	s.wg.Wait()
}

// errSettle is reported when the system did not settle in time.
var errSettle = errors.New("did not settle")
