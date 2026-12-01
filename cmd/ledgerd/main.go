// Command ledgerd is the Ledgerline HTTP service.
package main

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"sync"
	"syscall"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"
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

func main() {
	if err := runMain(); err != nil {
		_, _ = fmt.Fprintln(os.Stderr, "ledgerd:", err)
		os.Exit(1)
	}
}

func runMain() error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	return run(ctx, os.Getenv, os.Stdout)
}

// run loads config from getenv, logs JSON to stdout and serves HTTP until ctx
// is cancelled.
func run(ctx context.Context, getenv func(string) string, stdout io.Writer) error {
	cfg, err := loadConfig(getenv)
	if err != nil {
		return fmt.Errorf("config: %w", err)
	}
	log := slog.New(slog.NewJSONHandler(stdout, &slog.HandlerOptions{Level: cfg.LogLevel}))

	pool, err := pgxpool.New(ctx, cfg.DatabaseURL)
	if err != nil {
		return fmt.Errorf("database: %w", err)
	}
	defer pool.Close()
	if err := pool.Ping(ctx); err != nil {
		return fmt.Errorf("database ping: %w", err)
	}
	clk := clock.Real{}
	led, err := ledger.Open(pool, clk, log, ledger.Options{
		WriteMode: cfg.WriteMode, Shards: cfg.LedgerShards, BatchSize: cfg.LedgerBatchSize,
	})
	if err != nil {
		return err
	}
	// Runs after the server and workers have stopped (deferred later) and
	// before pool.Close (deferred earlier).
	defer led.Close()
	sweeper, err := ledger.NewSweeper(led, cfg.SweeperInterval, cfg.SweeperBatch, log)
	if err != nil {
		return err
	}
	sealer, err := ledger.NewSealer(led, cfg.SealInterval, cfg.SealSegmentSize, log)
	if err != nil {
		return err
	}
	keys := idempotency.NewStore(pool, clk, log)
	cleaner, err := idempotency.NewCleaner(keys, cfg.IdempotencyCleanupInterval, cfg.IdempotencyCleanupBatch, log)
	if err != nil {
		return err
	}

	var lc net.ListenConfig
	ln, err := lc.Listen(ctx, "tcp", cfg.Addr)
	if err != nil {
		return fmt.Errorf("listen %s: %w", cfg.Addr, err)
	}
	log.Info("listening", "addr", ln.Addr().String(), "write_mode", led.WriteMode())

	pspURL := cfg.PSPURL
	if pspURL == "" {
		mockPSP, stopMock, err := startMockPSP(ctx, clk, ln.Addr(), log)
		if err != nil {
			_ = ln.Close()
			return err
		}
		defer stopMock()
		pspURL = mockPSP
	}
	pay, err := payments.New(pool, led, psp.NewHTTPClient(pspURL, cfg.PSPTimeout), clk, log,
		payments.Options{HoldTimeout: cfg.PaymentHoldTimeout})
	if err != nil {
		_ = ln.Close()
		return err
	}
	recovery, err := payments.NewRecovery(pay, keys, cfg.RecoveryInterval, cfg.RecoveryBatch, log)
	if err != nil {
		_ = ln.Close()
		return err
	}

	var eventWorkers []func(context.Context)
	if cfg.NATSURL == "" {
		log.Warn("NATS_URL is empty: no outbox relay or consumer runs; events wait in the outbox")
	} else {
		workers, closeNATS, err := startEvents(ctx, cfg, pool, clk, log)
		if err != nil {
			_ = ln.Close()
			return err
		}
		defer closeNATS() // after the workers below have stopped
		eventWorkers = workers
	}

	// Stop the workers when serve returns, for whatever reason, and wait for
	// them before the deferred pool.Close. An expiry, cleanup, recovery,
	// seal, relay pass or consumed event cut off by the cancel rolls back
	// and is retried after restart.
	workCtx, stopWorkers := context.WithCancel(ctx)
	var wg sync.WaitGroup
	wg.Go(func() { sweeper.Run(workCtx) })
	wg.Go(func() { sealer.Run(workCtx) })
	wg.Go(func() { cleaner.Run(workCtx) })
	wg.Go(func() { recovery.Run(workCtx) })
	for _, w := range eventWorkers {
		wg.Go(func() { w(workCtx) })
	}
	defer func() {
		stopWorkers()
		wg.Wait()
	}()
	h := httpapi.NewRouter(httpapi.Config{Ledger: led, Keys: keys, Payments: pay, Log: log})
	return serve(ctx, ln, h, cfg.ShutdownTimeout, log)
}

// startEvents connects to NATS, makes sure the event stream exists, and
// returns the outbox relay and the notifications consumer as workers, plus
// a function that closes the connection. NATS must be reachable at start;
// later outages are retried by the client and the relay (DESIGN §4).
func startEvents(ctx context.Context, cfg config, pool *pgxpool.Pool, clk clock.Clock, log *slog.Logger) ([]func(context.Context), func(), error) {
	nc, err := nats.Connect(cfg.NATSURL, nats.Name("ledgerd"), nats.MaxReconnects(-1))
	if err != nil {
		return nil, nil, fmt.Errorf("nats: %w", err)
	}
	fail := func(err error) ([]func(context.Context), func(), error) {
		nc.Close()
		return nil, nil, err
	}
	js, err := jetstream.New(nc)
	if err != nil {
		return fail(fmt.Errorf("jetstream: %w", err))
	}
	stream, err := outbox.EnsureStream(ctx, js, cfg.OutboxStream, cfg.OutboxSubjectPrefix)
	if err != nil {
		return fail(err)
	}
	relay, err := outbox.NewRelay(pool, outbox.NewJetStreamPublisher(js), clk, faults.Noop{},
		log.With("component", "outbox_relay"), outbox.RelayOptions{
			SubjectPrefix: cfg.OutboxSubjectPrefix, Interval: cfg.OutboxRelayInterval,
			Batch: cfg.OutboxRelayBatch, ClaimTimeout: cfg.OutboxClaimTimeout,
		})
	if err != nil {
		return fail(err)
	}
	cons, err := notifications.Subscribe(ctx, stream, cfg.OutboxSubjectPrefix)
	if err != nil {
		return fail(err)
	}
	h := notifications.NewHandler(pool, clk, log.With("component", "notifications"))
	log.Info("outbox relay and notifications consumer started", "stream", cfg.OutboxStream)
	return []func(context.Context){
		relay.Run,
		func(ctx context.Context) { h.Run(ctx, cons, outbox.ConsumeOptions{}) },
	}, nc.Close, nil
}

// startMockPSP serves the in-process mock PSP (DESIGN §11) on a loopback
// port, with no faults, sending webhooks to ledgerd at addr. It returns
// the PSP's URL and a function that stops it.
func startMockPSP(ctx context.Context, clk clock.Clock, addr net.Addr, log *slog.Logger) (string, func(), error) {
	port := 0
	if tcp, ok := addr.(*net.TCPAddr); ok {
		port = tcp.Port
	}
	p := mock.New(mock.Options{
		Clock: clk, Faults: faults.Noop{}, Log: log.With("component", "mock_psp"),
		WebhookURL: fmt.Sprintf("http://127.0.0.1:%d/v1/webhooks/psp", port),
	})
	srv, err := mock.Serve(ctx, p)
	if err != nil {
		return "", nil, err
	}
	log.Info("mock psp started", "url", srv.URL)
	return srv.URL, func() {
		_ = srv.Close()
		p.Close()
	}, nil
}
