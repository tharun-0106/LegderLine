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

	"github.com/tharun-0106/LegderLine/internal/clock"
	"github.com/tharun-0106/LegderLine/internal/faults"
	"github.com/tharun-0106/LegderLine/internal/idempotency"
	"github.com/tharun-0106/LegderLine/internal/ledger"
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
	led := ledger.New(pool, clk, log)
	sweeper, err := ledger.NewSweeper(led, cfg.SweeperInterval, cfg.SweeperBatch, log)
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
	log.Info("listening", "addr", ln.Addr().String())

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

	// Stop the workers when serve returns, for whatever reason, and wait for
	// them before the deferred pool.Close. An expiry, cleanup or recovery
	// cut off by the cancel rolls back and is retried after restart.
	workCtx, stopWorkers := context.WithCancel(ctx)
	var wg sync.WaitGroup
	wg.Go(func() { sweeper.Run(workCtx) })
	wg.Go(func() { cleaner.Run(workCtx) })
	wg.Go(func() { recovery.Run(workCtx) })
	defer func() {
		stopWorkers()
		wg.Wait()
	}()
	h := newRouterWith(routerConfig{ledger: led, keys: keys, payments: pay, log: log})
	return serve(ctx, ln, h, cfg.ShutdownTimeout, log)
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
