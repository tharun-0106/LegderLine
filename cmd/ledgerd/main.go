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
	"github.com/tharun-0106/LegderLine/internal/idempotency"
	"github.com/tharun-0106/LegderLine/internal/ledger"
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

	// Stop the workers when serve returns, for whatever reason, and wait for
	// them before the deferred pool.Close. An expiry or cleanup cut off by
	// the cancel rolls back and is retried after restart.
	workCtx, stopWorkers := context.WithCancel(ctx)
	var wg sync.WaitGroup
	wg.Go(func() { sweeper.Run(workCtx) })
	wg.Go(func() { cleaner.Run(workCtx) })
	defer func() {
		stopWorkers()
		wg.Wait()
	}()
	return serve(ctx, ln, newRouter(led, keys, log), cfg.ShutdownTimeout, log)
}
