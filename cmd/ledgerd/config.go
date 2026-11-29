package main

import (
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"time"
)

// config is ledgerd's runtime configuration, read from the environment.
type config struct {
	// Addr is the HTTP listen address (LEDGERD_ADDR, default ":8080").
	Addr string
	// LogLevel is the minimum slog level (LOG_LEVEL: debug|info|warn|error, default info).
	LogLevel slog.Level
	// ShutdownTimeout bounds graceful shutdown (SHUTDOWN_TIMEOUT, Go duration, default 10s).
	ShutdownTimeout time.Duration
	// DatabaseURL is the Postgres connection string (DATABASE_URL, required).
	// pgxpool options such as pool_max_conns may be given as URL parameters.
	// It contains credentials, so it is never logged.
	DatabaseURL string
	// SweeperInterval is how often the expiry sweeper looks for due pending
	// transfers (SWEEPER_INTERVAL, Go duration, default 1s).
	SweeperInterval time.Duration
	// SweeperBatch is how many due transfers the sweeper selects per query
	// (SWEEPER_BATCH, positive integer, default 100).
	SweeperBatch int
	// IdempotencyCleanupInterval is how often keys older than the 7-day
	// retention are deleted (IDEMPOTENCY_CLEANUP_INTERVAL, Go duration,
	// default 1h).
	IdempotencyCleanupInterval time.Duration
	// IdempotencyCleanupBatch is how many keys one cleanup statement deletes
	// (IDEMPOTENCY_CLEANUP_BATCH, positive integer, default 1000).
	IdempotencyCleanupBatch int
}

const (
	defaultAddr            = ":8080"
	defaultShutdownTimeout = 10 * time.Second
	defaultSweeperInterval = time.Second
	defaultSweeperBatch    = 100

	defaultIdempotencyCleanupInterval = time.Hour
	defaultIdempotencyCleanupBatch    = 1000
)

func loadConfig(getenv func(string) string) (config, error) {
	cfg := config{
		Addr:            defaultAddr,
		LogLevel:        slog.LevelInfo,
		ShutdownTimeout: defaultShutdownTimeout,
		SweeperInterval: defaultSweeperInterval,
		SweeperBatch:    defaultSweeperBatch,

		IdempotencyCleanupInterval: defaultIdempotencyCleanupInterval,
		IdempotencyCleanupBatch:    defaultIdempotencyCleanupBatch,
	}
	if v := getenv("LEDGERD_ADDR"); v != "" {
		cfg.Addr = v
	}
	if v := getenv("LOG_LEVEL"); v != "" {
		if err := cfg.LogLevel.UnmarshalText([]byte(v)); err != nil {
			return config{}, fmt.Errorf("LOG_LEVEL: %w", err)
		}
	}
	for _, d := range []struct {
		name string
		dst  *time.Duration
	}{
		{"SHUTDOWN_TIMEOUT", &cfg.ShutdownTimeout},
		{"SWEEPER_INTERVAL", &cfg.SweeperInterval},
		{"IDEMPOTENCY_CLEANUP_INTERVAL", &cfg.IdempotencyCleanupInterval},
	} {
		v := getenv(d.name)
		if v == "" {
			continue
		}
		dur, err := time.ParseDuration(v)
		if err != nil {
			return config{}, fmt.Errorf("%s: %w", d.name, err)
		}
		if dur <= 0 {
			return config{}, fmt.Errorf("%s: must be positive, got %s", d.name, dur)
		}
		*d.dst = dur
	}
	for _, b := range []struct {
		name string
		dst  *int
	}{
		{"SWEEPER_BATCH", &cfg.SweeperBatch},
		{"IDEMPOTENCY_CLEANUP_BATCH", &cfg.IdempotencyCleanupBatch},
	} {
		v := getenv(b.name)
		if v == "" {
			continue
		}
		n, err := strconv.Atoi(v)
		if err != nil || n < 1 {
			return config{}, fmt.Errorf("%s: must be a positive integer, got %q", b.name, v)
		}
		*b.dst = n
	}
	cfg.DatabaseURL = getenv("DATABASE_URL")
	if cfg.DatabaseURL == "" {
		return config{}, errors.New("DATABASE_URL: required")
	}
	return cfg, nil
}
