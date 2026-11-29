package main

import (
	"fmt"
	"log/slog"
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
}

const (
	defaultAddr            = ":8080"
	defaultShutdownTimeout = 10 * time.Second
)

func loadConfig(getenv func(string) string) (config, error) {
	cfg := config{
		Addr:            defaultAddr,
		LogLevel:        slog.LevelInfo,
		ShutdownTimeout: defaultShutdownTimeout,
	}
	if v := getenv("LEDGERD_ADDR"); v != "" {
		cfg.Addr = v
	}
	if v := getenv("LOG_LEVEL"); v != "" {
		if err := cfg.LogLevel.UnmarshalText([]byte(v)); err != nil {
			return config{}, fmt.Errorf("LOG_LEVEL: %w", err)
		}
	}
	if v := getenv("SHUTDOWN_TIMEOUT"); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil {
			return config{}, fmt.Errorf("SHUTDOWN_TIMEOUT: %w", err)
		}
		if d <= 0 {
			return config{}, fmt.Errorf("SHUTDOWN_TIMEOUT: must be positive, got %s", d)
		}
		cfg.ShutdownTimeout = d
	}
	return cfg, nil
}
