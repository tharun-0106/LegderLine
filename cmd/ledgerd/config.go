package main

import (
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"time"

	"github.com/tharun-0106/LegderLine/internal/ledger"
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
	// SealInterval is how often the sealer seals full journal segments
	// (SEAL_INTERVAL, Go duration, default 10s).
	SealInterval time.Duration
	// SealSegmentSize is how many journal entries one sealed segment holds
	// (SEAL_SEGMENT_SIZE, positive integer, default 1000).
	SealSegmentSize int
	// IdempotencyCleanupInterval is how often keys older than the 7-day
	// retention are deleted (IDEMPOTENCY_CLEANUP_INTERVAL, Go duration,
	// default 1h).
	IdempotencyCleanupInterval time.Duration
	// IdempotencyCleanupBatch is how many keys one cleanup statement deletes
	// (IDEMPOTENCY_CLEANUP_BATCH, positive integer, default 1000).
	IdempotencyCleanupBatch int
	// PSPURL is the PSP's base URL (PSP_URL). Empty starts the in-process
	// mock PSP on a loopback port, sending webhooks back to ledgerd.
	PSPURL string
	// PSPTimeout bounds each PSP call; a call that runs out is
	// indeterminate (PSP_TIMEOUT, Go duration, default 5s).
	PSPTimeout time.Duration
	// PaymentHoldTimeout is how long a payment's pending transfer reserves
	// funds (PAYMENT_HOLD_TIMEOUT, Go duration in whole seconds, default 24h).
	PaymentHoldTimeout time.Duration
	// RecoveryInterval is how often the recovery worker looks for stalled
	// payments (RECOVERY_INTERVAL, Go duration, default 5s).
	RecoveryInterval time.Duration
	// RecoveryBatch is how many stalled payments one pass handles
	// (RECOVERY_BATCH, positive integer, default 100).
	RecoveryBatch int
	// NATSURL is the NATS server with JetStream (NATS_URL). Empty runs no
	// outbox relay and no consumer: events wait in the outbox, which is safe.
	NATSURL string
	// OutboxStream is the JetStream stream events are published to
	// (OUTBOX_STREAM, default LEDGERLINE_EVENTS).
	OutboxStream string
	// OutboxSubjectPrefix prefixes each event's subject, "<prefix>.<type>"
	// (OUTBOX_SUBJECT_PREFIX, default ledgerline.events).
	OutboxSubjectPrefix string
	// OutboxRelayInterval is how often the relay looks for unpublished
	// events (OUTBOX_RELAY_INTERVAL, Go duration, default 1s).
	OutboxRelayInterval time.Duration
	// OutboxRelayBatch is how many events one relay claim takes
	// (OUTBOX_RELAY_BATCH, positive integer, default 100).
	OutboxRelayBatch int
	// OutboxClaimTimeout is how long a relay's claim on events lasts; a
	// crashed relay's events are published again after it
	// (OUTBOX_CLAIM_TIMEOUT, Go duration, default 30s).
	OutboxClaimTimeout time.Duration
	// WriteMode is how transfers are created (LEDGER_WRITE_MODE: rowlock |
	// singlewriter, default rowlock; DESIGN §6).
	WriteMode ledger.WriteMode
	// LedgerShards is the number of shard writers in singlewriter mode; each
	// holds a pool connection while it runs a batch (LEDGER_SHARDS, positive
	// integer, default 2).
	LedgerShards int
	// LedgerBatchSize is the most transfers one shard transaction applies in
	// singlewriter mode (LEDGER_BATCH_SIZE, positive integer, default 100).
	LedgerBatchSize int
}

const (
	defaultAddr            = ":8080"
	defaultShutdownTimeout = 10 * time.Second
	defaultSweeperInterval = time.Second
	defaultSweeperBatch    = 100
	defaultSealInterval    = 10 * time.Second
	defaultSealSegmentSize = 1000

	defaultIdempotencyCleanupInterval = time.Hour
	defaultIdempotencyCleanupBatch    = 1000

	defaultPSPTimeout         = 5 * time.Second
	defaultPaymentHoldTimeout = 24 * time.Hour
	defaultRecoveryInterval   = 5 * time.Second
	defaultRecoveryBatch      = 100

	defaultOutboxStream        = "LEDGERLINE_EVENTS"
	defaultOutboxSubjectPrefix = "ledgerline.events"
	defaultOutboxRelayInterval = time.Second
	defaultOutboxRelayBatch    = 100
	defaultOutboxClaimTimeout  = 30 * time.Second
)

func loadConfig(getenv func(string) string) (config, error) {
	cfg := config{
		Addr:            defaultAddr,
		LogLevel:        slog.LevelInfo,
		ShutdownTimeout: defaultShutdownTimeout,
		SweeperInterval: defaultSweeperInterval,
		SweeperBatch:    defaultSweeperBatch,
		SealInterval:    defaultSealInterval,
		SealSegmentSize: defaultSealSegmentSize,

		IdempotencyCleanupInterval: defaultIdempotencyCleanupInterval,
		IdempotencyCleanupBatch:    defaultIdempotencyCleanupBatch,

		PSPTimeout:         defaultPSPTimeout,
		PaymentHoldTimeout: defaultPaymentHoldTimeout,
		RecoveryInterval:   defaultRecoveryInterval,
		RecoveryBatch:      defaultRecoveryBatch,

		OutboxStream:        defaultOutboxStream,
		OutboxSubjectPrefix: defaultOutboxSubjectPrefix,
		OutboxRelayInterval: defaultOutboxRelayInterval,
		OutboxRelayBatch:    defaultOutboxRelayBatch,
		OutboxClaimTimeout:  defaultOutboxClaimTimeout,

		WriteMode:       ledger.WriteRowLock,
		LedgerShards:    ledger.DefaultShards,
		LedgerBatchSize: ledger.DefaultBatchSize,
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
		{"SEAL_INTERVAL", &cfg.SealInterval},
		{"IDEMPOTENCY_CLEANUP_INTERVAL", &cfg.IdempotencyCleanupInterval},
		{"PSP_TIMEOUT", &cfg.PSPTimeout},
		{"PAYMENT_HOLD_TIMEOUT", &cfg.PaymentHoldTimeout},
		{"RECOVERY_INTERVAL", &cfg.RecoveryInterval},
		{"OUTBOX_RELAY_INTERVAL", &cfg.OutboxRelayInterval},
		{"OUTBOX_CLAIM_TIMEOUT", &cfg.OutboxClaimTimeout},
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
		{"SEAL_SEGMENT_SIZE", &cfg.SealSegmentSize},
		{"IDEMPOTENCY_CLEANUP_BATCH", &cfg.IdempotencyCleanupBatch},
		{"RECOVERY_BATCH", &cfg.RecoveryBatch},
		{"OUTBOX_RELAY_BATCH", &cfg.OutboxRelayBatch},
		{"LEDGER_SHARDS", &cfg.LedgerShards},
		{"LEDGER_BATCH_SIZE", &cfg.LedgerBatchSize},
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
	mode, err := ledger.ParseWriteMode(getenv("LEDGER_WRITE_MODE"))
	if err != nil {
		return config{}, fmt.Errorf("LEDGER_WRITE_MODE: %w", err)
	}
	cfg.WriteMode = mode
	cfg.PSPURL = getenv("PSP_URL")
	cfg.NATSURL = getenv("NATS_URL")
	if v := getenv("OUTBOX_STREAM"); v != "" {
		cfg.OutboxStream = v
	}
	if v := getenv("OUTBOX_SUBJECT_PREFIX"); v != "" {
		cfg.OutboxSubjectPrefix = v
	}
	cfg.DatabaseURL = getenv("DATABASE_URL")
	if cfg.DatabaseURL == "" {
		return config{}, errors.New("DATABASE_URL: required")
	}
	return cfg, nil
}
