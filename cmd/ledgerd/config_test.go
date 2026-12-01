package main

import (
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/tharun-0106/LegderLine/internal/ledger"
)

func envMap(m map[string]string) func(string) string {
	return func(k string) string { return m[k] }
}

func TestLoadConfig(t *testing.T) {
	t.Parallel()
	const dsn = "postgres://db:5432/x"
	tests := []struct {
		name    string
		env     map[string]string
		noDB    bool // leave DATABASE_URL unset; otherwise it is set to dsn
		want    config
		wantErr string
	}{
		{name: "missing DATABASE_URL", noDB: true, wantErr: "DATABASE_URL: required"},
		{
			name: "defaults",
			env:  nil,
			want: config{Addr: ":8080", LogLevel: slog.LevelInfo, ShutdownTimeout: 10 * time.Second,
				SweeperInterval: time.Second, SweeperBatch: 100,
				SealInterval: 10 * time.Second, SealSegmentSize: 1000,
				IdempotencyCleanupInterval: time.Hour, IdempotencyCleanupBatch: 1000,
				PSPTimeout: 5 * time.Second, PaymentHoldTimeout: 24 * time.Hour,
				RecoveryInterval: 5 * time.Second, RecoveryBatch: 100,
				OutboxStream: "LEDGERLINE_EVENTS", OutboxSubjectPrefix: "ledgerline.events",
				OutboxRelayInterval: time.Second, OutboxRelayBatch: 100, OutboxClaimTimeout: 30 * time.Second,
				WriteMode: ledger.WriteRowLock, LedgerShards: 2, LedgerBatchSize: 100},
		},
		{
			name: "overrides",
			env: map[string]string{"LEDGERD_ADDR": "127.0.0.1:9000", "LOG_LEVEL": "debug", "SHUTDOWN_TIMEOUT": "3s",
				"SWEEPER_INTERVAL": "250ms", "SWEEPER_BATCH": "7",
				"SEAL_INTERVAL": "1m", "SEAL_SEGMENT_SIZE": "64",
				"IDEMPOTENCY_CLEANUP_INTERVAL": "5m", "IDEMPOTENCY_CLEANUP_BATCH": "50",
				"PSP_URL": "http://psp:9000", "PSP_TIMEOUT": "2s", "PAYMENT_HOLD_TIMEOUT": "1h",
				"RECOVERY_INTERVAL": "30s", "RECOVERY_BATCH": "10",
				"NATS_URL": "nats://n:4222", "OUTBOX_STREAM": "S", "OUTBOX_SUBJECT_PREFIX": "p",
				"OUTBOX_RELAY_INTERVAL": "2s", "OUTBOX_RELAY_BATCH": "5", "OUTBOX_CLAIM_TIMEOUT": "1m",
				"LEDGER_WRITE_MODE": "singlewriter", "LEDGER_SHARDS": "3", "LEDGER_BATCH_SIZE": "17"},
			want: config{Addr: "127.0.0.1:9000", LogLevel: slog.LevelDebug, ShutdownTimeout: 3 * time.Second,
				SweeperInterval: 250 * time.Millisecond, SweeperBatch: 7,
				SealInterval: time.Minute, SealSegmentSize: 64,
				IdempotencyCleanupInterval: 5 * time.Minute, IdempotencyCleanupBatch: 50,
				PSPURL: "http://psp:9000", PSPTimeout: 2 * time.Second, PaymentHoldTimeout: time.Hour,
				RecoveryInterval: 30 * time.Second, RecoveryBatch: 10,
				NATSURL: "nats://n:4222", OutboxStream: "S", OutboxSubjectPrefix: "p",
				OutboxRelayInterval: 2 * time.Second, OutboxRelayBatch: 5, OutboxClaimTimeout: time.Minute,
				WriteMode: ledger.WriteSingleWriter, LedgerShards: 3, LedgerBatchSize: 17},
		},
		{
			name: "log level is case-insensitive",
			env:  map[string]string{"LOG_LEVEL": "WARN"},
			want: config{Addr: ":8080", LogLevel: slog.LevelWarn, ShutdownTimeout: 10 * time.Second,
				SweeperInterval: time.Second, SweeperBatch: 100,
				SealInterval: 10 * time.Second, SealSegmentSize: 1000,
				IdempotencyCleanupInterval: time.Hour, IdempotencyCleanupBatch: 1000,
				PSPTimeout: 5 * time.Second, PaymentHoldTimeout: 24 * time.Hour,
				RecoveryInterval: 5 * time.Second, RecoveryBatch: 100,
				OutboxStream: "LEDGERLINE_EVENTS", OutboxSubjectPrefix: "ledgerline.events",
				OutboxRelayInterval: time.Second, OutboxRelayBatch: 100, OutboxClaimTimeout: 30 * time.Second,
				WriteMode: ledger.WriteRowLock, LedgerShards: 2, LedgerBatchSize: 100},
		},
		{name: "bad log level", env: map[string]string{"LOG_LEVEL": "loud"}, wantErr: "LOG_LEVEL"},
		{name: "bad duration", env: map[string]string{"SHUTDOWN_TIMEOUT": "ten"}, wantErr: "SHUTDOWN_TIMEOUT"},
		{name: "zero duration", env: map[string]string{"SHUTDOWN_TIMEOUT": "0s"}, wantErr: "must be positive"},
		{name: "negative duration", env: map[string]string{"SHUTDOWN_TIMEOUT": "-1s"}, wantErr: "must be positive"},
		{name: "bad sweeper interval", env: map[string]string{"SWEEPER_INTERVAL": "often"}, wantErr: "SWEEPER_INTERVAL"},
		{name: "zero sweeper interval", env: map[string]string{"SWEEPER_INTERVAL": "0s"}, wantErr: "SWEEPER_INTERVAL: must be positive"},
		{name: "bad sweeper batch", env: map[string]string{"SWEEPER_BATCH": "lots"}, wantErr: "SWEEPER_BATCH"},
		{name: "zero sweeper batch", env: map[string]string{"SWEEPER_BATCH": "0"}, wantErr: "SWEEPER_BATCH"},
		{name: "zero seal interval", env: map[string]string{"SEAL_INTERVAL": "0s"}, wantErr: "SEAL_INTERVAL: must be positive"},
		{name: "bad seal segment size", env: map[string]string{"SEAL_SEGMENT_SIZE": "-3"}, wantErr: "SEAL_SEGMENT_SIZE"},
		{name: "bad cleanup interval", env: map[string]string{"IDEMPOTENCY_CLEANUP_INTERVAL": "-1m"}, wantErr: "IDEMPOTENCY_CLEANUP_INTERVAL: must be positive"},
		{name: "zero psp timeout", env: map[string]string{"PSP_TIMEOUT": "0s"}, wantErr: "PSP_TIMEOUT: must be positive"},
		{name: "bad hold timeout", env: map[string]string{"PAYMENT_HOLD_TIMEOUT": "a day"}, wantErr: "PAYMENT_HOLD_TIMEOUT"},
		{name: "bad recovery interval", env: map[string]string{"RECOVERY_INTERVAL": "-5s"}, wantErr: "RECOVERY_INTERVAL: must be positive"},
		{name: "bad recovery batch", env: map[string]string{"RECOVERY_BATCH": "x"}, wantErr: "RECOVERY_BATCH"},
		{name: "zero relay interval", env: map[string]string{"OUTBOX_RELAY_INTERVAL": "0s"}, wantErr: "OUTBOX_RELAY_INTERVAL: must be positive"},
		{name: "bad relay batch", env: map[string]string{"OUTBOX_RELAY_BATCH": "-1"}, wantErr: "OUTBOX_RELAY_BATCH"},
		{name: "bad claim timeout", env: map[string]string{"OUTBOX_CLAIM_TIMEOUT": "soon"}, wantErr: "OUTBOX_CLAIM_TIMEOUT"},
		{name: "bad write mode", env: map[string]string{"LEDGER_WRITE_MODE": "fast"}, wantErr: "LEDGER_WRITE_MODE"},
		{name: "zero shards", env: map[string]string{"LEDGER_SHARDS": "0"}, wantErr: "LEDGER_SHARDS"},
		{name: "bad batch size", env: map[string]string{"LEDGER_BATCH_SIZE": "big"}, wantErr: "LEDGER_BATCH_SIZE"},
		{name: "bad cleanup batch", env: map[string]string{"IDEMPOTENCY_CLEANUP_BATCH": "0"}, wantErr: "IDEMPOTENCY_CLEANUP_BATCH"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			env := map[string]string{}
			for k, v := range tc.env {
				env[k] = v
			}
			if !tc.noDB {
				env["DATABASE_URL"] = dsn
			}
			got, err := loadConfig(envMap(env))
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			tc.want.DatabaseURL = dsn
			require.Equal(t, tc.want, got)
		})
	}
}
