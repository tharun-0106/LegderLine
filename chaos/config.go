package chaos

import (
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/tharun-0106/LegderLine/internal/ledger"
)

// WriteAlternate runs odd seeds on the rowlock write path and even seeds on
// the singlewriter path, so both paths face the same chaos runs (ROADMAP
// M9) and each seed's path is reproducible.
const WriteAlternate = "alternate"

// Shard settings of a singlewriter seed: few, small shards, so the workload
// both batches and crosses shards.
const (
	chaosShards    = 4
	chaosBatchSize = 16
)

// WriteModeFor returns the ledger write mode seed runs in under mode
// (rowlock, singlewriter or WriteAlternate).
func WriteModeFor(mode string, seed uint64) ledger.WriteMode {
	if mode == WriteAlternate {
		if seed%2 == 0 {
			return ledger.WriteSingleWriter
		}
		return ledger.WriteRowLock
	}
	return ledger.WriteMode(mode)
}

// Config configures chaos runs.
type Config struct {
	// DatabaseURL is the admin connection (the main database); each seed
	// gets its own clone of TemplateDB on the same server.
	DatabaseURL string
	// NATSURL is the JetStream server; each seed gets its own stream.
	NATSURL string
	// MigrationsDir is where goose's migrations live, to check that the
	// template is current.
	MigrationsDir string

	// Clients run concurrently; each performs OpsPerClient operations.
	Clients      int
	OpsPerClient int
	// MaxAttempts bounds how often a client re-sends an indeterminate
	// request with the same key before leaving it to the settle phase.
	MaxAttempts int

	// Dilation is how much faster than real time the fake clock runs, so
	// that leases (30s), holds and webhook delays play out within a run.
	Dilation int
	// PSPTimeout is the payment service's real-time PSP client timeout.
	PSPTimeout time.Duration
	// HoldTimeout is how long a payment's pending transfer reserves funds,
	// in fake time. It must outlast the workload plus settling.
	HoldTimeout time.Duration
	// SettleTimeout bounds, in real time, how long the system may take to
	// settle once the workload stopped; whatever is left is a violation.
	SettleTimeout time.Duration
	// LinClients run alongside the workload's clients, each performing
	// LinOpsPerClient single-account operations on LinAccounts accounts of
	// their own; their histories are checked for linearizability (ROADMAP
	// M7). LinClients = 0 turns the check off. LinTimeout bounds the check
	// of one account's history; LinFailureDir, if set, receives an HTML
	// visualisation of each non-linearizable history.
	LinClients, LinAccounts, LinOpsPerClient int
	LinTimeout                               time.Duration
	LinFailureDir                            string

	// Tamper applies one journal.tamper per seed once its checks pass,
	// and fails the seed unless both ledger.Verify and invariant I8 catch
	// it (ROADMAP M8).
	Tamper bool

	// WriteMode is the ledger write path: "rowlock", "singlewriter" or
	// WriteAlternate.
	WriteMode string

	// MaxConns bounds each seed's connection pool.
	MaxConns int32
	// KeepFailedDB keeps a failing seed's database for inspection.
	KeepFailedDB bool

	Log *slog.Logger
}

// DefaultConfig returns the configuration `make chaos` uses. The URLs and
// MigrationsDir are left for the caller.
func DefaultConfig() Config {
	return Config{
		Clients: 8, OpsPerClient: 20, MaxAttempts: 6,
		Dilation: 10, PSPTimeout: time.Second, HoldTimeout: time.Hour,
		SettleTimeout: 90 * time.Second, MaxConns: 12, KeepFailedDB: true,
		LinClients: 4, LinAccounts: 2, LinOpsPerClient: 40, LinTimeout: 10 * time.Second,
		Tamper: true, WriteMode: WriteAlternate,
		Log: slog.New(slog.DiscardHandler),
	}
}

func (c Config) validate() error {
	switch {
	case c.DatabaseURL == "":
		return errors.New("chaos: DatabaseURL is required (DATABASE_URL)")
	case c.NATSURL == "":
		return errors.New("chaos: NATSURL is required (NATS_URL)")
	case c.MigrationsDir == "":
		return errors.New("chaos: MigrationsDir is required")
	case c.Clients < 1 || c.OpsPerClient < 1 || c.MaxAttempts < 1:
		return errors.New("chaos: Clients, OpsPerClient and MaxAttempts must be positive")
	case c.Dilation < 1:
		return errors.New("chaos: Dilation must be at least 1")
	case c.PSPTimeout <= 0 || c.HoldTimeout <= 0 || c.SettleTimeout <= 0:
		return errors.New("chaos: timeouts must be positive")
	case c.LinClients < 0 || c.LinOpsPerClient < 0:
		return errors.New("chaos: LinClients and LinOpsPerClient must not be negative")
	case c.LinClients > 0 && (c.LinAccounts < 1 || c.LinTimeout <= 0):
		return errors.New("chaos: the linearizability check needs LinAccounts ≥ 1 and a positive LinTimeout")
	case c.MaxConns < 4:
		return errors.New("chaos: MaxConns must be at least 4")
	}
	if c.WriteMode != WriteAlternate {
		if _, err := ledger.ParseWriteMode(c.WriteMode); err != nil || c.WriteMode == "" {
			return fmt.Errorf("chaos: WriteMode must be %q, %q or %q, got %q",
				ledger.WriteRowLock, ledger.WriteSingleWriter, WriteAlternate, c.WriteMode)
		}
	}
	if c.Log == nil {
		return errors.New("chaos: Log is required")
	}
	return nil
}
