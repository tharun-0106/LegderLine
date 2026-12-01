package testdb

import (
	"log/slog"
	"os"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/tharun-0106/LegderLine/internal/clock"
	"github.com/tharun-0106/LegderLine/internal/ledger"
)

// WriteModeEnv names the environment variable that selects the ledger
// write mode the suites run in. `make test` runs the database-backed suites
// once in rowlock (unset) and once with LEDGER_WRITE_MODE=singlewriter, so
// both write paths pass the same tests (ROADMAP M9).
const WriteModeEnv = "LEDGER_WRITE_MODE"

// WriteMode returns the write mode selected by WriteModeEnv, failing the
// test on an unknown value.
func WriteMode(t testing.TB) ledger.WriteMode {
	t.Helper()
	mode, err := ledger.ParseWriteMode(os.Getenv(WriteModeEnv))
	if err != nil {
		t.Fatal(err)
	}
	return mode
}

// Ledger returns a ledger on pool in the WriteModeEnv mode, closed when
// the test ends. Singlewriter ledgers get few, small shards, so that tests
// exercise both batching and cross-shard transfers.
func Ledger(t testing.TB, pool *pgxpool.Pool, clk clock.Clock, log *slog.Logger) *ledger.Ledger {
	t.Helper()
	l, err := ledger.Open(pool, clk, log, ledger.Options{WriteMode: WriteMode(t), Shards: 4, BatchSize: 32})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(l.Close)
	return l
}
