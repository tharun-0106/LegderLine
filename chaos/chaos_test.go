package chaos_test

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/tharun-0106/LegderLine/chaos"
	"github.com/tharun-0106/LegderLine/internal/ledger"
)

// testConfig is DefaultConfig pointed at the docker-compose services,
// failing the test if they are not configured (run under `make test`).
func testConfig(t *testing.T) chaos.Config {
	t.Helper()
	cfg := chaos.DefaultConfig()
	cfg.DatabaseURL, cfg.NATSURL = os.Getenv("DATABASE_URL"), os.Getenv("NATS_URL")
	if cfg.DatabaseURL == "" || cfg.NATSURL == "" {
		t.Fatal("DATABASE_URL and NATS_URL must be set; run tests with `make test` (after `make up && make migrate`)")
	}
	root, err := chaos.RepoRoot()
	require.NoError(t, err)
	cfg.MigrationsDir = filepath.Join(root, "migrations")
	cfg.KeepFailedDB = false
	return cfg
}

// requireClean runs seeds and fails on any violation. Each seed ends with
// invariants.Check on its own database (CLAUDE.md rule 7).
func requireClean(t *testing.T, cfg chaos.Config, seeds []uint64) {
	t.Helper()
	results, err := chaos.RunMany(context.Background(), cfg, seeds, 2, nil)
	require.NoError(t, err)
	require.Len(t, results, len(seeds))
	for _, r := range results {
		var b strings.Builder
		chaos.WriteSeedLine(&b, r)
		t.Log(strings.TrimSpace(b.String()))
		require.False(t, r.Failed(), "seed %d failed:\n%s", r.Seed, b.String())
		require.Positive(t, r.Ops)
		require.Equal(t, chaos.WriteModeFor(cfg.WriteMode, r.Seed), r.WriteMode)
		if cfg.LinClients > 0 {
			require.Positive(t, r.LinOps, "seed %d recorded no linearizability history", r.Seed)
			require.Equal(t, cfg.LinAccounts, r.LinHistories)
		}
		if cfg.Tamper {
			require.NotNil(t, r.Tamper, "seed %d applied no journal.tamper", r.Seed)
			require.True(t, r.TamperDetected, "seed %d: journal.tamper %s missed", r.Seed, r.Tamper)
		}
	}
}

// TestFailingSeeds re-runs every seed recorded in chaos/failing_seeds.txt
// as a regression test (ROADMAP M6).
func TestFailingSeeds(t *testing.T) {
	t.Parallel()
	root, err := chaos.RepoRoot()
	require.NoError(t, err)
	seeds, err := chaos.ReadFailingSeeds(filepath.Join(root, chaos.FailingSeedsFile))
	require.NoError(t, err)
	if len(seeds) == 0 {
		t.Skip("no failing seeds recorded")
	}
	requireClean(t, testConfig(t), seeds)
}

// TestSmoke keeps the harness itself working: two small seeds run clean,
// one on each write path.
func TestSmoke(t *testing.T) {
	t.Parallel()
	cfg := testConfig(t)
	cfg.Clients, cfg.OpsPerClient = 4, 8
	require.Equal(t, chaos.WriteAlternate, cfg.WriteMode)
	requireClean(t, cfg, []uint64{1, 2})
}

func TestWriteModeFor(t *testing.T) {
	t.Parallel()
	require.Equal(t, ledger.WriteRowLock, chaos.WriteModeFor(chaos.WriteAlternate, 1))
	require.Equal(t, ledger.WriteSingleWriter, chaos.WriteModeFor(chaos.WriteAlternate, 2))
	require.Equal(t, ledger.WriteSingleWriter, chaos.WriteModeFor("singlewriter", 1))
	require.Equal(t, ledger.WriteRowLock, chaos.WriteModeFor("rowlock", 2))
}

func TestFailingSeedsFile(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "seeds.txt")
	seeds, err := chaos.ReadFailingSeeds(path)
	require.NoError(t, err)
	require.Empty(t, seeds, "a missing file has no seeds")

	require.NoError(t, os.WriteFile(path, []byte("# header\n\n7\n"), 0o600))
	require.NoError(t, chaos.RecordFailingSeeds(path, []uint64{3, 7, 3}))
	require.NoError(t, chaos.RecordFailingSeeds(path, []uint64{7}))
	seeds, err = chaos.ReadFailingSeeds(path)
	require.NoError(t, err)
	require.Equal(t, []uint64{7, 3}, seeds)
}

func TestScheduleIsDeterministic(t *testing.T) {
	t.Parallel()
	require.Equal(t, chaos.Schedule(42), chaos.Schedule(42))
	for p, prob := range chaos.Schedule(42) {
		require.True(t, prob > 0 && prob <= 1, "%s: %v", p, prob)
	}
	// Over many seeds every point is scheduled.
	seen := map[string]bool{}
	for s := uint64(1); s <= 50; s++ {
		for p := range chaos.Schedule(s) {
			seen[string(p)] = true
		}
	}
	require.Len(t, seen, len(chaos.Points))
}
