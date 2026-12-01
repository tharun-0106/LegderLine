package chaos_test

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/tharun-0106/LegderLine/chaos"
	"github.com/tharun-0106/LegderLine/internal/faults"
	"github.com/tharun-0106/LegderLine/internal/ledger"
)

// syntheticResults are two clean seeds and one failing one; no database
// is involved, so this test needs no invariants.Check.
func syntheticResults() []chaos.Result {
	return []chaos.Result{
		{
			Seed: 1, WriteMode: ledger.WriteRowLock, Ops: 160, Requests: 200, Unresolved: 3,
			Payments: map[string]int{"succeeded": 50, "failed": 5},
			Faults:   map[faults.Point]int{faults.APICrashPreRPC: 2, faults.RelayCrash: 1, faults.JournalTamper: 1},
			LinOps:   160, LinHistories: 2, WorkerRestarts: 2, RelayRestarts: 1,
			Tamper: &chaos.TamperCase{Kind: chaos.TamperAmount, Seq: 10}, TamperDetected: true,
		},
		{
			Seed: 2, WriteMode: ledger.WriteSingleWriter, Ops: 160, Requests: 210,
			Payments: map[string]int{"succeeded": 40, "failed": 6},
			Faults:   map[faults.Point]int{faults.APICrashPostRPC: 3, faults.JournalTamper: 1},
			LinOps:   150, LinHistories: 2,
			Tamper: &chaos.TamperCase{Kind: chaos.TamperDelete, Seq: 4}, TamperDetected: false,
		},
		{
			Seed: 3, WriteMode: ledger.WriteRowLock, Ops: 10,
			Violations: []string{"I1: something", "linearizability: account x"},
			Err:        errors.New("boom"),
		},
	}
}

func TestSummarize(t *testing.T) {
	t.Parallel()
	s := chaos.Summarize(syntheticResults(), 90*time.Second)
	require.Equal(t, 3, s.Seeds)
	require.Equal(t, 2, s.Violations)
	require.Equal(t, 1, s.HarnessErrors)
	require.Equal(t, []uint64{3}, s.Failing)
	require.Equal(t, map[string]int{"rowlock": 2, "singlewriter": 1}, s.WriteModes)
	require.Equal(t, int64(330), s.Ops)
	require.Equal(t, map[string]int{"succeeded": 90, "failed": 11}, s.Payments)
	require.Equal(t, 1, s.LinViols)
	require.Equal(t, 310, s.LinOps)
	require.Equal(t, 1, s.Detected[chaos.TamperAmount])
	require.Equal(t, 0, s.Detected[chaos.TamperDelete])
	require.Equal(t, 1, s.Tampered[chaos.TamperDelete])
	require.Equal(t, 3, s.Faults[faults.APICrashPostRPC])
}

func TestMarkdown(t *testing.T) {
	t.Parallel()
	cfg := chaos.DefaultConfig()
	date := time.Date(2026, 12, 1, 10, 30, 0, 0, time.UTC)
	md := chaos.Markdown(chaos.Summarize(syntheticResults(), 90*time.Second), cfg, 4, date)

	require.True(t, strings.HasPrefix(md, chaos.BeginMarker+"\n"))
	require.True(t, strings.HasSuffix(md, chaos.EndMarker+"\n"))
	for _, want := range []string{
		"`make chaos SEEDS=3` on 2026-12-01 10:30 UTC, in 1m30s",
		"| Seeds run | 3 (rowlock 2, singlewriter 1) |",
		"| Invariant and contract violations (I1–I8, client checks) | **2** |",
		"| Failing seeds | 3 |",
		"| Payments settled / left pending | failed 11, succeeded 90 / **0** |",
		"| Journal tampering detected | **1 / 2** |",
		"| `api.crash.post_rpc` | 3 |",
		"| `psp.timeout` | 0 (never fired) |",
		"amount 1/1",
		"delete 0/1",
		"odd seeds rowlock, even seeds singlewriter",
	} {
		require.Contains(t, md, want)
	}

	// Written twice into a file holding the bench section: one chaos
	// section, bench section untouched.
	path := filepath.Join(t.TempDir(), "RESULTS.md")
	bench := "<!-- bench:begin -->\nbench\n<!-- bench:end -->\n"
	require.NoError(t, os.WriteFile(path, []byte("# R\n\n"+chaos.BeginMarker+"\n"+chaos.EndMarker+"\n\n"+bench), 0o600))
	require.NoError(t, chaos.WriteResults(path, md))
	require.NoError(t, chaos.WriteResults(path, md))
	got, err := os.ReadFile(path) //nolint:gosec // G304: test temp file
	require.NoError(t, err)
	require.Equal(t, "# R\n\n"+md+"\n"+bench, string(got))
}
