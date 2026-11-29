package ledger_test

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/tharun-0106/LegderLine/internal/clock"
	"github.com/tharun-0106/LegderLine/internal/ledger"
)

// sweepEpoch is earlier than any other test's clock, so these tests'
// global scans for due transfers never expire another test's transfers.
var sweepEpoch = time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC)

// newSweepLedger returns a ledger whose clock is at sweepEpoch, after
// expiring transfers left pending near sweepEpoch by an earlier failed run.
func newSweepLedger(t *testing.T) (*ledger.Ledger, *pgxpool.Pool, *clock.Fake) {
	t.Helper()
	l, pool, clk := newLedgerAt(t, sweepEpoch.Add(24*time.Hour))
	for {
		n, err := l.ExpireDue(context.Background(), 100)
		require.NoError(t, err)
		if n == 0 {
			break
		}
	}
	clk.Set(sweepEpoch)
	return l, pool, clk
}

// TestSweeper runs its subtests one at a time: they share sweepEpoch.
func TestSweeper(t *testing.T) {
	t.Parallel()

	t.Run("ExpireDue in batches", func(t *testing.T) {
		l, pool, clk := newSweepLedger(t)
		ctx := context.Background()
		w, dst := funded(t, l, 10_000), wallet(t, l)

		var due, notDue []ledger.Transfer
		for i := range 7 {
			due = append(due, mustTransfer(t, l, pending(w, dst, 100, int64(60+i))))
		}
		for range 2 {
			notDue = append(notDue, mustTransfer(t, l, pending(w, dst, 100, 3600)))
		}

		n, err := l.ExpireDue(ctx, 3)
		require.NoError(t, err)
		require.Equal(t, 0, n, "nothing is due yet")

		clk.Advance(2 * time.Minute)
		for _, want := range []int{3, 3, 1, 0} {
			n, err := l.ExpireDue(ctx, 3)
			require.NoError(t, err)
			require.Equal(t, want, n)
		}
		for _, tr := range due {
			require.Equal(t, ledger.StatusExpired, statusOf(t, pool, tr.ID))
		}
		for _, tr := range notDue {
			require.Equal(t, ledger.StatusPending, statusOf(t, pool, tr.ID))
		}
		require.Equal(t, int64(200), account(t, l, w.ID).DebitsPending)
		require.Equal(t, int64(10_000-200), available(t, l, w.ID))

		_, err = l.ExpireDue(ctx, 0)
		requireCode(t, err, ledger.CodeValidationFailed)
		requireInvariants(t, pool)
	})

	t.Run("Run expires on ticks", func(t *testing.T) {
		l, pool, clk := newSweepLedger(t)
		w, dst := funded(t, l, 10_000), wallet(t, l)
		var due []ledger.Transfer
		for range 3 {
			due = append(due, mustTransfer(t, l, pending(w, dst, 100, 30)))
		}
		later := mustTransfer(t, l, pending(w, dst, 100, 12*3600))

		s, err := ledger.NewSweeper(l, 10*time.Second, 2, slog.New(slog.DiscardHandler))
		require.NoError(t, err)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		done := make(chan struct{})
		go func() {
			s.Run(ctx)
			close(done)
		}()
		require.Eventually(t, func() bool { return clk.Waiters() > 0 }, 5*time.Second, time.Millisecond)

		// One tick before the deadline expires nothing.
		clk.Advance(10 * time.Second)
		require.Never(t, func() bool { return statusOf(t, pool, due[0].ID) != ledger.StatusPending },
			100*time.Millisecond, 10*time.Millisecond)

		// Ticks after it drain all three, in batches of two. Usually the
		// first tick does it; keep ticking, as a real clock would, in case a
		// sweep fails (it is retried on the next tick) under load.
		clk.Advance(30 * time.Second)
		require.Eventually(t, func() bool {
			for _, tr := range due {
				if statusOf(t, pool, tr.ID) != ledger.StatusExpired {
					clk.Advance(10 * time.Second)
					return false
				}
			}
			return true
		}, 20*time.Second, 50*time.Millisecond)
		require.Equal(t, ledger.StatusPending, statusOf(t, pool, later.ID))

		cancel()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatal("Run did not return after cancel")
		}
		requireInvariants(t, pool)
	})
}

func TestNewSweeperValidation(t *testing.T) {
	t.Parallel()
	log := slog.New(slog.DiscardHandler)
	_, err := ledger.NewSweeper(nil, 0, 1, log)
	require.ErrorContains(t, err, "interval")
	_, err = ledger.NewSweeper(nil, time.Second, 0, log)
	require.ErrorContains(t, err, "batch")
}
