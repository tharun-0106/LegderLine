package idempotency_test

import (
	"context"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/tharun-0106/LegderLine/internal/clock"

	"github.com/tharun-0106/LegderLine/internal/idempotency"
	"github.com/tharun-0106/LegderLine/internal/testdb"
)

// cleanEpoch is earlier than any other test's clock, so the global delete
// in these tests only ever removes keys they created themselves.
var cleanEpoch = time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC)

func keyExists(t *testing.T, m, key string) bool {
	t.Helper()
	// Begin on a deleted key would create it again, so look directly.
	var n int
	require.NoError(t, testdb.Pool(t).QueryRow(context.Background(),
		`SELECT count(*) FROM idempotency_keys WHERE merchant_id = $1 AND key = $2`, m, key).Scan(&n))
	return n == 1
}

// TestCleanup runs its subtests one at a time: they share cleanEpoch.
func TestCleanup(t *testing.T) {
	t.Parallel()

	t.Run("DeleteExpired", func(t *testing.T) {
		s, pool, clk := newStore(t, cleanEpoch)
		ctx := context.Background()
		drain(t, s, clk)
		m := merchant()

		// old: finished at cleanEpoch. abandoned: leased at cleanEpoch and
		// never finished. fresh: created one second inside retention.
		require.NoError(t, mustLease(t, s, m, "old", hash(`{}`)).
			Complete(ctx, idempotency.Response{Code: 200, Body: []byte(`{}`)}))
		mustLease(t, s, m, "abandoned", hash(`{}`))
		clk.Advance(idempotency.Retention - time.Second)
		mustLease(t, s, m, "fresh", hash(`{}`))

		// Exactly at retention nothing is due: the cutoff is strict.
		clk.Set(cleanEpoch.Add(idempotency.Retention))
		n, err := s.DeleteExpired(ctx, 100)
		require.NoError(t, err)
		require.Equal(t, 0, n)

		clk.Set(cleanEpoch.Add(idempotency.Retention + time.Microsecond))
		n, err = s.DeleteExpired(ctx, 100)
		require.NoError(t, err)
		require.Equal(t, 2, n)
		require.False(t, keyExists(t, m, "old"))
		require.False(t, keyExists(t, m, "abandoned"))
		require.True(t, keyExists(t, m, "fresh"))

		// A deleted key starts over: the same key may carry a new request.
		require.NoError(t, mustLease(t, s, m, "old", hash(`{"new":true}`)).Release(ctx))

		_, err = s.DeleteExpired(ctx, 0)
		require.Error(t, err)
		requireInvariants(t, pool)
	})

	t.Run("keeps a held lease", func(t *testing.T) {
		s, pool, clk := newStore(t, cleanEpoch)
		ctx := context.Background()
		drain(t, s, clk)
		m := merchant()

		lease := mustLease(t, s, m, "held", hash(`{}`))
		// Move the key's creation back so it is past retention while its
		// lease (relative to the clock) is still held.
		_, err := pool.Exec(ctx, `UPDATE idempotency_keys SET created_at = $3 WHERE merchant_id = $1 AND key = $2`,
			m, "held", cleanEpoch.Add(-idempotency.Retention-time.Hour))
		require.NoError(t, err)
		n, err := s.DeleteExpired(ctx, 100)
		require.NoError(t, err)
		require.Equal(t, 0, n)
		require.True(t, keyExists(t, m, "held"))

		require.NoError(t, lease.Release(ctx))
		n, err = s.DeleteExpired(ctx, 100)
		require.NoError(t, err)
		require.Equal(t, 1, n)
		requireInvariants(t, pool)
	})

	t.Run("Cleaner deletes in batches on each tick", func(t *testing.T) {
		s, pool, clk := newStore(t, cleanEpoch)
		ctx := context.Background()
		drain(t, s, clk)
		m := merchant()
		for _, k := range []string{"a", "b", "c", "d", "e"} {
			require.NoError(t, mustLease(t, s, m, k, hash(`{}`)).Release(ctx))
		}

		c, err := idempotency.NewCleaner(s, time.Minute, 2, slog.New(slog.DiscardHandler))
		require.NoError(t, err)
		runCtx, cancel := context.WithCancel(ctx)
		var wg sync.WaitGroup
		wg.Go(func() { c.Run(runCtx) })
		defer func() { cancel(); wg.Wait() }()
		require.Eventually(t, func() bool { return clk.Waiters() == 1 }, 10*time.Second, time.Millisecond)

		clk.Advance(idempotency.Retention + time.Minute) // fires the ticker
		require.Eventually(t, func() bool {
			for _, k := range []string{"a", "b", "c", "d", "e"} {
				if keyExists(t, m, k) {
					return false
				}
			}
			return true
		}, 10*time.Second, 10*time.Millisecond)
		requireInvariants(t, pool)
	})

	t.Run("NewCleaner validates", func(t *testing.T) {
		s, _, _ := newStore(t, cleanEpoch)
		_, err := idempotency.NewCleaner(s, 0, 1, slog.New(slog.DiscardHandler))
		require.Error(t, err)
		_, err = idempotency.NewCleaner(s, time.Second, 0, slog.New(slog.DiscardHandler))
		require.Error(t, err)
	})
}

// drain deletes keys an earlier failed run left near cleanEpoch, then
// resets the clock to cleanEpoch.
func drain(t *testing.T, s *idempotency.Store, clk *clock.Fake) {
	t.Helper()
	clk.Set(cleanEpoch.Add(idempotency.Retention + 365*24*time.Hour))
	for {
		n, err := s.DeleteExpired(context.Background(), 1000)
		require.NoError(t, err)
		if n == 0 {
			break
		}
	}
	clk.Set(cleanEpoch)
}
