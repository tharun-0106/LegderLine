package idempotency_test

import (
	"context"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/tharun-0106/LegderLine/internal/clock"
	"github.com/tharun-0106/LegderLine/internal/idempotency"
	"github.com/tharun-0106/LegderLine/internal/invariants"
	"github.com/tharun-0106/LegderLine/internal/ledger"
	"github.com/tharun-0106/LegderLine/internal/testdb"
)

var epoch = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

func newStore(t *testing.T, start time.Time) (*idempotency.Store, *pgxpool.Pool, *clock.Fake) {
	t.Helper()
	pool := testdb.Pool(t)
	clk := clock.NewFake(start)
	return idempotency.NewStore(pool, clk, slog.New(slog.DiscardHandler)), pool, clk
}

// merchant returns a merchant ID no other test uses.
func merchant() string { return "test-" + uuid.NewString() }

func requireInvariants(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	require.NoError(t, invariants.Check(context.Background(), pool))
}

func hash(s string) []byte { return idempotency.Fingerprint("POST", "/v1/x", []byte(s)) }

func mustLease(t *testing.T, s *idempotency.Store, m, key string, h []byte) *idempotency.Lease {
	t.Helper()
	replay, lease, err := s.Begin(context.Background(), m, key, h)
	require.NoError(t, err)
	require.Nil(t, replay)
	require.NotNil(t, lease)
	return lease
}

type keyRow struct {
	Point       string
	LockedUntil *time.Time
	Code        *int16
	Body        []byte
	CreatedAt   time.Time
}

func readKey(t *testing.T, pool *pgxpool.Pool, m, key string) keyRow {
	t.Helper()
	var r keyRow
	require.NoError(t, pool.QueryRow(context.Background(), `
		SELECT recovery_point, locked_until, response_code, response_body, created_at
		FROM idempotency_keys WHERE merchant_id = $1 AND key = $2`, m, key).
		Scan(&r.Point, &r.LockedUntil, &r.Code, &r.Body, &r.CreatedAt))
	return r
}

func TestStoreLifecycle(t *testing.T) {
	t.Parallel()
	s, pool, clk := newStore(t, epoch)
	ctx := context.Background()
	m, key, h := merchant(), "k1", hash(`{"a":1}`)

	lease := mustLease(t, s, m, key, h)
	require.Equal(t, idempotency.PointStarted, lease.RecoveryPoint())
	row := readKey(t, pool, m, key)
	require.Equal(t, "started", row.Point)
	require.NotNil(t, row.LockedUntil)
	require.True(t, row.LockedUntil.Equal(epoch.Add(idempotency.LeaseDuration)))
	require.True(t, row.CreatedAt.Equal(epoch))
	require.Nil(t, row.Code)

	// While leased: in_progress, indeterminate. Even just before expiry.
	clk.Advance(idempotency.LeaseDuration - time.Microsecond)
	_, _, err := s.Begin(ctx, m, key, h)
	require.Equal(t, ledger.CodeInProgress, ledger.CodeOf(err))
	require.Equal(t, ledger.OutcomeIndeterminate, ledger.CodeOf(err).Outcome())

	// A different request with the key: key_reused, definite, whatever the
	// lease state.
	_, _, err = s.Begin(ctx, m, key, hash(`{"a":2}`))
	require.Equal(t, ledger.CodeKeyReused, ledger.CodeOf(err))
	require.Equal(t, ledger.OutcomeDefinite, ledger.CodeOf(err).Outcome())

	require.NoError(t, lease.SetRecoveryPoint(ctx, "phase_two"))
	require.Equal(t, "phase_two", readKey(t, pool, m, key).Point)

	body := []byte("{\"id\": 1}\n")
	require.NoError(t, lease.Complete(ctx, idempotency.Response{Code: 201, Body: body}))
	row = readKey(t, pool, m, key)
	require.Equal(t, "finished", row.Point)
	require.Nil(t, row.LockedUntil)

	// Finished: replayed byte for byte, also long after the lease.
	clk.Advance(time.Hour)
	for range 2 {
		replay, l2, err := s.Begin(ctx, m, key, h)
		require.NoError(t, err)
		require.Nil(t, l2)
		require.Equal(t, &idempotency.Response{Code: 201, Body: body}, replay)
	}
	_, _, err = s.Begin(ctx, m, key, hash(`{"a":2}`))
	require.Equal(t, ledger.CodeKeyReused, ledger.CodeOf(err))

	// The finished lease can no longer write.
	require.ErrorIs(t, lease.Complete(ctx, idempotency.Response{Code: 200, Body: []byte("x")}), idempotency.ErrLeaseLost)
	require.ErrorIs(t, lease.Release(ctx), idempotency.ErrLeaseLost)

	// Keys are per merchant.
	other := mustLease(t, s, merchant(), key, hash(`{"a":2}`))
	require.NoError(t, other.Release(ctx))
	requireInvariants(t, pool)
}

func TestStoreReleaseLetsRetryRun(t *testing.T) {
	t.Parallel()
	s, pool, _ := newStore(t, epoch)
	ctx := context.Background()
	m, h := merchant(), hash(`{}`)

	lease := mustLease(t, s, m, "k", h)
	require.NoError(t, lease.Release(ctx))
	require.Nil(t, readKey(t, pool, m, "k").LockedUntil)
	require.ErrorIs(t, lease.Release(ctx), idempotency.ErrLeaseLost, "released twice")

	// No response was stored, so the same request runs again at once.
	again := mustLease(t, s, m, "k", h)
	require.NoError(t, again.Complete(ctx, idempotency.Response{Code: 200, Body: []byte(`{}`)}))
	requireInvariants(t, pool)
}

// TestStoreLeaseLost: a holder that overruns its lease is fenced off once
// another request takes the key over.
func TestStoreLeaseLost(t *testing.T) {
	t.Parallel()
	s, pool, clk := newStore(t, epoch)
	ctx := context.Background()
	m, h := merchant(), hash(`{}`)

	first := mustLease(t, s, m, "k", h)
	require.NoError(t, first.SetRecoveryPoint(ctx, "phase_two"))
	clk.Advance(idempotency.LeaseDuration) // expired at exactly locked_until
	second := mustLease(t, s, m, "k", h)
	require.Equal(t, idempotency.RecoveryPoint("phase_two"), second.RecoveryPoint(), "resumes from the recovery point")

	require.ErrorIs(t, first.SetRecoveryPoint(ctx, "phase_three"), idempotency.ErrLeaseLost)
	require.ErrorIs(t, first.Complete(ctx, idempotency.Response{Code: 201, Body: []byte("first")}), idempotency.ErrLeaseLost)
	require.ErrorIs(t, first.Release(ctx), idempotency.ErrLeaseLost)

	require.NoError(t, second.Complete(ctx, idempotency.Response{Code: 422, Body: []byte("second")}))
	replay, _, err := s.Begin(ctx, m, "k", h)
	require.NoError(t, err)
	require.Equal(t, &idempotency.Response{Code: 422, Body: []byte("second")}, replay)
	requireInvariants(t, pool)
}

func TestStoreCompleteValidates(t *testing.T) {
	t.Parallel()
	s, pool, _ := newStore(t, epoch)
	ctx := context.Background()
	lease := mustLease(t, s, merchant(), "k", hash(`{}`))
	require.Error(t, lease.Complete(ctx, idempotency.Response{Code: 0}))
	require.Error(t, lease.Complete(ctx, idempotency.Response{Code: 600}))
	// An empty body is stored as empty, not NULL.
	require.NoError(t, lease.Complete(ctx, idempotency.Response{Code: 204}))
	requireInvariants(t, pool)
}

// TestStoreConcurrentBegin: of many concurrent Begins on a new key exactly
// one gets the lease; the rest get in_progress.
func TestStoreConcurrentBegin(t *testing.T) {
	t.Parallel()
	s, pool, _ := newStore(t, epoch)
	m, h := merchant(), hash(`{}`)

	const n = 30
	var (
		wg     sync.WaitGroup
		mu     sync.Mutex
		leases []*idempotency.Lease
		codes  = map[ledger.Code]int{}
	)
	start := make(chan struct{})
	for range n {
		wg.Go(func() {
			<-start
			replay, lease, err := s.Begin(context.Background(), m, "k", h)
			mu.Lock()
			defer mu.Unlock()
			require.Nil(t, replay)
			if lease != nil {
				leases = append(leases, lease)
			}
			codes[ledger.CodeOf(err)]++
		})
	}
	close(start)
	wg.Wait()
	require.Len(t, leases, 1)
	require.Equal(t, map[ledger.Code]int{"": 1, ledger.CodeInProgress: n - 1}, codes)
	require.NoError(t, leases[0].Complete(context.Background(), idempotency.Response{Code: 200, Body: []byte(`{}`)}))
	requireInvariants(t, pool)
}
