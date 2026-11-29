package idempotency_test

import (
	"context"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/tharun-0106/LegderLine/internal/idempotency"
)

func TestSetRecoveryPointTx(t *testing.T) {
	t.Parallel()
	s, pool, clk := newStore(t, epoch)
	ctx := context.Background()
	m, key := merchant(), "k"
	lease := mustLease(t, s, m, key, hash(`{}`))

	// Rolled back: the point is not stored.
	tx, err := pool.Begin(ctx)
	require.NoError(t, err)
	require.NoError(t, lease.SetRecoveryPointTx(ctx, tx, "pending_created"))
	require.NoError(t, tx.Rollback(ctx))
	require.Equal(t, "started", readKey(t, pool, m, key).Point)

	// Committed: stored with the transaction.
	tx, err = pool.Begin(ctx)
	require.NoError(t, err)
	require.NoError(t, lease.SetRecoveryPointTx(ctx, tx, "pending_created"))
	require.Equal(t, idempotency.RecoveryPoint("pending_created"), lease.RecoveryPoint())
	require.NoError(t, tx.Commit(ctx))
	require.Equal(t, "pending_created", readKey(t, pool, m, key).Point)

	// After a takeover the old holder is fenced off inside a tx too.
	clk.Advance(idempotency.LeaseDuration)
	newer, err := s.TakeOver(ctx, m, key)
	require.NoError(t, err)
	require.Equal(t, idempotency.RecoveryPoint("pending_created"), newer.RecoveryPoint())
	tx, err = pool.Begin(ctx)
	require.NoError(t, err)
	require.ErrorIs(t, lease.SetRecoveryPointTx(ctx, tx, "other"), idempotency.ErrLeaseLost)
	require.NoError(t, tx.Rollback(ctx))
	require.NoError(t, newer.Release(ctx))

	requireInvariants(t, pool)
}

func TestTakeOver(t *testing.T) {
	t.Parallel()
	s, pool, clk := newStore(t, epoch)
	ctx := context.Background()
	m := merchant()

	_, err := s.TakeOver(ctx, m, "missing")
	require.ErrorIs(t, err, idempotency.ErrNotAvailable)

	// A live lease cannot be taken over, an expired one can.
	held := mustLease(t, s, m, "held", hash(`{}`))
	_, err = s.TakeOver(ctx, m, "held")
	require.ErrorIs(t, err, idempotency.ErrNotAvailable)
	clk.Advance(idempotency.LeaseDuration - time.Microsecond)
	_, err = s.TakeOver(ctx, m, "held")
	require.ErrorIs(t, err, idempotency.ErrNotAvailable)
	clk.Advance(time.Microsecond)
	taken, err := s.TakeOver(ctx, m, "held")
	require.NoError(t, err)
	require.Equal(t, m, taken.MerchantID())
	require.Equal(t, "held", taken.Key())
	require.ErrorIs(t, held.Complete(ctx, idempotency.Response{Code: 200, Body: []byte("{}")}), idempotency.ErrLeaseLost)
	// While the worker holds it, a client retry gets in_progress.
	_, _, err = s.Begin(ctx, m, "held", hash(`{}`))
	require.Error(t, err)

	// A released lease (an indeterminate 5xx) can be taken over at once.
	released := mustLease(t, s, m, "released", hash(`{}`))
	require.NoError(t, released.Release(ctx))
	again, err := s.TakeOver(ctx, m, "released")
	require.NoError(t, err)
	require.NoError(t, again.Release(ctx))

	// A finished key never is.
	done := mustLease(t, s, m, "done", hash(`{}`))
	require.NoError(t, done.Complete(ctx, idempotency.Response{Code: 201, Body: []byte(`{}`)}))
	clk.Advance(time.Hour)
	_, err = s.TakeOver(ctx, m, "done")
	require.ErrorIs(t, err, idempotency.ErrNotAvailable)

	requireInvariants(t, pool)
}

func TestMiddlewarePutsLeaseInContext(t *testing.T) {
	t.Parallel()
	s, pool, _ := newStore(t, epoch)
	m := merchant()
	var got *idempotency.Lease
	h := idempotency.Middleware(idempotency.Config{
		Store: s, Merchant: func(*http.Request) string { return m },
		WriteError:   func(w http.ResponseWriter, _ *http.Request, _ error) { w.WriteHeader(http.StatusTeapot) },
		MaxBodyBytes: 1 << 10, Log: slog.New(slog.DiscardHandler),
	})(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got, _ = idempotency.LeaseFrom(r.Context())
		w.WriteHeader(http.StatusNoContent)
	}))
	req := httptest.NewRequest(http.MethodPost, "/v1/x", strings.NewReader(`{}`))
	req.Header.Set(idempotency.Header, "lease-ctx")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	require.Equal(t, http.StatusNoContent, rec.Code)
	require.NotNil(t, got)
	require.Equal(t, "lease-ctx", got.Key())
	require.Equal(t, m, got.MerchantID())

	_, ok := idempotency.LeaseFrom(context.Background())
	require.False(t, ok)
	requireInvariants(t, pool)
}
