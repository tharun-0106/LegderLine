package ledger_test

import (
	"context"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"

	"github.com/tharun-0106/LegderLine/internal/ledger"
)

// The *Tx variants write in the caller's transaction: nothing is visible
// or durable until the caller commits, and a rollback leaves no trace.
func TestTxVariants(t *testing.T) {
	t.Parallel()
	l, pool := newLedger(t)
	ctx := context.Background()
	w := funded(t, l, 1000)
	merchant := wallet(t, l)

	inTx := func(fn func(tx pgx.Tx), commit bool) {
		t.Helper()
		tx, err := pool.Begin(ctx)
		require.NoError(t, err)
		defer func() { _ = tx.Rollback(ctx) }()
		fn(tx)
		if commit {
			require.NoError(t, tx.Commit(ctx))
		}
	}

	// Rolled back: no transfer, no reservation.
	rolledBack := pending(w, merchant, 300, 60)
	inTx(func(tx pgx.Tx) {
		tr, created, err := l.CreateTransferTx(ctx, tx, rolledBack)
		require.NoError(t, err)
		require.True(t, created)
		require.Equal(t, ledger.StatusPending, tr.Status)
	}, false)
	_, created, err := l.CreateTransfer(ctx, rolledBack)
	require.NoError(t, err)
	require.True(t, created, "the rolled-back ID is still free")
	_, err = l.VoidPending(ctx, rolledBack.ID)
	require.NoError(t, err)
	require.EqualValues(t, 1000, available(t, l, w.ID))

	// Committed create, then post and void in caller transactions.
	toPost := pending(w, merchant, 400, 60)
	toVoid := pending(w, merchant, 200, 60)
	inTx(func(tx pgx.Tx) {
		for _, n := range []ledger.NewTransfer{toPost, toVoid} {
			_, created, err := l.CreateTransferTx(ctx, tx, n)
			require.NoError(t, err)
			require.True(t, created)
		}
		// Same ID, same fields, in the same tx: the existing transfer.
		_, created, err := l.CreateTransferTx(ctx, tx, toPost)
		require.NoError(t, err)
		require.False(t, created)
		other := toPost
		other.Amount++
		_, _, err = l.CreateTransferTx(ctx, tx, other)
		requireCode(t, err, ledger.CodeExistsWithDifferentFields)
	}, true)
	require.EqualValues(t, 400, available(t, l, w.ID))

	inTx(func(tx pgx.Tx) {
		_, err := l.PostPendingTx(ctx, tx, toPost.ID, 0)
		require.NoError(t, err)
	}, false)
	require.Equal(t, ledger.StatusPending, statusOf(t, pool, toPost.ID), "rolled-back post")

	inTx(func(tx pgx.Tx) {
		tr, err := l.PostPendingTx(ctx, tx, toPost.ID, 0)
		require.NoError(t, err)
		require.EqualValues(t, 400, tr.PostedAmount)
		tr, err = l.VoidPendingTx(ctx, tx, toVoid.ID)
		require.NoError(t, err)
		require.Equal(t, ledger.StatusVoided, tr.Status)
	}, true)
	require.Equal(t, ledger.StatusPosted, statusOf(t, pool, toPost.ID))
	require.Equal(t, ledger.StatusVoided, statusOf(t, pool, toVoid.ID))
	require.EqualValues(t, 600, available(t, l, w.ID))

	// A transition on a final transfer fails inside the tx too.
	inTx(func(tx pgx.Tx) {
		_, err := l.VoidPendingTx(ctx, tx, toPost.ID)
		requireCode(t, err, ledger.CodeInvalidTransition)
	}, false)

	requireInvariants(t, pool)
}
