package ledger_test

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/tharun-0106/LegderLine/internal/ledger"
)

// TestTransitionsRecordIdempotencyKey checks that each transition records
// the idempotency key of the request that caused it, and none otherwise.
func TestTransitionsRecordIdempotencyKey(t *testing.T) {
	t.Parallel()
	l, pool := newLedger(t)
	w, dst := funded(t, l, 1000), wallet(t, l)
	merchant := "m-" + uuid.NewString()
	keyed := func(key string) context.Context {
		return ledger.WithIdempotencyKey(context.Background(), merchant, key)
	}

	n := pending(w, dst, 300, 60)
	_, _, err := l.CreateTransfer(keyed("create"), n)
	require.NoError(t, err)
	_, err = l.PostPending(keyed("post"), n.ID, 100)
	require.NoError(t, err)

	// Without a key in ctx (e.g. the sweeper), nothing is recorded.
	n2 := pending(w, dst, 50, 60)
	_, _, err = l.CreateTransfer(context.Background(), n2)
	require.NoError(t, err)
	_, err = l.VoidPending(keyed("void"), n2.ID)
	require.NoError(t, err)

	rows, err := pool.Query(context.Background(), `
		SELECT transfer_id, to_status, idem_merchant_id, idem_key FROM transfer_transitions
		WHERE transfer_id = ANY($1) ORDER BY id`, []uuid.UUID{n.ID, n2.ID})
	require.NoError(t, err)
	type row struct {
		id       uuid.UUID
		to       string
		merchant *string
		key      *string
	}
	var got []row
	for rows.Next() {
		var r row
		require.NoError(t, rows.Scan(&r.id, &r.to, &r.merchant, &r.key))
		got = append(got, r)
	}
	require.NoError(t, rows.Err())
	str := func(s string) *string { return &s }
	require.Equal(t, []row{
		{n.ID, "pending", &merchant, str("create")},
		{n.ID, "posted", &merchant, str("post")},
		{n2.ID, "pending", nil, nil},
		{n2.ID, "voided", &merchant, str("void")},
	}, got)
	requireInvariants(t, pool)
}
