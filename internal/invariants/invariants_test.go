package invariants_test

import (
	"context"
	"errors"
	"log/slog"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/tharun-0106/LegderLine/internal/clock"
	"github.com/tharun-0106/LegderLine/internal/invariants"
	"github.com/tharun-0106/LegderLine/internal/ledger"
	"github.com/tharun-0106/LegderLine/internal/testdb"
)

func TestViolationsError(t *testing.T) {
	t.Parallel()
	err := invariants.Violations{{Invariant: "I1", Detail: "a"}, {Invariant: "I3", Detail: "b"}}
	require.EqualError(t, err, "2 invariant violation(s): I1: a; I3: b")
}

func TestCheckPassesAfterLedgerWrites(t *testing.T) {
	t.Parallel()
	pool := testdb.Pool(t)
	seed(t, pool)
	require.NoError(t, invariants.Check(context.Background(), pool))
}

// TestCheckDetects corrupts the database inside a REPEATABLE READ
// transaction, runs CheckTx there and rolls back, so the shared database is
// never left broken.
func TestCheckDetects(t *testing.T) {
	t.Parallel()
	pool := testdb.Pool(t)
	src, w := seed(t, pool) // w holds 100, src is at -100

	// step is one corrupting statement; target is bound to $1 when set.
	type step struct {
		sql    string
		target *ledger.Account
	}
	tests := []struct {
		name  string
		steps []step
		want  []string // invariants that must be reported
		inMsg string
	}{
		{
			// One side of a transfer without the other: conservation and
			// balance = history both break.
			name:  "counter changed without journal",
			steps: []step{{`UPDATE accounts SET credits_posted = credits_posted + 1 WHERE id = $1`, &w}},
			want:  []string{"I1", "I2"},
			inMsg: w.ID.String(),
		},
		{
			// A balanced pair of counter changes keeps I1 but breaks I2.
			name: "balanced counters without journal",
			steps: []step{
				{`UPDATE accounts SET credits_posted = credits_posted + 5 WHERE id = $1`, &w},
				{`UPDATE accounts SET debits_posted = debits_posted + 5 WHERE id = $1`, &src},
			},
			want:  []string{"I2"},
			inMsg: src.ID.String(),
		},
		{
			name:  "pending counters unbalanced",
			steps: []step{{`UPDATE accounts SET debits_pending = debits_pending + 3 WHERE id = $1`, &src}},
			want:  []string{"I1", "I2"},
			inMsg: "debits_pending",
		},
		{
			name: "journal entry without counters",
			steps: []step{{`INSERT INTO journal_entries (transfer_id, account_id, kind, amount)
				SELECT transfer_id, account_id, kind, amount FROM journal_entries WHERE account_id = $1`, &w}},
			want:  []string{"I2"},
			inMsg: w.ID.String(),
		},
		{
			// Drop the DB constraint to prove the checker sees I3 on its own.
			name: "overdraft",
			steps: []step{
				{`ALTER TABLE accounts DROP CONSTRAINT accounts_no_overdraft`, nil},
				{`UPDATE accounts SET debits_posted = debits_posted + 1000 WHERE id = $1`, &w},
				{`UPDATE accounts SET credits_posted = credits_posted + 1000 WHERE id = $1`, &src},
			},
			want:  []string{"I2", "I3"},
			inMsg: "available -900",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			tx, err := pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead})
			require.NoError(t, err)
			defer func() { _ = tx.Rollback(ctx) }()
			for _, s := range tc.steps {
				var args []any
				if s.target != nil {
					args = []any{s.target.ID}
				}
				_, err := tx.Exec(ctx, s.sql, args...)
				require.NoError(t, err, s.sql)
			}

			err = invariants.CheckTx(ctx, tx)
			var vs invariants.Violations
			require.True(t, errors.As(err, &vs), "expected violations, got %v", err)
			got := map[string]bool{}
			for _, v := range vs {
				got[v.Invariant] = true
			}
			for _, inv := range tc.want {
				require.True(t, got[inv], "%s not reported: %v", inv, err)
			}
			require.ErrorContains(t, err, tc.inMsg)
		})
	}
	require.NoError(t, invariants.Check(context.Background(), pool))
}

// seed creates, through the ledger, a source account and a wallet funded
// with 100 from it.
func seed(t *testing.T, pool *pgxpool.Pool) (src, w ledger.Account) {
	t.Helper()
	ctx := context.Background()
	l := ledger.New(pool, clock.NewFake(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)), slog.New(slog.DiscardHandler))
	src, err := l.CreateAccount(ctx, ledger.NewAccount{Currency: "INR", NormalBalance: ledger.NormalCredit, AllowNegative: true})
	require.NoError(t, err)
	w, err = l.CreateAccount(ctx, ledger.NewAccount{Currency: "INR", NormalBalance: ledger.NormalCredit})
	require.NoError(t, err)
	_, _, err = l.CreateTransfer(ctx, ledger.NewTransfer{
		ID: uuid.New(), DebitAccount: src.ID, CreditAccount: w.ID, Amount: 100, Currency: "INR",
	})
	require.NoError(t, err)
	return src, w
}
