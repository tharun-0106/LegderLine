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

// TestCheckDetectsI6 breaks the transition history (or its journal effects)
// of real transfers inside rolled-back REPEATABLE READ transactions. Where
// the transfers_guard trigger would stop the corruption, the step bypasses
// it inside the transaction to prove the checker sees it on its own.
func TestCheckDetectsI6(t *testing.T) {
	t.Parallel()
	pool := testdb.Pool(t)
	ctx := context.Background()
	l := ledger.New(pool, clock.NewFake(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)), slog.New(slog.DiscardHandler))
	src, w := seed(t, pool) // w holds 100
	create := func(n ledger.NewTransfer) ledger.Transfer {
		tr, _, err := l.CreateTransfer(ctx, n)
		require.NoError(t, err)
		return tr
	}
	single := create(ledger.NewTransfer{ID: uuid.New(), DebitAccount: src.ID, CreditAccount: w.ID, Amount: 5, Currency: "INR"})
	open := create(ledger.NewTransfer{ID: uuid.New(), DebitAccount: w.ID, CreditAccount: src.ID, Amount: 40, Currency: "INR", Pending: true, TimeoutSeconds: 60})
	posted := create(ledger.NewTransfer{ID: uuid.New(), DebitAccount: w.ID, CreditAccount: src.ID, Amount: 50, Currency: "INR", Pending: true, TimeoutSeconds: 60})
	_, err := l.PostPending(ctx, posted.ID, 30)
	require.NoError(t, err)
	require.NoError(t, invariants.Check(ctx, pool))

	type step struct {
		sql string
		arg any // bound to $1 when non-nil
	}
	tests := []struct {
		name  string
		steps []step
		want  []string
		inMsg string
	}{
		{
			name:  "second exit from pending",
			steps: []step{{`INSERT INTO transfer_transitions (transfer_id, from_status, to_status, amount, at) VALUES ($1, 'pending', 'voided', 50, '2026-01-01')`, posted.ID}},
			want:  []string{"I6"},
			inMsg: "2 transitions out of pending",
		},
		{
			name:  "single-phase transfer moved",
			steps: []step{{`INSERT INTO transfer_transitions (transfer_id, from_status, to_status, amount, at) VALUES ($1, 'pending', 'voided', 5, '2026-01-01')`, single.ID}},
			want:  []string{"I6"},
			inMsg: "single-phase transfer moved pending -> voided",
		},
		{
			name:  "transition out of a final state",
			steps: []step{{`INSERT INTO transfer_transitions (transfer_id, from_status, to_status, amount, at) VALUES ($1, 'posted', 'voided', 50, '2026-01-01')`, posted.ID}},
			want:  []string{"I6"},
			inMsg: "invalid transition posted -> voided",
		},
		{
			name: "final state changed",
			steps: []step{
				// Skips triggers for this transaction only, without the
				// table lock ALTER TABLE ... DISABLE TRIGGER would take
				// (the test role is a superuser, as in docker-compose and CI).
				{`SET LOCAL session_replication_role = replica`, nil},
				{`UPDATE transfers SET status = 'voided' WHERE id = $1`, posted.ID},
			},
			want:  []string{"I6"},
			inMsg: "status voided but history ends in posted",
		},
		{
			name:  "posted more than reserved",
			steps: []step{{`UPDATE transfer_transitions SET amount = 60 WHERE transfer_id = $1 AND to_status = 'posted'`, posted.ID}},
			want:  []string{"I6"},
			inMsg: "posted 60 of reserved 50",
		},
		{
			name:  "posted after the deadline",
			steps: []step{{`UPDATE transfer_transitions SET at = at + interval '1 hour' WHERE transfer_id = $1 AND to_status = 'posted'`, posted.ID}},
			want:  []string{"I6"},
			inMsg: "not before its deadline",
		},
		{
			name:  "missing creating transition",
			steps: []step{{`DELETE FROM transfer_transitions WHERE transfer_id = $1`, open.ID}},
			want:  []string{"I6"},
			inMsg: "no creating transition",
		},
		{
			name:  "two-phase transfer created as posted",
			steps: []step{{`UPDATE transfer_transitions SET to_status = 'posted' WHERE transfer_id = $1`, open.ID}},
			want:  []string{"I6"},
			inMsg: "created as posted with timeout_seconds 60",
		},
		{
			// Counters and journal agree (I2 holds), but nothing in the
			// history explains the release.
			name: "release without a transition",
			steps: []step{
				{`INSERT INTO journal_entries (transfer_id, account_id, kind, amount)
				  SELECT id, debit_account, 'release_debit', amount FROM transfers WHERE id = $1
				  UNION ALL
				  SELECT id, credit_account, 'release_credit', amount FROM transfers WHERE id = $1`, open.ID},
				{`UPDATE accounts SET debits_pending = debits_pending - 40 WHERE id = $1`, w.ID},
				{`UPDATE accounts SET credits_pending = credits_pending - 40 WHERE id = $1`, src.ID},
			},
			want:  []string{"I6"},
			inMsg: "release 40/40, post 0/0, misplaced 0; history expects pending 40, release 0",
		},
		{
			name: "entry on the wrong side",
			steps: []step{{`INSERT INTO journal_entries (transfer_id, account_id, kind, amount)
				SELECT id, credit_account, 'post_debit', 1 FROM transfers WHERE id = $1`, single.ID}},
			want:  []string{"I2", "I6"},
			inMsg: "misplaced 1",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			tx, err := pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead})
			require.NoError(t, err)
			defer func() { _ = tx.Rollback(ctx) }()
			for _, s := range tc.steps {
				var args []any
				if s.arg != nil {
					args = []any{s.arg}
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
	require.NoError(t, invariants.Check(ctx, pool))
}
