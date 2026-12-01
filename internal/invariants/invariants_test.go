package invariants_test

import (
	"context"
	"errors"
	"log/slog"
	"strings"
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

// Rows a corruption case inserts into journal_entries get a seq far beyond
// any real one, random per statement so that parallel cases (each in its
// own rolled-back transaction) never wait on each other's keys, and zero
// hashes. They also break the hash chain (I8), which the cases allow.
const (
	forgedSeq = `(8000000000000000000 + (random() * 1e15)::bigint * 1000 + row_number() OVER ())`
	zeroHash  = `decode(repeat('00', 32), 'hex')`
	// forgedCols fills (seq, prev_hash, hash).
	forgedCols = forgedSeq + `, ` + zeroHash + `, ` + zeroHash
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
	shadow := "i3_" + strings.ReplaceAll(uuid.NewString(), "-", "")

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
			steps: []step{{`INSERT INTO journal_entries (seq, prev_hash, hash, transfer_id, account_id, kind, amount)
				SELECT ` + forgedCols + `, transfer_id, account_id, kind, amount FROM journal_entries WHERE account_id = $1`, &w}},
			want:  []string{"I2"},
			inMsg: w.ID.String(),
		},
		{
			// Proves the checker sees I3 without the DB constraint. Dropping
			// accounts_no_overdraft would hold ACCESS EXCLUSIVE on accounts
			// for the whole check, and while queued for it, stall every
			// account read and write in every package sharing the database.
			// Instead, a private schema first on search_path shadows
			// accounts with an unconstrained copy of this test's two
			// accounts. The schema change also invalidates cached plans.
			name: "overdraft",
			steps: []step{
				{`CREATE SCHEMA ` + shadow, nil},
				{`SET LOCAL search_path = ` + shadow + `, public`, nil},
				{`CREATE TABLE accounts (LIKE public.accounts INCLUDING DEFAULTS)`, nil},
				{`INSERT INTO accounts SELECT * FROM public.accounts WHERE id = $1`, &w},
				{`INSERT INTO accounts SELECT * FROM public.accounts WHERE id = $1`, &src},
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
	l := testdb.Ledger(t, pool, clock.NewFake(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)), slog.New(slog.DiscardHandler))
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
	l := testdb.Ledger(t, pool, clock.NewFake(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)), slog.New(slog.DiscardHandler))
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
				{`INSERT INTO journal_entries (seq, prev_hash, hash, transfer_id, account_id, kind, amount)
				  SELECT ` + forgedCols + `, * FROM (
				      SELECT id, debit_account, 'release_debit', amount FROM transfers WHERE id = $1
				      UNION ALL
				      SELECT id, credit_account, 'release_credit', amount FROM transfers WHERE id = $1) x`, open.ID},
				{`UPDATE accounts SET debits_pending = debits_pending - 40 WHERE id = $1`, w.ID},
				{`UPDATE accounts SET credits_pending = credits_pending - 40 WHERE id = $1`, src.ID},
			},
			want:  []string{"I6"},
			inMsg: "release 40/40, post 0/0, misplaced 0; history expects pending 40, release 0",
		},
		{
			name: "entry on the wrong side",
			steps: []step{{`INSERT INTO journal_entries (seq, prev_hash, hash, transfer_id, account_id, kind, amount)
				SELECT ` + forgedCols + `, id, credit_account, 'post_debit', 1 FROM transfers WHERE id = $1`, single.ID}},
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

// TestCheckDetectsI4 links real transfers to idempotency keys, then breaks
// the one-key-one-effect rule inside rolled-back REPEATABLE READ
// transactions.
func TestCheckDetectsI4(t *testing.T) {
	t.Parallel()
	pool := testdb.Pool(t)
	ctx := context.Background()
	epoch := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	l := testdb.Ledger(t, pool, clock.NewFake(epoch), slog.New(slog.DiscardHandler))
	src, w := seed(t, pool) // w holds 100
	merchant := "test-" + uuid.NewString()
	keyed := func(key string) context.Context { return ledger.WithIdempotencyKey(ctx, merchant, key) }
	storeKey := func(key string, code int) {
		_, err := pool.Exec(ctx, `INSERT INTO idempotency_keys
			(merchant_id, key, request_hash, recovery_point, response_code, response_body, created_at)
			VALUES ($1, $2, sha256(convert_to($2::text, 'UTF8')), 'finished', $3, '{}', $4)`, merchant, key, code, epoch)
		require.NoError(t, err)
	}

	// A created a posted transfer; V created and voided a pending one under
	// one key; E failed and touched nothing.
	posted := ledger.NewTransfer{ID: uuid.New(), DebitAccount: src.ID, CreditAccount: w.ID, Amount: 5, Currency: "INR"}
	_, _, err := l.CreateTransfer(keyed("A"), posted)
	require.NoError(t, err)
	storeKey("A", 201)
	voided := ledger.NewTransfer{ID: uuid.New(), DebitAccount: w.ID, CreditAccount: src.ID, Amount: 40, Currency: "INR", Pending: true, TimeoutSeconds: 60}
	_, _, err = l.CreateTransfer(keyed("V"), voided)
	require.NoError(t, err)
	_, err = l.VoidPending(keyed("V"), voided.ID)
	require.NoError(t, err)
	storeKey("V", 200)
	storeKey("E", 422)
	require.NoError(t, invariants.Check(ctx, pool))

	setKey := `UPDATE transfer_transitions SET idem_merchant_id = $2, idem_key = $3 WHERE transfer_id = $1`
	tests := []struct {
		name  string
		sql   string
		args  []any
		inMsg string // "" means no violation is expected
	}{
		{
			name:  "one key touched two transfers",
			sql:   setKey,
			args:  []any{voided.ID, merchant, "A"},
			inMsg: "/'A': touched 2 transfers",
		},
		{
			name:  "error response with a posted effect",
			sql:   setKey,
			args:  []any{posted.ID, merchant, "E"},
			inMsg: "/'E': stored response 422 but transfer " + posted.ID.String() + " it touched is posted",
		},
		{
			// Reserve then void under a failed key nets to nothing.
			name: "error response with a voided effect",
			sql:  `UPDATE idempotency_keys SET response_code = 402 WHERE merchant_id = $1 AND key = 'V'`,
			args: []any{merchant},
		},
		{
			// Transitions before the key's created_at belong to an earlier
			// use of the key, deleted by cleanup.
			name: "key reused after cleanup",
			sql: `UPDATE idempotency_keys SET created_at = created_at + interval '8 days', response_code = 422
			      WHERE merchant_id = $1 AND key = 'A'`,
			args: []any{merchant},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			tx, err := pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead})
			require.NoError(t, err)
			defer func() { _ = tx.Rollback(ctx) }()
			_, err = tx.Exec(ctx, tc.sql, tc.args...)
			require.NoError(t, err)
			err = invariants.CheckTx(ctx, tx)
			if tc.inMsg == "" {
				require.NoError(t, err)
				return
			}
			var vs invariants.Violations
			require.True(t, errors.As(err, &vs), "expected violations, got %v", err)
			require.Len(t, vs, 1, err.Error())
			require.Equal(t, "I4", vs[0].Invariant)
			require.Contains(t, vs[0].Detail, tc.inMsg)
		})
	}
	require.NoError(t, invariants.Check(ctx, pool))
}

// TestJournalSQLAgreesWithVerify runs both I8 implementations on the
// shared database's whole journal, which every package's tests append to,
// in one snapshot: both must find it intact. (TestTamperDetected in
// chaos/ makes them agree on broken journals.)
func TestJournalSQLAgreesWithVerify(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	pool := testdb.Pool(t)
	seed(t, pool)
	tx, err := pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	require.NoError(t, err)
	defer func() { _ = tx.Rollback(ctx) }()
	r, err := ledger.Verify(ctx, tx)
	require.NoError(t, err)
	require.True(t, r.OK(), "verify: %v", r.Problems)
	require.Positive(t, r.Entries)
	ps, err := invariants.CheckJournalSQL(ctx, tx)
	require.NoError(t, err)
	require.Empty(t, ps)
	require.NoError(t, tx.Rollback(ctx))
	require.NoError(t, invariants.Check(ctx, pool))
}
