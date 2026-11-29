package ledger_test

import (
	"context"
	"errors"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/require"

	"github.com/tharun-0106/LegderLine/internal/ledger"
)

func TestCreateAndGetAccount(t *testing.T) {
	t.Parallel()
	l, pool := newLedger(t)
	ctx := context.Background()

	a, err := l.CreateAccount(ctx, ledger.NewAccount{Currency: "USD", NormalBalance: ledger.NormalDebit, AllowNegative: true})
	require.NoError(t, err)
	require.NotEqual(t, uuid.Nil, a.ID)
	require.Equal(t, ledger.Account{
		ID: a.ID, Currency: "USD", NormalBalance: ledger.NormalDebit, AllowNegative: true, CreatedAt: epoch,
	}, a)

	got, err := l.GetAccount(ctx, a.ID)
	require.NoError(t, err)
	require.Equal(t, a, got)
	requireInvariants(t, pool)
}

func TestCreateAccountValidation(t *testing.T) {
	t.Parallel()
	l, pool := newLedger(t)
	_, err := l.CreateAccount(context.Background(), ledger.NewAccount{Currency: "usd", NormalBalance: ledger.NormalDebit})
	requireCode(t, err, ledger.CodeValidationFailed)
	requireInvariants(t, pool)
}

func TestGetAccountNotFound(t *testing.T) {
	t.Parallel()
	l, pool := newLedger(t)
	_, err := l.GetAccount(context.Background(), uuid.New())
	requireCode(t, err, ledger.CodeNotFound)
	requireInvariants(t, pool)
}

func TestListEntries(t *testing.T) {
	t.Parallel()
	l, pool := newLedger(t)
	ctx := context.Background()
	src, w := source(t, l), wallet(t, l)
	var ids []uuid.UUID
	for i := range 5 {
		ids = append(ids, mustTransfer(t, l, transfer(src, w, int64(i+1))).ID)
	}

	// Page through the wallet's entries two at a time.
	var got []ledger.Entry
	var after int64
	for {
		page, more, err := l.ListEntries(ctx, w.ID, after, 2)
		require.NoError(t, err)
		require.LessOrEqual(t, len(page), 2)
		got = append(got, page...)
		if !more {
			break
		}
		after = page[len(page)-1].Seq
	}
	require.Len(t, got, 5)
	for i, e := range got {
		require.Equal(t, ids[i], e.TransferID)
		require.Equal(t, w.ID, e.AccountID)
		require.Equal(t, ledger.KindPostCredit, e.Kind)
		require.Equal(t, int64(i+1), e.Amount)
		if i > 0 {
			require.Greater(t, e.Seq, got[i-1].Seq)
		}
	}

	srcEntries, more, err := l.ListEntries(ctx, src.ID, 0, ledger.MaxEntriesPage)
	require.NoError(t, err)
	require.False(t, more)
	require.Len(t, srcEntries, 5)
	require.Equal(t, ledger.KindPostDebit, srcEntries[0].Kind)

	empty, more, err := l.ListEntries(ctx, wallet(t, l).ID, 0, 10)
	require.NoError(t, err)
	require.False(t, more)
	require.Empty(t, empty)
	requireInvariants(t, pool)
}

func TestListEntriesErrors(t *testing.T) {
	t.Parallel()
	l, pool := newLedger(t)
	ctx := context.Background()
	w := wallet(t, l)
	tests := []struct {
		name  string
		id    uuid.UUID
		after int64
		limit int
		code  ledger.Code
	}{
		{"zero limit", w.ID, 0, 0, ledger.CodeValidationFailed},
		{"limit too large", w.ID, 0, ledger.MaxEntriesPage + 1, ledger.CodeValidationFailed},
		{"negative cursor", w.ID, -1, 10, ledger.CodeValidationFailed},
		{"unknown account", uuid.New(), 0, 10, ledger.CodeNotFound},
	}
	for _, tc := range tests {
		_, _, err := l.ListEntries(ctx, tc.id, tc.after, tc.limit)
		requireCode(t, err, tc.code)
	}
	requireInvariants(t, pool)
}

// TestJournalAppendOnly checks the triggers behind CLAUDE.md rule 3. Each
// statement runs in a transaction that is rolled back, so a missing trigger
// cannot damage the shared database. None takes a table-wide lock on the
// journal.
func TestJournalAppendOnly(t *testing.T) {
	t.Parallel()
	l, pool := newLedger(t)
	ctx := context.Background()
	tr := mustTransfer(t, l, transfer(source(t, l), wallet(t, l), 10))

	requireRejected := func(t *testing.T, err error, stmt string) {
		t.Helper()
		var pgErr *pgconn.PgError
		require.True(t, errors.As(err, &pgErr), "expected the trigger to reject %q, got %v", stmt, err)
		require.Equal(t, "42501", pgErr.Code)
		require.Contains(t, pgErr.Message, "append-only")
	}
	for _, tc := range []struct {
		name string
		stmt string
	}{
		{"update", `UPDATE journal_entries SET amount = amount + 1 WHERE transfer_id = $1`},
		{"delete", `DELETE FROM journal_entries WHERE transfer_id = $1`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tx, err := pool.Begin(ctx)
			require.NoError(t, err)
			defer func() { _ = tx.Rollback(ctx) }()
			_, err = tx.Exec(ctx, tc.stmt, tr.ID)
			requireRejected(t, err, tc.stmt)
		})
	}

	// A real TRUNCATE journal_entries takes ACCESS EXCLUSIVE before the
	// trigger fires. Queued behind any running invariant check, it would
	// stall every reader and writer of the journal in every package sharing
	// the database (and under load it never gets the lock). So check the two
	// halves without that lock: the catalog says the append-only function
	// fires BEFORE TRUNCATE on journal_entries, and the same function rejects
	// a TRUNCATE of a scratch table.
	t.Run("truncate", func(t *testing.T) {
		tx, err := pool.Begin(ctx)
		require.NoError(t, err)
		defer func() { _ = tx.Rollback(ctx) }()
		var installed int
		require.NoError(t, tx.QueryRow(ctx, `
			SELECT count(*) FROM pg_trigger
			WHERE tgrelid = 'public.journal_entries'::regclass
			  AND tgfoid = 'journal_entries_append_only'::regproc
			  AND tgenabled = 'O'            -- enabled
			  AND tgtype & 2 = 2             -- BEFORE
			  AND tgtype & 32 = 32           -- TRUNCATE
			  AND tgtype & 1 = 0             -- FOR EACH STATEMENT`).Scan(&installed))
		require.Equal(t, 1, installed, "journal_entries has no enabled BEFORE TRUNCATE append-only trigger")

		for _, stmt := range []string{
			`CREATE TEMP TABLE journal_truncate_probe (x int)`,
			`CREATE TRIGGER probe BEFORE TRUNCATE ON journal_truncate_probe
			 FOR EACH STATEMENT EXECUTE FUNCTION journal_entries_append_only()`,
		} {
			_, err = tx.Exec(ctx, stmt)
			require.NoError(t, err, stmt)
		}
		_, err = tx.Exec(ctx, `TRUNCATE journal_truncate_probe`)
		requireRejected(t, err, "TRUNCATE")
		require.ErrorContains(t, err, "TRUNCATE is not allowed")
	})

	var n int
	require.NoError(t, pool.QueryRow(ctx, `SELECT count(*) FROM journal_entries WHERE transfer_id = $1`, tr.ID).Scan(&n))
	require.Equal(t, 2, n)
	requireInvariants(t, pool)
}

// TestOverdraftConstraint checks the database CHECK that backs I3 when the
// write path is bypassed.
func TestOverdraftConstraint(t *testing.T) {
	t.Parallel()
	l, pool := newLedger(t)
	ctx := context.Background()
	w := wallet(t, l)

	tx, err := pool.Begin(ctx)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback(ctx) }()
	_, err = tx.Exec(ctx, `UPDATE accounts SET debits_posted = 1 WHERE id = $1`, w.ID)
	var pgErr *pgconn.PgError
	require.True(t, errors.As(err, &pgErr), "got %v", err)
	require.Equal(t, "23514", pgErr.Code) // check_violation
	require.Equal(t, "accounts_no_overdraft", pgErr.ConstraintName)
	require.NoError(t, tx.Rollback(ctx))
	requireInvariants(t, pool)
}
