package ledger_test

import (
	"context"
	"fmt"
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

var epoch = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

func newLedger(t *testing.T) (*ledger.Ledger, *pgxpool.Pool) {
	t.Helper()
	l, pool, _ := newLedgerAt(t, epoch)
	return l, pool
}

// newLedgerAt returns a ledger whose fake clock starts at start.
func newLedgerAt(t *testing.T, start time.Time) (*ledger.Ledger, *pgxpool.Pool, *clock.Fake) {
	t.Helper()
	pool := testdb.Pool(t)
	clk := clock.NewFake(start)
	return testdb.Ledger(t, pool, clk, slog.New(slog.DiscardHandler)), pool, clk
}

// requireInvariants is the last step of every integration test (CLAUDE.md
// rule 7).
func requireInvariants(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	require.NoError(t, invariants.Check(context.Background(), pool))
}

func mustAccount(t *testing.T, l *ledger.Ledger, n ledger.NewAccount) ledger.Account {
	t.Helper()
	a, err := l.CreateAccount(context.Background(), n)
	require.NoError(t, err)
	return a
}

// wallet is a credit-normal account that may not go negative.
func wallet(t *testing.T, l *ledger.Ledger) ledger.Account {
	t.Helper()
	return mustAccount(t, l, ledger.NewAccount{Currency: "INR", NormalBalance: ledger.NormalCredit})
}

// source is a credit-normal account allowed to go negative; it is where
// money enters the ledger in tests.
func source(t *testing.T, l *ledger.Ledger) ledger.Account {
	t.Helper()
	return mustAccount(t, l, ledger.NewAccount{Currency: "INR", NormalBalance: ledger.NormalCredit, AllowNegative: true})
}

func transfer(from, to ledger.Account, amount int64) ledger.NewTransfer {
	return ledger.NewTransfer{ID: uuid.New(), DebitAccount: from.ID, CreditAccount: to.ID, Amount: amount, Currency: "INR"}
}

func mustTransfer(t *testing.T, l *ledger.Ledger, n ledger.NewTransfer) ledger.Transfer {
	t.Helper()
	tr, created, err := l.CreateTransfer(context.Background(), n)
	require.NoError(t, err)
	require.True(t, created)
	return tr
}

func available(t *testing.T, l *ledger.Ledger, id uuid.UUID) int64 {
	t.Helper()
	a, err := l.GetAccount(context.Background(), id)
	require.NoError(t, err)
	return a.Balances().Available
}

func requireCode(t *testing.T, err error, code ledger.Code) {
	t.Helper()
	require.Error(t, err)
	require.Equal(t, code, ledger.CodeOf(err), "error: %v", err)
}

// pending is a two-phase transfer reserving amount for timeout seconds.
func pending(from, to ledger.Account, amount, timeout int64) ledger.NewTransfer {
	n := transfer(from, to, amount)
	n.Pending, n.TimeoutSeconds = true, timeout
	return n
}

// funded returns a wallet holding amount, moved in from a fresh source.
func funded(t *testing.T, l *ledger.Ledger, amount int64) ledger.Account {
	t.Helper()
	w := wallet(t, l)
	mustTransfer(t, l, transfer(source(t, l), w, amount))
	return w
}

func account(t *testing.T, l *ledger.Ledger, id uuid.UUID) ledger.Account {
	t.Helper()
	a, err := l.GetAccount(context.Background(), id)
	require.NoError(t, err)
	return a
}

func statusOf(t *testing.T, pool *pgxpool.Pool, id uuid.UUID) ledger.Status {
	t.Helper()
	var s string
	require.NoError(t, pool.QueryRow(context.Background(), `SELECT status FROM transfers WHERE id = $1`, id).Scan(&s))
	return ledger.Status(s)
}

// entriesOf returns a transfer's journal entries as "kind:amount" in seq
// order, with the account as "D" (debit side) or "C" (credit side).
func entriesOf(t *testing.T, pool *pgxpool.Pool, tr ledger.Transfer) []string {
	t.Helper()
	rows, err := pool.Query(context.Background(),
		`SELECT account_id, kind, amount FROM journal_entries WHERE transfer_id = $1 ORDER BY seq`, tr.ID)
	require.NoError(t, err)
	out, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (string, error) {
		var acct uuid.UUID
		var kind string
		var amount int64
		if err := r.Scan(&acct, &kind, &amount); err != nil {
			return "", err
		}
		side := "?"
		switch acct {
		case tr.DebitAccount:
			side = "D"
		case tr.CreditAccount:
			side = "C"
		}
		return fmt.Sprintf("%s %s:%d", side, kind, amount), nil
	})
	require.NoError(t, err)
	return out
}

// transitionsOf returns a transfer's transitions as "from->to:amount".
func transitionsOf(t *testing.T, pool *pgxpool.Pool, id uuid.UUID) []string {
	t.Helper()
	rows, err := pool.Query(context.Background(),
		`SELECT coalesce(from_status, ''), to_status, amount FROM transfer_transitions WHERE transfer_id = $1 ORDER BY id`, id)
	require.NoError(t, err)
	out, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (string, error) {
		var from, to string
		var amount int64
		err := r.Scan(&from, &to, &amount)
		return fmt.Sprintf("%s->%s:%d", from, to, amount), err
	})
	require.NoError(t, err)
	return out
}
