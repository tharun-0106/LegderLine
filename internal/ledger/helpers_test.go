package ledger_test

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/google/uuid"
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
	pool := testdb.Pool(t)
	return ledger.New(pool, clock.NewFake(epoch), slog.New(slog.DiscardHandler)), pool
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
