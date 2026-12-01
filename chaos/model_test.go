package chaos

import (
	"context"
	"log/slog"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/anishathalye/porcupine"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/tharun-0106/LegderLine/internal/clock"
	"github.com/tharun-0106/LegderLine/internal/invariants"
	"github.com/tharun-0106/LegderLine/internal/ledger"
	"github.com/tharun-0106/LegderLine/internal/testdb"
)

var (
	acctA = uuid.MustParse("00000000-0000-4000-8000-00000000000a")
	acctB = uuid.MustParse("00000000-0000-4000-8000-00000000000b")
)

func deposit(a uuid.UUID, n, call, ret int64) porcupine.Operation {
	return porcupine.Operation{Input: linInput{Account: a, Kind: linDeposit, Amount: n}, Output: linOutput{Result: linOK}, Call: call, Return: ret}
}

func withdraw(a uuid.UUID, n int64, r linResult, call, ret int64) porcupine.Operation {
	return porcupine.Operation{Input: linInput{Account: a, Kind: linWithdraw, Amount: n}, Output: linOutput{Result: r}, Call: call, Return: ret}
}

func read(a uuid.UUID, bal, call, ret int64) porcupine.Operation {
	return porcupine.Operation{
		Input: linInput{Account: a, Kind: linRead}, Call: call, Return: ret,
		Output: linOutput{Result: linOK, Posted: bal, Available: bal},
	}
}

func withClients(ops ...porcupine.Operation) []porcupine.Operation {
	for i := range ops {
		ops[i].ClientId = i
	}
	return ops
}

func TestLinModel(t *testing.T) {
	t.Parallel()
	pendingRead := read(acctA, 0, 2, 3)
	pendingRead.Output = linOutput{Result: linOK, Pending: 5}

	tests := []struct {
		name string
		ops  []porcupine.Operation
		want porcupine.CheckResult
	}{
		{"sequential", []porcupine.Operation{
			deposit(acctA, 100, 0, 1), read(acctA, 100, 2, 3), withdraw(acctA, 30, linOK, 4, 5),
			read(acctA, 70, 6, 7), withdraw(acctA, 100, linInsufficient, 8, 9), read(acctA, 70, 10, 11),
		}, porcupine.Ok},
		{"reads concurrent with a deposit see before then after", []porcupine.Operation{
			deposit(acctA, 100, 0, 10), read(acctA, 0, 1, 2), read(acctA, 100, 3, 4),
		}, porcupine.Ok},
		{"withdrawal concurrent with a deposit may use it", []porcupine.Operation{
			deposit(acctA, 100, 0, 10), withdraw(acctA, 60, linOK, 1, 2), read(acctA, 40, 11, 12),
		}, porcupine.Ok},
		{"stale read after a deposit returned", []porcupine.Operation{
			deposit(acctA, 100, 0, 1), read(acctA, 0, 2, 3),
		}, porcupine.Illegal},
		{"read going back in time", []porcupine.Operation{
			deposit(acctA, 100, 0, 10), read(acctA, 100, 1, 2), read(acctA, 0, 3, 4),
		}, porcupine.Illegal},
		{"overdraft accepted", []porcupine.Operation{
			deposit(acctA, 50, 0, 1), withdraw(acctA, 80, linOK, 2, 3),
		}, porcupine.Illegal},
		{"refused while the balance covered it", []porcupine.Operation{
			deposit(acctA, 100, 0, 1), withdraw(acctA, 80, linInsufficient, 2, 3),
		}, porcupine.Illegal},
		{"two concurrent withdrawals spend the same funds", []porcupine.Operation{
			deposit(acctA, 100, 0, 1), withdraw(acctA, 60, linOK, 2, 5), withdraw(acctA, 60, linOK, 3, 6),
		}, porcupine.Illegal},
		{"lost update", []porcupine.Operation{
			deposit(acctA, 100, 0, 3), deposit(acctA, 50, 1, 4), read(acctA, 50, 5, 6),
		}, porcupine.Illegal},
		{"read with a pending amount", []porcupine.Operation{pendingRead}, porcupine.Illegal},
		{"unanswered deposit that took effect, seen late", []porcupine.Operation{
			deposit(acctA, 100, 0, linNever), read(acctA, 0, 2, 3), read(acctA, 100, 5, 6),
		}, porcupine.Ok},
		{"unanswered deposit that took effect cannot be seen before its call", []porcupine.Operation{
			read(acctA, 100, 0, 1), deposit(acctA, 100, 2, linNever),
		}, porcupine.Illegal},
		{"accounts are independent", []porcupine.Operation{
			deposit(acctA, 100, 0, 1), read(acctB, 0, 2, 3), read(acctA, 100, 4, 5),
		}, porcupine.Ok},
		{"one bad account fails the history", []porcupine.Operation{
			deposit(acctA, 100, 0, 1), read(acctA, 100, 2, 3), deposit(acctB, 10, 0, 1), read(acctB, 0, 2, 3),
		}, porcupine.Illegal},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got := porcupine.CheckOperationsTimeout(linModel, withClients(tc.ops...), 5*time.Second)
			require.Equal(t, tc.want, got)
		})
	}
}

func TestLinPartition(t *testing.T) {
	t.Parallel()
	ops := []porcupine.Operation{
		read(acctB, 0, 0, 1), deposit(acctA, 5, 0, 1), read(acctA, 5, 2, 3), withdraw(acctB, 1, linInsufficient, 2, 3),
	}
	parts := linPartition(ops)
	require.Len(t, parts, 2)
	require.Equal(t, []porcupine.Operation{ops[1], ops[2]}, parts[0], "account A first, in history order")
	require.Equal(t, []porcupine.Operation{ops[0], ops[3]}, parts[1])
	require.Empty(t, linPartition(nil))
}

// TestCheckLin checks the verdict and the visualisation of a failing
// history. With no unanswered operations, resolve needs no database.
func TestCheckLin(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	e := &env{seed: 7, cfg: Config{LinTimeout: 5 * time.Second, LinFailureDir: dir}}
	h := newLinHistory()
	for _, op := range withClients(
		deposit(acctA, 100, 0, 1), read(acctA, 100, 2, 3),
		deposit(acctB, 10, 0, 1), read(acctB, 0, 2, 3),
	) {
		h.add(op)
	}
	res, err := e.checkLin(context.Background(), h)
	require.NoError(t, err)
	require.Equal(t, 4, res.ops)
	require.Equal(t, 2, res.histories)
	require.Len(t, res.violations, 1)
	v := res.violations[0]
	require.True(t, strings.HasPrefix(v, linViolationPrefix+"account "+acctB.String()), v)

	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	require.Len(t, entries, 1)
	require.Equal(t, "seed-7-"+acctB.String()+".html", entries[0].Name())
	require.Contains(t, v, entries[0].Name())
	info, err := entries[0].Info()
	require.NoError(t, err)
	require.Positive(t, info.Size())
}

// TestCheckLinResolvesUnanswered checks how operations that never got an
// answer are resolved against the database: an existing transfer took
// effect (some time after its call), a missing one never did.
func TestCheckLinResolvesUnanswered(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	pool := testdb.Pool(t)
	l := testdb.Ledger(t, pool, clock.NewFake(epoch), slog.New(slog.DiscardHandler))
	src, err := l.CreateAccount(ctx, ledger.NewAccount{Currency: currency, NormalBalance: ledger.NormalCredit, AllowNegative: true})
	require.NoError(t, err)
	wallet, err := l.CreateAccount(ctx, ledger.NewAccount{Currency: currency, NormalBalance: ledger.NormalCredit})
	require.NoError(t, err)

	applied := uuid.New() // the deposit's transfer, committed though its answer was lost
	_, created, err := l.CreateTransfer(ctx, ledger.NewTransfer{
		ID: applied, DebitAccount: src.ID, CreditAccount: wallet.ID, Amount: 100, Currency: currency,
	})
	require.NoError(t, err)
	require.True(t, created)

	other := uuid.New() // an account seen only by the history
	h := newLinHistory()
	unanswered := func(op porcupine.Operation, transfer uuid.UUID) {
		op.Output, op.Return = nil, 0
		h.addUnknown(op, transfer)
	}
	// Wallet: the deposit took effect, so the later read of 100 is fine;
	// the withdrawal of 500 never happened (kept, it would be an overdraft).
	unanswered(deposit(wallet.ID, 100, 0, 0), applied)
	unanswered(withdraw(wallet.ID, 500, linOK, 1, 0), uuid.New())
	h.add(read(wallet.ID, 100, 5, 6))
	// Other: the deposit never happened, so a read of 50 is a violation.
	unanswered(deposit(other, 50, 0, 0), uuid.New())
	h.add(read(other, 50, 5, 6))

	e := &env{seed: 9, pool: pool, cfg: Config{LinTimeout: 5 * time.Second}}
	res, err := e.checkLin(ctx, h)
	require.NoError(t, err)
	require.Equal(t, 3, res.ops, "the resolved deposit and both reads; the two missing transfers are dropped")
	require.Equal(t, 2, res.histories)
	require.Len(t, res.violations, 1)
	require.Contains(t, res.violations[0], "account "+other.String())

	require.NoError(t, invariants.Check(ctx, pool)) // CLAUDE.md rule 7
}
