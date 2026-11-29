package ledger_test

import (
	"context"
	"math"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/tharun-0106/LegderLine/internal/ledger"
)

func TestCreateTransferPosts(t *testing.T) {
	t.Parallel()
	l, pool := newLedger(t)
	ctx := context.Background()
	src, w := source(t, l), wallet(t, l)

	n := transfer(src, w, 1500)
	tr, created, err := l.CreateTransfer(ctx, n)
	require.NoError(t, err)
	require.True(t, created)
	require.Equal(t, ledger.Transfer{
		ID: n.ID, DebitAccount: src.ID, CreditAccount: w.ID, Amount: 1500,
		Currency: "INR", Status: ledger.StatusPosted, PostedAmount: 1500, CreatedAt: epoch,
	}, tr)

	gotW, err := l.GetAccount(ctx, w.ID)
	require.NoError(t, err)
	require.Equal(t, int64(1500), gotW.CreditsPosted)
	require.Equal(t, int64(1), gotW.Version)
	require.Equal(t, ledger.Balances{Posted: 1500, Available: 1500}, gotW.Balances())

	gotSrc, err := l.GetAccount(ctx, src.ID)
	require.NoError(t, err)
	require.Equal(t, int64(1500), gotSrc.DebitsPosted)
	require.Equal(t, int64(-1500), gotSrc.Balances().Available)

	var from *string
	var to string
	require.NoError(t, pool.QueryRow(ctx,
		`SELECT from_status, to_status FROM transfer_transitions WHERE transfer_id = $1`, tr.ID).Scan(&from, &to))
	require.Nil(t, from)
	require.Equal(t, "posted", to)
	requireInvariants(t, pool)
}

func TestCreateTransferErrors(t *testing.T) {
	t.Parallel()
	l, pool := newLedger(t)
	ctx := context.Background()
	src, w := source(t, l), wallet(t, l)
	usd := mustAccount(t, l, ledger.NewAccount{Currency: "USD", NormalBalance: ledger.NormalCredit, AllowNegative: true})
	asset := mustAccount(t, l, ledger.NewAccount{Currency: "INR", NormalBalance: ledger.NormalDebit})
	mustTransfer(t, l, transfer(src, w, 100))

	tests := []struct {
		name string
		in   ledger.NewTransfer
		code ledger.Code
	}{
		{"invalid amount", transfer(src, w, 0), ledger.CodeValidationFailed},
		{"unknown debit account", ledger.NewTransfer{ID: uuid.New(), DebitAccount: uuid.New(), CreditAccount: w.ID, Amount: 1, Currency: "INR"}, ledger.CodeNotFound},
		{"unknown credit account", ledger.NewTransfer{ID: uuid.New(), DebitAccount: w.ID, CreditAccount: uuid.New(), Amount: 1, Currency: "INR"}, ledger.CodeNotFound},
		{"account currency mismatch", transfer(usd, w, 1), ledger.CodeValidationFailed},
		{"credit-normal overdraft", transfer(w, src, 101), ledger.CodeInsufficientFunds},
		// Crediting a debit-normal account reduces it, so it is the credit
		// side that would overdraw here.
		{"debit-normal overdraft", transfer(src, asset, 1), ledger.CodeInsufficientFunds},
	}
	for _, tc := range tests {
		_, created, err := l.CreateTransfer(ctx, tc.in)
		requireCode(t, err, tc.code)
		require.False(t, created, tc.name)
	}
	require.Equal(t, int64(100), available(t, l, w.ID), "rejected transfers must not move money")

	// Exactly the balance is fine.
	mustTransfer(t, l, transfer(w, src, 100))
	require.Equal(t, int64(0), available(t, l, w.ID))
	requireInvariants(t, pool)
}

func TestCreateTransferOverflow(t *testing.T) {
	t.Parallel()
	l, pool := newLedger(t)
	src, w := source(t, l), wallet(t, l)
	mustTransfer(t, l, transfer(src, w, math.MaxInt64))
	_, _, err := l.CreateTransfer(context.Background(), transfer(source(t, l), w, 1))
	requireCode(t, err, ledger.CodeValidationFailed)
	require.ErrorContains(t, err, "overflow")
	require.Equal(t, int64(math.MaxInt64), available(t, l, w.ID))
	requireInvariants(t, pool)
}

func TestCreateTransferIdempotentID(t *testing.T) {
	t.Parallel()
	l, pool := newLedger(t)
	ctx := context.Background()
	src, w, other := source(t, l), wallet(t, l), wallet(t, l)

	n := transfer(src, w, 700)
	first := mustTransfer(t, l, n)

	again, created, err := l.CreateTransfer(ctx, n)
	require.NoError(t, err)
	require.False(t, created)
	require.Equal(t, first, again)

	tests := []struct {
		name   string
		change func(*ledger.NewTransfer)
	}{
		{"amount", func(x *ledger.NewTransfer) { x.Amount = 701 }},
		{"credit_account", func(x *ledger.NewTransfer) { x.CreditAccount = other.ID }},
		{"debit_account", func(x *ledger.NewTransfer) { x.DebitAccount = other.ID }},
		{"currency", func(x *ledger.NewTransfer) { x.Currency = "USD" }},
	}
	for _, tc := range tests {
		m := n
		tc.change(&m)
		_, created, err := l.CreateTransfer(ctx, m)
		requireCode(t, err, ledger.CodeExistsWithDifferentFields)
		require.ErrorContains(t, err, tc.name)
		require.False(t, created)
	}
	require.Equal(t, int64(700), available(t, l, w.ID), "replays must not move money twice")
	requireInvariants(t, pool)
}

// TestRejectedTransferIDIsReusable checks that a rejected transfer stores
// nothing, so the same ID succeeds once the account has funds.
func TestRejectedTransferIDIsReusable(t *testing.T) {
	t.Parallel()
	l, pool := newLedger(t)
	ctx := context.Background()
	src, w, dst := source(t, l), wallet(t, l), wallet(t, l)

	n := transfer(w, dst, 50)
	_, _, err := l.CreateTransfer(ctx, n)
	requireCode(t, err, ledger.CodeInsufficientFunds)

	mustTransfer(t, l, transfer(src, w, 50))
	mustTransfer(t, l, n)
	require.Equal(t, int64(50), available(t, l, dst.ID))
	requireInvariants(t, pool)
}

// TestConcurrentSameTransferID races identical creates: exactly one
// creates the transfer, the rest get it back, and money moves once.
func TestConcurrentSameTransferID(t *testing.T) {
	t.Parallel()
	l, pool := newLedger(t)
	ctx := context.Background()
	src, w := source(t, l), wallet(t, l)
	n := transfer(src, w, 42)

	const workers = 25
	var createdCount atomic.Int32
	var wg sync.WaitGroup
	start := make(chan struct{})
	errs := make(chan error, workers)
	for range workers {
		wg.Go(func() {
			<-start
			tr, created, err := l.CreateTransfer(ctx, n)
			if err != nil {
				errs <- err
				return
			}
			if created {
				createdCount.Add(1)
			}
			if tr.ID != n.ID || tr.Amount != n.Amount {
				errs <- ledger.NewError(ledger.CodeInternal, "unexpected transfer %+v", tr)
			}
		})
	}
	close(start)
	wg.Wait()
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}
	require.Equal(t, int32(1), createdCount.Load())
	require.Equal(t, int64(42), available(t, l, w.ID))
	requireInvariants(t, pool)
}

// TestConcurrentRandomTransfers runs 1,000 concurrent random transfers among
// 10 funded accounts. Every transfer must succeed or fail with
// insufficient_funds; a deadlock or any other error fails the test. Money is
// conserved and no account goes negative.
func TestConcurrentRandomTransfers(t *testing.T) {
	t.Parallel()
	const (
		numAccounts  = 10
		numTransfers = 1000
		funding      = 10_000
	)
	l, pool := newLedger(t)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	src := source(t, l)
	accts := make([]ledger.Account, numAccounts)
	for i := range accts {
		accts[i] = wallet(t, l)
		mustTransfer(t, l, transfer(src, accts[i], funding))
	}

	seed := uint64(time.Now().UnixNano())
	t.Logf("seed %d", seed)
	rng := rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15))
	plan := make([]ledger.NewTransfer, numTransfers)
	for i := range plan {
		from := rng.IntN(numAccounts)
		to := (from + 1 + rng.IntN(numAccounts-1)) % numAccounts
		plan[i] = transfer(accts[from], accts[to], 1+rng.Int64N(3*funding/2))
	}

	var ok, insufficient atomic.Int32
	errs := make(chan error, numTransfers)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for _, n := range plan {
		wg.Go(func() {
			<-start
			_, created, err := l.CreateTransfer(ctx, n)
			switch {
			case err == nil && created:
				ok.Add(1)
			case ledger.CodeOf(err) == ledger.CodeInsufficientFunds:
				insufficient.Add(1)
			default:
				errs <- err
			}
		})
	}
	close(start)
	wg.Wait()
	close(errs)
	for err := range errs {
		require.NoError(t, err, "only success or insufficient_funds is allowed (deadlock?)")
	}
	require.Equal(t, int32(numTransfers), ok.Load()+insufficient.Load())
	require.Positive(t, ok.Load(), "workload should post some transfers")
	t.Logf("posted %d, insufficient_funds %d", ok.Load(), insufficient.Load())

	var total int64
	ids := make([]string, numAccounts)
	for i, a := range accts {
		avail := available(t, l, a.ID)
		require.GreaterOrEqual(t, avail, int64(0), "account %d overdrawn", i)
		total += avail
		ids[i] = a.ID.String()
	}
	require.Equal(t, int64(numAccounts*funding), total, "money created or destroyed")

	var posted int32
	require.NoError(t, pool.QueryRow(ctx,
		`SELECT count(*) FROM transfers WHERE debit_account = ANY($1::uuid[]) AND credit_account = ANY($1::uuid[])`,
		ids).Scan(&posted))
	require.Equal(t, ok.Load(), posted, "every success, and only successes, is stored")
	requireInvariants(t, pool)
}

// TestConcurrentOverdraftAttempts drains one account from many goroutines
// at once: exactly balance/amount transfers succeed and the account never
// goes below zero.
func TestConcurrentOverdraftAttempts(t *testing.T) {
	t.Parallel()
	const (
		balance  = 1000
		amount   = 30
		attempts = 100
	)
	l, pool := newLedger(t)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	src, w := source(t, l), wallet(t, l)
	mustTransfer(t, l, transfer(src, w, balance))
	// Several sinks so the debit side is the only shared row.
	sinks := []ledger.Account{wallet(t, l), wallet(t, l), wallet(t, l)}

	var ok, insufficient atomic.Int32
	errs := make(chan error, attempts)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := range attempts {
		n := transfer(w, sinks[i%len(sinks)], amount)
		wg.Go(func() {
			<-start
			_, _, err := l.CreateTransfer(ctx, n)
			switch ledger.CodeOf(err) {
			case "":
				ok.Add(1)
			case ledger.CodeInsufficientFunds:
				insufficient.Add(1)
			default:
				errs <- err
			}
		})
	}
	close(start)
	wg.Wait()
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}
	require.Equal(t, int32(balance/amount), ok.Load())
	require.Equal(t, int32(attempts-balance/amount), insufficient.Load())
	require.Equal(t, int64(balance%amount), available(t, l, w.ID))
	var sunk int64
	for _, s := range sinks {
		sunk += available(t, l, s.ID)
	}
	require.Equal(t, int64(balance/amount*amount), sunk)
	requireInvariants(t, pool)
}
