package payments_test

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/tharun-0106/LegderLine/internal/clock"
	"github.com/tharun-0106/LegderLine/internal/idempotency"
	"github.com/tharun-0106/LegderLine/internal/invariants"
	"github.com/tharun-0106/LegderLine/internal/ledger"
	"github.com/tharun-0106/LegderLine/internal/payments"
	"github.com/tharun-0106/LegderLine/internal/psp"
	"github.com/tharun-0106/LegderLine/internal/testdb"
)

var epoch = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

// fakePSP is a scripted psp.Client with its own charge log.
type fakePSP struct {
	mu      sync.Mutex
	decline bool
	// chargeFaults is consumed one per Charge call: each entry makes that
	// call indeterminate, after charging if the entry is true.
	chargeFaults []bool
	getFails     int
	charges      map[string]psp.Charge
	order        []string
	chargeCalls  int
}

var _ psp.Client = (*fakePSP)(nil)

func (f *fakePSP) Charge(_ context.Context, req psp.ChargeRequest) (psp.Charge, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.chargeCalls++
	if len(f.chargeFaults) > 0 {
		charged := f.chargeFaults[0]
		f.chargeFaults = f.chargeFaults[1:]
		if charged {
			f.create(req)
		}
		return psp.Charge{}, &psp.IndeterminateError{Op: "charge", Err: errors.New("fake timeout")}
	}
	return f.create(req), nil
}

func (f *fakePSP) create(req psp.ChargeRequest) psp.Charge {
	if f.charges == nil {
		f.charges = map[string]psp.Charge{}
	}
	if ch, ok := f.charges[req.Key]; ok {
		return ch
	}
	ch := psp.Charge{ID: "ch_" + req.Key, Key: req.Key, Amount: req.Amount, Currency: req.Currency, Status: psp.StatusCaptured}
	if f.decline {
		ch.Status = psp.StatusDeclined
	}
	f.charges[req.Key] = ch
	f.order = append(f.order, req.Key)
	return ch
}

func (f *fakePSP) GetCharge(_ context.Context, key string) (psp.Charge, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.getFails > 0 {
		f.getFails--
		return psp.Charge{}, &psp.IndeterminateError{Op: "get charge", Err: errors.New("fake timeout")}
	}
	ch, ok := f.charges[key]
	if !ok {
		return psp.Charge{}, psp.ErrNotFound
	}
	return ch, nil
}

func (f *fakePSP) log() []psp.Charge {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]psp.Charge, len(f.order))
	for i, k := range f.order {
		out[i] = f.charges[k]
	}
	return out
}

func (f *fakePSP) calls() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.chargeCalls
}

type env struct {
	t        *testing.T
	pool     *pgxpool.Pool
	clock    *clock.Fake
	ledger   *ledger.Ledger
	keys     *idempotency.Store
	psp      *fakePSP
	svc      *payments.Service
	recovery *payments.Recovery
	merchant string
}

func newEnv(t *testing.T, hold time.Duration) *env {
	t.Helper()
	return newEnvWith(t, payments.Options{HoldTimeout: hold})
}

// newEnvWith is newEnv with the service's options.
func newEnvWith(t *testing.T, opts payments.Options) *env {
	t.Helper()
	pool := testdb.Pool(t)
	clk := clock.NewFake(epoch)
	log := testLog()
	l := testdb.Ledger(t, pool, clk, log)
	keys := idempotency.NewStore(pool, clk, log)
	f := &fakePSP{}
	svc, err := payments.New(pool, l, f, clk, log, opts)
	require.NoError(t, err)
	rec, err := payments.NewRecovery(svc, keys, time.Second, 2, log)
	require.NoError(t, err)
	merchant := "test-" + uuid.NewString()
	return &env{t: t, pool: pool, clock: clk, ledger: l, keys: keys, psp: f, svc: svc,
		recovery: rec.ScopeToMerchant(merchant), merchant: merchant}
}

// lease begins a request with key, as the middleware would, and returns
// the lease and the request context carrying the key.
func (e *env) lease(key string) (*idempotency.Lease, context.Context) {
	e.t.Helper()
	ctx := context.Background()
	replay, lease, err := e.keys.Begin(ctx, e.merchant, key, idempotency.Fingerprint("POST", "/v1/payments", []byte(key)))
	require.NoError(e.t, err)
	require.Nil(e.t, replay)
	return lease, ledger.WithIdempotencyKey(ctx, e.merchant, key)
}

func (e *env) account(normal ledger.NormalBalance, allowNegative bool) ledger.Account {
	e.t.Helper()
	a, err := e.ledger.CreateAccount(context.Background(), ledger.NewAccount{Currency: "INR", NormalBalance: normal, AllowNegative: allowNegative})
	require.NoError(e.t, err)
	return a
}

// wallet returns a customer wallet holding amount and a merchant account.
func (e *env) wallet(amount int64) (customer, merchant ledger.Account) {
	e.t.Helper()
	src := e.account(ledger.NormalCredit, true)
	customer = e.account(ledger.NormalCredit, false)
	merchant = e.account(ledger.NormalCredit, false)
	_, _, err := e.ledger.CreateTransfer(context.Background(), ledger.NewTransfer{
		ID: uuid.New(), DebitAccount: src.ID, CreditAccount: customer.ID, Amount: amount, Currency: "INR"})
	require.NoError(e.t, err)
	return customer, merchant
}

func pay(from, to ledger.Account, amount int64) payments.NewPayment {
	return payments.NewPayment{Amount: amount, Currency: "INR", DebitAccount: from.ID, CreditAccount: to.ID}
}

func (e *env) balances(id uuid.UUID) ledger.Balances {
	e.t.Helper()
	a, err := e.ledger.GetAccount(context.Background(), id)
	require.NoError(e.t, err)
	return a.Balances()
}

func (e *env) payment(id uuid.UUID) payments.Payment {
	e.t.Helper()
	p, err := e.svc.Get(context.Background(), id)
	require.NoError(e.t, err)
	return p
}

func (e *env) transferStatus(id uuid.UUID) ledger.Status {
	e.t.Helper()
	var s string
	require.NoError(e.t, e.pool.QueryRow(context.Background(), `SELECT status FROM transfers WHERE id = $1`, id).Scan(&s))
	return ledger.Status(s)
}

// pendingOf counts this test's payments still pending.
func (e *env) pendingOf() int {
	e.t.Helper()
	var n int
	require.NoError(e.t, e.pool.QueryRow(context.Background(),
		`SELECT count(*) FROM payments WHERE merchant_id = $1 AND status = 'pending'`, e.merchant).Scan(&n))
	return n
}

// finish is the end of every test: nothing of this test is left pending,
// and every invariant holds, including I5 against the fake PSP's log
// (CLAUDE.md rule 7).
func (e *env) finish() {
	e.t.Helper()
	require.Zero(e.t, e.pendingOf(), "payments stuck pending")
	require.NoError(e.t, invariants.Check(context.Background(), e.pool, invariants.WithPSPCharges(e.psp.log())))
}

func requireCode(t *testing.T, err error, code ledger.Code) {
	t.Helper()
	require.Error(t, err)
	require.Equal(t, code, ledger.CodeOf(err), "error: %v", err)
}

// testLog discards logs unless PAYMENTS_TEST_LOG is set.
func testLog() *slog.Logger {
	if os.Getenv("PAYMENTS_TEST_LOG") != "" {
		return slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelDebug}))
	}
	return slog.New(slog.DiscardHandler)
}
