package payments_test

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/tharun-0106/LegderLine/internal/faults"
	"github.com/tharun-0106/LegderLine/internal/idempotency"
	"github.com/tharun-0106/LegderLine/internal/ledger"
	"github.com/tharun-0106/LegderLine/internal/payments"
)

// firing fires its points every time, for any id.
type firing map[faults.Point]bool

func (f firing) Fire(p faults.Point, _ string) bool { return f[p] }

// paymentOf returns the only payment of this test's merchant.
func (e *env) paymentOf() payments.Payment {
	e.t.Helper()
	var id uuid.UUID
	require.NoError(e.t, e.pool.QueryRow(context.Background(),
		`SELECT id FROM payments WHERE merchant_id = $1`, e.merchant).Scan(&id))
	return e.payment(id)
}

// requireKeyInProgress asserts that a same-key retry is refused because the
// crashed request still holds the lease.
func (e *env) requireKeyInProgress(key string) {
	e.t.Helper()
	_, _, err := e.keys.Begin(context.Background(), e.merchant, key,
		idempotency.Fingerprint("POST", "/v1/payments", []byte(key)))
	requireCode(e.t, err, ledger.CodeInProgress)
}

// DESIGN §4 api.crash.pre_rpc: the request dies after Pre-RPC committed.
// Its lease stays held, so a retry gets in_progress until it runs out; the
// recovery worker then takes over and charges the PSP once.
func TestCrashAfterPreRPC(t *testing.T) {
	t.Parallel()
	e := newEnvWith(t, payments.Options{HoldTimeout: day, Faults: firing{faults.APICrashPreRPC: true}})
	customer, merchant := e.wallet(1000)
	lease, ctx := e.lease("k")
	_, err := e.svc.Create(ctx, lease, pay(customer, merchant, 300))
	require.ErrorIs(t, err, payments.ErrCrashed)

	p := e.paymentOf()
	require.Equal(t, payments.StatusPending, p.Status)
	require.Zero(t, e.psp.calls(), "crashed before the PSP call")
	require.EqualValues(t, 700, e.balances(customer.ID).Available, "Pre-RPC reserved the amount")
	e.requireKeyInProgress("k")

	n, err := e.recovery.RunOnce(context.Background())
	require.NoError(t, err)
	require.Zero(t, n, "lease still live")
	e.clock.Advance(idempotency.LeaseDuration)
	n, err = e.recovery.RunOnce(context.Background())
	require.NoError(t, err)
	require.Equal(t, 1, n)
	require.Equal(t, payments.StatusSucceeded, e.payment(p.ID).Status)
	require.Equal(t, 1, e.psp.calls())
	e.finish()
}

// DESIGN §4 api.crash.post_rpc: the PSP charged, then the request died
// before Post-RPC. Recovery finds the charge under the payment's key and
// settles without charging again.
func TestCrashAfterPostRPC(t *testing.T) {
	t.Parallel()
	e := newEnvWith(t, payments.Options{HoldTimeout: day, Faults: firing{faults.APICrashPostRPC: true}})
	customer, merchant := e.wallet(1000)
	lease, ctx := e.lease("k")
	_, err := e.svc.Create(ctx, lease, pay(customer, merchant, 300))
	require.ErrorIs(t, err, payments.ErrCrashed)

	p := e.paymentOf()
	require.Equal(t, payments.StatusPending, p.Status, "Post-RPC never ran")
	require.Equal(t, 1, e.psp.calls())
	e.requireKeyInProgress("k")

	e.clock.Advance(idempotency.LeaseDuration)
	n, err := e.recovery.RunOnce(context.Background())
	require.NoError(t, err)
	require.Equal(t, 1, n)
	got := e.payment(p.ID)
	require.Equal(t, payments.StatusSucceeded, got.Status)
	require.Equal(t, "ch_"+p.ID.String(), *got.PSPChargeID)
	require.Equal(t, 1, e.psp.calls(), "recovery found the charge; it did not charge again")
	require.EqualValues(t, 700, e.balances(customer.ID).Posted)
	e.finish()
}

// The payment ID, which is also the PSP key, comes from the injected
// source, so the chaos harness can fix it per seed.
func TestNewPaymentIDSource(t *testing.T) {
	t.Parallel()
	want := uuid.New()
	var gotMerchant, gotKey string
	e := newEnvWith(t, payments.Options{HoldTimeout: day, NewPaymentID: func(merchantID, key string) uuid.UUID {
		gotMerchant, gotKey = merchantID, key
		return want
	}})
	customer, merchant := e.wallet(1000)
	lease, ctx := e.lease("k")
	p, err := e.svc.Create(ctx, lease, pay(customer, merchant, 300))
	require.NoError(t, err)
	require.Equal(t, want, p.ID)
	require.Equal(t, e.merchant, gotMerchant)
	require.Equal(t, "k", gotKey)
	require.Equal(t, want.String(), e.psp.log()[0].Key)
	e.finish()
}
