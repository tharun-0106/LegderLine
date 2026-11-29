package payments_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"

	"github.com/tharun-0106/LegderLine/internal/idempotency"
	"github.com/tharun-0106/LegderLine/internal/invariants"
	"github.com/tharun-0106/LegderLine/internal/ledger"
	"github.com/tharun-0106/LegderLine/internal/payments"
	"github.com/tharun-0106/LegderLine/internal/psp"
)

const day = 24 * time.Hour

func TestNewRejectsBadHold(t *testing.T) {
	t.Parallel()
	for _, h := range []time.Duration{0, 500 * time.Millisecond, 1500 * time.Millisecond, 31 * day} {
		_, err := payments.New(nil, nil, nil, nil, nil, payments.Options{HoldTimeout: h})
		require.Error(t, err, h)
	}
}

func TestCreateSucceeds(t *testing.T) {
	t.Parallel()
	e := newEnv(t, day)
	customer, merchant := e.wallet(1000)
	lease, ctx := e.lease("k")

	p, err := e.svc.Create(ctx, lease, pay(customer, merchant, 300))
	require.NoError(t, err)
	require.Equal(t, payments.StatusSucceeded, p.Status)
	require.Equal(t, "ch_"+p.ID.String(), *p.PSPChargeID)
	require.Equal(t, e.merchant, p.MerchantID)
	require.Equal(t, "k", p.IdempotencyKey)
	require.Equal(t, customer.ID, p.DebitAccount)
	require.Equal(t, merchant.ID, p.CreditAccount)
	require.Equal(t, payments.PointPendingCreated, lease.RecoveryPoint())

	require.Equal(t, p, e.payment(p.ID))
	require.Equal(t, ledger.StatusPosted, e.transferStatus(p.TransferID))
	require.EqualValues(t, 700, e.balances(customer.ID).Available)
	require.EqualValues(t, 300, e.balances(merchant.ID).Posted)
	e.finish()
}

func TestCreateDeclined(t *testing.T) {
	t.Parallel()
	e := newEnv(t, day)
	e.psp.decline = true
	customer, merchant := e.wallet(1000)
	lease, ctx := e.lease("k")

	p, err := e.svc.Create(ctx, lease, pay(customer, merchant, 300))
	requireCode(t, err, ledger.CodePSPDeclined)
	require.Equal(t, ledger.OutcomeDefinite, ledger.CodePSPDeclined.Outcome())
	require.Equal(t, payments.StatusFailed, p.Status)
	require.Equal(t, ledger.StatusVoided, e.transferStatus(p.TransferID))
	require.EqualValues(t, 1000, e.balances(customer.ID).Available, "reservation released")
	e.finish()
}

func TestCreateInsufficientFundsStoresNothing(t *testing.T) {
	t.Parallel()
	e := newEnv(t, day)
	customer, merchant := e.wallet(100)
	lease, ctx := e.lease("k")

	_, err := e.svc.Create(ctx, lease, pay(customer, merchant, 101))
	requireCode(t, err, ledger.CodeInsufficientFunds)
	require.Equal(t, idempotency.PointStarted, lease.RecoveryPoint())
	var n int
	require.NoError(t, e.pool.QueryRow(context.Background(),
		`SELECT count(*) FROM payments WHERE merchant_id = $1`, e.merchant).Scan(&n))
	require.Zero(t, n)
	require.Zero(t, e.psp.calls(), "no PSP call without a reservation")
	e.finish()
}

// A PSP timeout is indeterminate: the payment stays pending, the client is
// told to retry with the same key, and either the retry or the recovery
// worker settles it.
func TestCreateTimeoutThenRetryResumes(t *testing.T) {
	t.Parallel()
	for _, charged := range []bool{false, true} {
		t.Run(map[bool]string{false: "not charged", true: "charged"}[charged], func(t *testing.T) {
			t.Parallel()
			e := newEnv(t, day)
			e.psp.chargeFaults = []bool{charged}
			customer, merchant := e.wallet(1000)
			lease, ctx := e.lease("k")

			p, err := e.svc.Create(ctx, lease, pay(customer, merchant, 300))
			requireCode(t, err, ledger.CodePSPTimeout)
			require.Equal(t, ledger.OutcomeIndeterminate, ledger.CodePSPTimeout.Outcome())
			require.Equal(t, payments.StatusPending, p.Status)
			require.EqualValues(t, 700, e.balances(customer.ID).Available, "still reserved")
			require.NoError(t, lease.Release(ctx)) // the middleware's 5xx path

			retry, ctx := e.lease("k")
			require.Equal(t, payments.PointPendingCreated, retry.RecoveryPoint())
			again, err := e.svc.Create(ctx, retry, pay(customer, merchant, 300))
			require.NoError(t, err)
			require.Equal(t, p.ID, again.ID, "resumed, not created anew")
			require.Equal(t, payments.StatusSucceeded, again.Status)
			require.Len(t, e.psp.log(), 1)
			require.EqualValues(t, 700, e.balances(customer.ID).Available)
			e.finish()
		})
	}
}

func TestRecoveryAfterTimeout(t *testing.T) {
	t.Parallel()
	e := newEnv(t, day)
	e.psp.chargeFaults = []bool{true}
	customer, merchant := e.wallet(1000)
	lease, ctx := e.lease("k")
	p, err := e.svc.Create(ctx, lease, pay(customer, merchant, 300))
	requireCode(t, err, ledger.CodePSPTimeout)

	// The request still holds its lease: recovery leaves it alone.
	n, err := e.recovery.RunOnce(context.Background())
	require.NoError(t, err)
	require.Zero(t, n)
	require.NoError(t, lease.Release(ctx))

	n, err = e.recovery.RunOnce(context.Background())
	require.NoError(t, err)
	require.Equal(t, 1, n)
	got := e.payment(p.ID)
	require.Equal(t, payments.StatusSucceeded, got.Status)
	require.Equal(t, 1, e.psp.calls(), "found by GET, not charged again")

	// The settling transition is attributed to the request's key (I4).
	var keyed int
	require.NoError(t, e.pool.QueryRow(context.Background(), `
		SELECT count(*) FROM transfer_transitions
		WHERE transfer_id = $1 AND idem_merchant_id = $2 AND idem_key = 'k'`, p.TransferID, e.merchant).Scan(&keyed))
	require.Equal(t, 2, keyed)

	// The key has no stored response yet: a retry renders the final state.
	retry, ctx := e.lease("k")
	again, err := e.svc.Create(ctx, retry, pay(customer, merchant, 300))
	require.NoError(t, err)
	require.Equal(t, got, again)
	e.finish()
}

// A crash right after Pre-RPC leaves a reservation and an expired lease;
// the worker takes the lease over, finds no charge and re-sends it.
func TestRecoveryAfterCrashBeforeRPC(t *testing.T) {
	t.Parallel()
	e := newEnv(t, day)
	customer, merchant := e.wallet(1000)
	lease, ctx := e.lease("k")
	p, err := e.svc.PreRPCForTest(ctx, lease, pay(customer, merchant, 300))
	require.NoError(t, err)

	n, err := e.recovery.RunOnce(context.Background())
	require.NoError(t, err)
	require.Zero(t, n, "lease still live")
	e.clock.Advance(idempotency.LeaseDuration)

	e.psp.getFails = 1 // the first pass cannot reach the PSP
	n, err = e.recovery.RunOnce(context.Background())
	require.NoError(t, err)
	require.Zero(t, n)
	require.Equal(t, payments.StatusPending, e.payment(p.ID).Status)

	n, err = e.recovery.RunOnce(context.Background())
	require.NoError(t, err)
	require.Equal(t, 1, n)
	require.Equal(t, payments.StatusSucceeded, e.payment(p.ID).Status)
	require.Equal(t, 1, e.psp.calls())

	// The crashed request's lease was taken over: it can no longer finish.
	require.ErrorIs(t, lease.Complete(ctx, idempotency.Response{Code: 201, Body: []byte("{}")}), idempotency.ErrLeaseLost)
	e.finish()
}

// If the hold expired and the PSP never saw a charge, the payment fails
// without charging: a capture could no longer be posted.
func TestRecoveryAfterHoldExpired(t *testing.T) {
	t.Parallel()
	e := newEnv(t, time.Minute)
	customer, merchant := e.wallet(1000)
	lease, ctx := e.lease("k")
	p, err := e.svc.PreRPCForTest(ctx, lease, pay(customer, merchant, 300))
	require.NoError(t, err)

	e.clock.Advance(time.Minute)
	n, err := e.recovery.RunOnce(context.Background())
	require.NoError(t, err)
	require.Zero(t, n, "past the deadline but not yet expired: wait for the sweeper")
	require.Zero(t, e.psp.calls())

	expireTransfer(t, e, p.TransferID)
	n, err = e.recovery.RunOnce(context.Background())
	require.NoError(t, err)
	require.Equal(t, 1, n)
	got := e.payment(p.ID)
	require.Equal(t, payments.StatusFailed, got.Status)
	require.Nil(t, got.PSPChargeID)
	require.Zero(t, e.psp.calls())
	require.EqualValues(t, 1000, e.balances(customer.ID).Available)
	e.finish()
}

func expireTransfer(t *testing.T, e *env, id uuid.UUID) {
	t.Helper()
	_, err := e.ledger.Expire(context.Background(), id)
	require.NoError(t, err)
}

func event(p payments.Payment, typ psp.EventType, status psp.Status) psp.Event {
	ch := psp.Charge{ID: "ch_" + p.ID.String(), Key: p.ID.String(), Amount: p.Amount, Currency: p.Currency, Status: status}
	return psp.Event{ID: psp.EventID(ch.ID, typ), Type: typ, Charge: ch}
}

func TestWebhook(t *testing.T) {
	t.Parallel()
	e := newEnv(t, day)
	e.psp.chargeFaults = []bool{true}
	customer, merchant := e.wallet(1000)
	lease, ctx := e.lease("k")
	p, err := e.svc.Create(ctx, lease, pay(customer, merchant, 300))
	requireCode(t, err, ledger.CodePSPTimeout)
	bg := context.Background()

	// charge.pending carries no outcome.
	res, err := e.svc.HandleWebhook(bg, event(p, psp.EventChargePending, psp.StatusCaptured))
	require.NoError(t, err)
	require.Equal(t, payments.WebhookIgnored, res)
	require.Equal(t, payments.StatusPending, e.payment(p.ID).Status)

	succeeded := event(p, psp.EventChargeSucceeded, psp.StatusCaptured)
	res, err = e.svc.HandleWebhook(bg, succeeded)
	require.NoError(t, err)
	require.Equal(t, payments.WebhookApplied, res)
	require.Equal(t, payments.StatusSucceeded, e.payment(p.ID).Status)

	res, err = e.svc.HandleWebhook(bg, succeeded)
	require.NoError(t, err)
	require.Equal(t, payments.WebhookDuplicate, res)

	// Stale and contradicting events are recorded and ignored.
	res, err = e.svc.HandleWebhook(bg, event(p, psp.EventChargeFailed, psp.StatusDeclined))
	require.NoError(t, err)
	require.Equal(t, payments.WebhookIgnored, res)
	require.Equal(t, payments.StatusSucceeded, e.payment(p.ID).Status)

	var events int
	require.NoError(t, e.pool.QueryRow(bg, `SELECT count(*) FROM psp_events WHERE payment_id = $1`, p.ID).Scan(&events))
	require.Equal(t, 3, events)

	// The original request's Post-RPC path converges on the same state.
	require.NoError(t, lease.Release(ctx))
	retry, ctx := e.lease("k")
	again, err := e.svc.Create(ctx, retry, pay(customer, merchant, 300))
	require.NoError(t, err)
	require.Equal(t, payments.StatusSucceeded, again.Status)
	require.EqualValues(t, 700, e.balances(customer.ID).Available)
	e.finish()
}

func TestWebhookRejects(t *testing.T) {
	t.Parallel()
	e := newEnv(t, day)
	bg := context.Background()
	unknown := payments.Payment{ID: uuid.New(), Amount: 1, Currency: "INR"}
	_, err := e.svc.HandleWebhook(bg, event(unknown, psp.EventChargeSucceeded, psp.StatusCaptured))
	requireCode(t, err, ledger.CodeNotFound)

	bad := []psp.Event{
		{},
		{ID: "e", Type: psp.EventChargeSucceeded, Charge: psp.Charge{ID: "c", Key: "not-a-uuid", Status: psp.StatusCaptured}},
		event(unknown, psp.EventChargeSucceeded, psp.StatusDeclined),
		event(unknown, "charge.refunded", psp.StatusCaptured),
	}
	for _, ev := range bad {
		_, err := e.svc.HandleWebhook(bg, ev)
		requireCode(t, err, ledger.CodeValidationFailed)
	}
	e.finish()
}

// TestCheckDetectsI5 corrupts payments inside a rolled-back REPEATABLE READ
// transaction (triggers off), as the other detection tests do.
func TestCheckDetectsI5(t *testing.T) {
	t.Parallel()
	e := newEnv(t, day)
	customer, merchant := e.wallet(1000)
	lease, ctx := e.lease("ok")
	ok, err := e.svc.Create(ctx, lease, pay(customer, merchant, 300))
	require.NoError(t, err)
	e.psp.decline = true
	lease, ctx = e.lease("declined")
	declined, err := e.svc.Create(ctx, lease, pay(customer, merchant, 200))
	requireCode(t, err, ledger.CodePSPDeclined)
	e.psp.decline = false
	charges := e.psp.log()

	tests := []struct {
		name    string
		sql     string
		arg     uuid.UUID
		charges []psp.Charge
		inMsg   string
	}{
		{"succeeded but transfer voided", `UPDATE transfers SET status = 'voided' WHERE id = $1`, ok.TransferID, nil, "succeeded but transfer"},
		{"failed but transfer posted", `UPDATE transfers SET status = 'posted' WHERE id = $1`, declined.TransferID, nil, "failed but transfer"},
		{"captured charge, payment failed", `UPDATE payments SET status = 'failed' WHERE id = $1`, ok.ID, charges, "captured but payment failed"},
		{"declined charge, payment succeeded", `UPDATE payments SET status = 'succeeded' WHERE id = $1`, declined.ID, charges, "declined but payment succeeded"},
		{"charge recorded wrong", `UPDATE payments SET psp_charge_id = 'ch_other' WHERE id = $1`, ok.ID, charges, "records charge ch_other"},
		{"key charged twice", `SELECT $1::uuid`, ok.ID, append(append([]psp.Charge(nil), charges...), charges[0]), "charged 2 times"},
		{"charge without payment", `SELECT $1::uuid`, ok.ID,
			[]psp.Charge{{ID: "ch_x", Key: uuid.NewString(), Amount: 1, Currency: "INR", Status: psp.StatusCaptured}}, "no payment with this key"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			// Not parallel: the subtests corrupt the same rows, and a parallel
			// one would wait on another's uncommitted change, holding a pooled
			// connection for the whole wait.
			bg := context.Background()
			tx, err := e.pool.BeginTx(bg, pgx.TxOptions{IsoLevel: pgx.RepeatableRead})
			require.NoError(t, err)
			defer func() { _ = tx.Rollback(bg) }()
			_, err = tx.Exec(bg, `SET LOCAL session_replication_role = replica`)
			require.NoError(t, err)
			_, err = tx.Exec(bg, tc.sql, tc.arg)
			require.NoError(t, err)
			var opts []invariants.Option
			if tc.charges != nil {
				opts = append(opts, invariants.WithPSPCharges(tc.charges))
			}
			err = invariants.CheckTx(bg, tx, opts...)
			var vs invariants.Violations
			require.ErrorAs(t, err, &vs)
			found := false
			for _, v := range vs {
				found = found || (v.Invariant == "I5" && strings.Contains(v.Detail, tc.inMsg))
			}
			require.True(t, found, "I5 %q not reported: %v", tc.inMsg, err)
		})
	}
	e.finish()
}
