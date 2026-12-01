package httpapi

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/tharun-0106/LegderLine/internal/clock"
	"github.com/tharun-0106/LegderLine/internal/faults"
	"github.com/tharun-0106/LegderLine/internal/idempotency"
	"github.com/tharun-0106/LegderLine/internal/invariants"
	"github.com/tharun-0106/LegderLine/internal/ledger"
	"github.com/tharun-0106/LegderLine/internal/payments"
	"github.com/tharun-0106/LegderLine/internal/psp"
	"github.com/tharun-0106/LegderLine/internal/psp/mock"
	"github.com/tharun-0106/LegderLine/internal/testdb"
)

// pspTimeout is the PSP client's timeout in these tests. A hanging fault
// costs this much real time.
const pspTimeout = 2 * time.Second

// firstN fires each listed point for the first n arrivals of each id.
type firstN struct {
	mu   sync.Mutex
	n    map[faults.Point]int
	seen map[string]int
}

func once(points ...faults.Point) *firstN {
	f := &firstN{n: map[faults.Point]int{}, seen: map[string]int{}}
	for _, p := range points {
		f.n[p] = 1
	}
	return f
}

func (f *firstN) Fire(p faults.Point, id string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	k := string(p) + "/" + id
	if f.seen[k] < f.n[p] {
		f.seen[k]++
		return true
	}
	return false
}

// always fires the points on every arrival, through the seeded injector.
func always(t *testing.T, points ...faults.Point) faults.Injector {
	t.Helper()
	cfg := faults.Config{}
	for _, p := range points {
		cfg[p] = 1
	}
	s, err := faults.NewSeeded(1, cfg)
	require.NoError(t, err)
	return s
}

type payEnv struct {
	t        *testing.T
	pool     *pgxpool.Pool
	clock    *clock.Fake
	psp      *mock.PSP
	url      string
	http     *http.Client
	recovery *payments.Recovery
	merchant string
}

// newPayEnv serves the real router over HTTP with its own merchant, wired
// to a mock PSP with the given faults whose webhooks come back to it.
func newPayEnv(t *testing.T, in faults.Injector) *payEnv {
	t.Helper()
	ctx := context.Background()
	pool := testdb.Pool(t)
	clk := clock.NewFake(apiEpoch)
	log := discardLogger()
	l := testdb.Ledger(t, pool, clk, log)
	keys := idempotency.NewStore(pool, clk, log)
	m := mock.New(mock.Options{Clock: clk, Faults: in, WebhookDelay: time.Minute, Log: log})
	pspSrv, err := mock.Serve(ctx, m)
	require.NoError(t, err)
	svc, err := payments.New(pool, l, psp.NewHTTPClient(pspSrv.URL, pspTimeout), clk, log,
		payments.Options{HoldTimeout: 24 * time.Hour, Faults: in})
	require.NoError(t, err)
	merchant := "test-" + uuid.NewString()
	srv := httptest.NewServer(NewRouter(Config{
		Ledger: l, Keys: keys, Payments: svc, Log: log,
		Merchant: func(*http.Request) string { return merchant },
	}))
	m.SetWebhookURL(srv.URL + "/v1/webhooks/psp")
	rec, err := payments.NewRecovery(svc, keys, time.Second, 100, log)
	require.NoError(t, err)
	t.Cleanup(func() {
		m.Close()
		require.NoError(t, pspSrv.Close())
		srv.Close()
	})
	return &payEnv{t: t, pool: pool, clock: clk, psp: m, url: srv.URL,
		http: &http.Client{Timeout: 10 * time.Second}, recovery: rec.ScopeToMerchant(merchant), merchant: merchant}
}

func (e *payEnv) do(method, path, key, body string) (int, []byte) {
	e.t.Helper()
	req, err := http.NewRequest(method, e.url+path, strings.NewReader(body))
	require.NoError(e.t, err)
	if key != "" {
		req.Header.Set(idempotency.Header, key)
	}
	resp, err := e.http.Do(req)
	require.NoError(e.t, err)
	defer func() { _ = resp.Body.Close() }()
	b, err := io.ReadAll(resp.Body)
	require.NoError(e.t, err)
	require.Equal(e.t, "application/json", resp.Header.Get("Content-Type"))
	return resp.StatusCode, b
}

func (e *payEnv) account(normal string, allowNegative bool) accountJSON {
	e.t.Helper()
	status, body := e.do(http.MethodPost, "/v1/accounts", uuid.NewString(),
		mustJSON(e.t, map[string]any{"currency": "INR", "normal_balance": normal, "allow_negative": allowNegative}))
	require.Equal(e.t, http.StatusCreated, status, string(body))
	var a accountJSON
	require.NoError(e.t, json.Unmarshal(body, &a))
	return a
}

// wallet returns a customer wallet holding amount and a merchant account.
func (e *payEnv) wallet(amount int64) (customer, merchant accountJSON) {
	e.t.Helper()
	src := e.account("credit", true)
	customer = e.account("credit", false)
	merchant = e.account("credit", false)
	status, body := e.do(http.MethodPost, "/v1/transfers", uuid.NewString(), mustJSON(e.t, map[string]any{
		"id": uuid.NewString(), "debit_account": src.ID, "credit_account": customer.ID, "amount": amount, "currency": "INR"}))
	require.Equal(e.t, http.StatusCreated, status, string(body))
	return customer, merchant
}

func (e *payEnv) payBody(from, to accountJSON, amount int64) string {
	return mustJSON(e.t, map[string]any{"amount": amount, "currency": "INR", "debit_account": from.ID, "credit_account": to.ID})
}

func (e *payEnv) available(id uuid.UUID) int64 {
	e.t.Helper()
	status, body := e.do(http.MethodGet, "/v1/accounts/"+id.String(), "", "")
	require.Equal(e.t, http.StatusOK, status)
	var a accountJSON
	require.NoError(e.t, json.Unmarshal(body, &a))
	return a.Balances.Available
}

// onlyPayment returns this test's single payment.
func (e *payEnv) onlyPayment() paymentJSON {
	e.t.Helper()
	var id uuid.UUID
	require.NoError(e.t, e.pool.QueryRow(context.Background(),
		`SELECT id FROM payments WHERE merchant_id = $1`, e.merchant).Scan(&id))
	return e.getPayment(id)
}

func (e *payEnv) getPayment(id uuid.UUID) paymentJSON {
	e.t.Helper()
	status, body := e.do(http.MethodGet, "/v1/payments/"+id.String(), "", "")
	require.Equal(e.t, http.StatusOK, status, string(body))
	var p paymentJSON
	require.NoError(e.t, json.Unmarshal(body, &p))
	return p
}

func (e *payEnv) count(sql string, args ...any) int {
	e.t.Helper()
	var n int
	require.NoError(e.t, e.pool.QueryRow(context.Background(), sql, args...).Scan(&n))
	return n
}

// postedTransitions counts the transfer's transitions into posted.
func (e *payEnv) postedTransitions(transferID uuid.UUID) int {
	return e.count(`SELECT count(*) FROM transfer_transitions WHERE transfer_id = $1 AND to_status = 'posted'`, transferID)
}

// settle ends every payment test: deliver every webhook (advancing past
// any delay), run recovery, then require that nothing is stuck pending and
// that I1–I6 hold, I5 against the mock PSP's charge log (CLAUDE.md rule 7).
func (e *payEnv) settle() {
	e.t.Helper()
	ctx := context.Background()
	e.clock.Advance(time.Minute)
	e.psp.WaitWebhooks()
	// Leases of requests that timed out were released; a crashed one would
	// expire after LeaseDuration.
	e.clock.Advance(idempotency.LeaseDuration)
	_, err := e.recovery.RunOnce(ctx)
	require.NoError(e.t, err)
	e.psp.WaitWebhooks()
	require.Zero(e.t, e.count(`SELECT count(*) FROM payments WHERE merchant_id = $1 AND status = 'pending'`, e.merchant),
		"payments stuck pending after recovery")
	require.NoError(e.t, invariants.Check(ctx, e.pool, invariants.WithPSPCharges(e.psp.Charges())))
}

func TestPaymentSucceeds(t *testing.T) {
	t.Parallel()
	e := newPayEnv(t, faults.Noop{})
	customer, merchant := e.wallet(1000)
	key, body := uuid.NewString(), e.payBody(customer, merchant, 300)

	status, resp := e.do(http.MethodPost, "/v1/payments", key, body)
	require.Equal(t, http.StatusCreated, status, string(resp))
	var p paymentJSON
	require.NoError(t, json.Unmarshal(resp, &p))
	require.Equal(t, "succeeded", p.Status)
	require.EqualValues(t, 300, p.Amount)
	require.Equal(t, customer.ID, p.DebitAccount)
	require.Equal(t, merchant.ID, p.CreditAccount)
	require.Equal(t, "ch_"+p.ID.String(), *p.PSPChargeID)
	require.EqualValues(t, 700, e.available(customer.ID))
	require.EqualValues(t, 300, e.available(merchant.ID))

	// A retry replays the stored response byte for byte; GET agrees.
	status, again := e.do(http.MethodPost, "/v1/payments", key, body)
	require.Equal(t, http.StatusCreated, status)
	require.Equal(t, resp, again)
	require.Equal(t, p, e.getPayment(p.ID))
	require.Equal(t, 1, e.psp.Requests(p.ID.String()))
	e.settle()
}

func TestPaymentDeclined(t *testing.T) {
	t.Parallel()
	e := newPayEnv(t, always(t, faults.PSPDecline))
	customer, merchant := e.wallet(1000)
	key, body := uuid.NewString(), e.payBody(customer, merchant, 300)

	status, resp := e.do(http.MethodPost, "/v1/payments", key, body)
	require.Equal(t, http.StatusPaymentRequired, status, string(resp))
	requireErrorBody(t, resp, ledger.CodePSPDeclined, ledger.OutcomeDefinite)
	status, again := e.do(http.MethodPost, "/v1/payments", key, body)
	require.Equal(t, http.StatusPaymentRequired, status)
	require.Equal(t, resp, again, "a definite error is stored and replayed")

	p := e.onlyPayment()
	require.Equal(t, "failed", p.Status)
	require.EqualValues(t, 1000, e.available(customer.ID), "reservation released")
	require.Equal(t, 1, e.count(`SELECT count(*) FROM transfers WHERE id = $1 AND status = 'voided'`, p.TransferID))
	e.settle()
}

func TestPaymentValidation(t *testing.T) {
	t.Parallel()
	e := newPayEnv(t, faults.Noop{})
	customer, merchant := e.wallet(100)

	status, resp := e.do(http.MethodPost, "/v1/payments", uuid.NewString(), e.payBody(customer, merchant, 101))
	require.Equal(t, http.StatusUnprocessableEntity, status, string(resp))
	requireErrorBody(t, resp, ledger.CodeInsufficientFunds, ledger.OutcomeDefinite)

	for _, body := range []string{
		`{"amount": 1.5, "currency": "INR"}`,
		`{"amount": "100", "currency": "INR"}`,
		e.payBody(customer, customer, 10),
		e.payBody(customer, merchant, 0),
		`{"amount": 10, "currency": "INR", "debit_account": "` + customer.ID.String() + `", "credit_account": "` + merchant.ID.String() + `", "tip": 1}`,
	} {
		status, resp := e.do(http.MethodPost, "/v1/payments", uuid.NewString(), body)
		require.Equal(t, http.StatusBadRequest, status, "%s: %s", body, resp)
		requireErrorBody(t, resp, ledger.CodeValidationFailed, ledger.OutcomeDefinite)
	}
	require.Zero(t, e.count(`SELECT count(*) FROM payments WHERE merchant_id = $1`, e.merchant))

	// Idempotency-Key is required on both new mutating routes.
	for _, path := range []string{"/v1/payments", "/v1/webhooks/psp"} {
		status, resp := e.do(http.MethodPost, path, "", e.payBody(customer, merchant, 10))
		require.Equal(t, http.StatusBadRequest, status, path)
		e := requireErrorBody(t, resp, ledger.CodeValidationFailed, ledger.OutcomeDefinite)
		require.Contains(t, e.Message, "Idempotency-Key")
	}

	status, resp = e.do(http.MethodGet, "/v1/payments/"+uuid.NewString(), "", "")
	require.Equal(t, http.StatusNotFound, status, string(resp))
	status, _ = e.do(http.MethodGet, "/v1/payments/nope", "", "")
	require.Equal(t, http.StatusBadRequest, status)
	e.settle()
}

// 20 concurrent requests with one key: one payment, one PSP charge.
func TestPaymentConcurrentSameKey(t *testing.T) {
	t.Parallel()
	e := newPayEnv(t, faults.Noop{})
	customer, merchant := e.wallet(1000)
	key, body := uuid.NewString(), e.payBody(customer, merchant, 300)

	var wg sync.WaitGroup
	statuses := make([]int, 20)
	for i := range statuses {
		wg.Go(func() { statuses[i], _ = e.do(http.MethodPost, "/v1/payments", key, body) })
	}
	wg.Wait()
	for _, s := range statuses {
		require.Contains(t, []int{http.StatusCreated, http.StatusConflict}, s)
	}
	status, _ := e.do(http.MethodPost, "/v1/payments", key, body)
	require.Equal(t, http.StatusCreated, status)
	require.Equal(t, 1, e.count(`SELECT count(*) FROM payments WHERE merchant_id = $1`, e.merchant))
	require.Len(t, e.psp.Charges(), 1)
	require.EqualValues(t, 700, e.available(customer.ID))
	e.settle()
}

// PSP timeout: the outcome is unknown, so the client gets 504
// indeterminate and the payment stays pending. Recovery (re-sending the
// idempotent charge if the PSP has none) or a same-key retry settles it.
func TestPaymentFaultTimeout(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name  string
		point faults.Point
	}{
		{"before charging", faults.PSPTimeout},
		{"after charging", faults.PSPTimeoutAfterCharge},
	} {
		t.Run(tc.name+" then recovery", func(t *testing.T) {
			t.Parallel()
			e := newPayEnv(t, once(tc.point))
			customer, merchant := e.wallet(1000)
			key, body := uuid.NewString(), e.payBody(customer, merchant, 300)

			status, resp := e.do(http.MethodPost, "/v1/payments", key, body)
			require.Equal(t, http.StatusGatewayTimeout, status, string(resp))
			requireErrorBody(t, resp, ledger.CodePSPTimeout, ledger.OutcomeIndeterminate)
			p := e.onlyPayment()
			if tc.point == faults.PSPTimeout {
				require.Equal(t, "pending", p.Status, "nothing charged, nothing settled")
				require.EqualValues(t, 700, e.available(customer.ID), "funds stay reserved")
			}

			n, err := e.recovery.RunOnce(context.Background())
			require.NoError(t, err)
			e.psp.WaitWebhooks()
			got := e.getPayment(p.ID)
			require.Equal(t, "succeeded", got.Status, "settled by recovery (or the webhook)")
			if tc.point == faults.PSPTimeout {
				require.Equal(t, 1, n)
				require.Equal(t, 2, e.psp.Requests(p.ID.String()), "recovery re-sent the charge")
			}
			require.Len(t, e.psp.Charges(), 1)
			require.Equal(t, 1, e.postedTransitions(p.TransferID))

			// The retry now gets the final state, which is stored.
			status, resp = e.do(http.MethodPost, "/v1/payments", key, body)
			require.Equal(t, http.StatusCreated, status, string(resp))
			status, again := e.do(http.MethodPost, "/v1/payments", key, body)
			require.Equal(t, http.StatusCreated, status)
			require.Equal(t, resp, again)
			require.EqualValues(t, 700, e.available(customer.ID))
			e.settle()
		})
	}

	t.Run("retry resumes the payment", func(t *testing.T) {
		t.Parallel()
		e := newPayEnv(t, once(faults.PSPTimeout))
		customer, merchant := e.wallet(1000)
		key, body := uuid.NewString(), e.payBody(customer, merchant, 300)
		status, _ := e.do(http.MethodPost, "/v1/payments", key, body)
		require.Equal(t, http.StatusGatewayTimeout, status)
		status, resp := e.do(http.MethodPost, "/v1/payments", key, body)
		require.Equal(t, http.StatusCreated, status, string(resp))
		var p paymentJSON
		require.NoError(t, json.Unmarshal(resp, &p))
		require.Equal(t, e.onlyPayment().ID, p.ID, "resumed, not a second payment")
		require.Len(t, e.psp.Charges(), 1)
		e.settle()
	})
}

// The PSP charges, then answers 500. Its retry must return the original
// charge, not charge again. The webhook is held back until after the
// retry; otherwise it can settle the payment first and the retry never
// reaches the PSP.
func TestPaymentFault500AfterSuccess(t *testing.T) {
	t.Parallel()
	e := newPayEnv(t, once(faults.PSP500AfterSuccess, faults.PSPWebhookLate))
	customer, merchant := e.wallet(1000)
	key, body := uuid.NewString(), e.payBody(customer, merchant, 300)

	status, resp := e.do(http.MethodPost, "/v1/payments", key, body)
	require.Equal(t, http.StatusGatewayTimeout, status, string(resp))
	requireErrorBody(t, resp, ledger.CodePSPTimeout, ledger.OutcomeIndeterminate)

	status, resp = e.do(http.MethodPost, "/v1/payments", key, body)
	require.Equal(t, http.StatusCreated, status, string(resp))
	var p paymentJSON
	require.NoError(t, json.Unmarshal(resp, &p))
	require.Equal(t, "succeeded", p.Status)
	require.Equal(t, 2, e.psp.Requests(p.ID.String()))
	require.Len(t, e.psp.Charges(), 1, "one charge for two requests")
	require.Equal(t, 1, e.postedTransitions(p.TransferID))
	require.EqualValues(t, 700, e.available(customer.ID))

	// The held-back webhook now arrives and changes nothing.
	require.Empty(t, e.psp.Deliveries())
	e.clock.Advance(time.Minute)
	e.psp.WaitWebhooks()
	deliveries := e.psp.Deliveries()
	require.Len(t, deliveries, 1)
	require.Equal(t, http.StatusOK, deliveries[0].Status)
	require.Equal(t, 1, e.postedTransitions(p.TransferID))
	e.settle()
}

// A webhook delivered twice is applied once: the second delivery is
// replayed by the idempotency layer or dropped by psp_events.
func TestPaymentFaultDuplicateWebhook(t *testing.T) {
	t.Parallel()
	e := newPayEnv(t, always(t, faults.PSPWebhookDup))
	customer, merchant := e.wallet(1000)

	status, resp := e.do(http.MethodPost, "/v1/payments", uuid.NewString(), e.payBody(customer, merchant, 300))
	require.Equal(t, http.StatusCreated, status, string(resp))
	e.psp.WaitWebhooks()
	deliveries := e.psp.Deliveries()
	require.Len(t, deliveries, 2)
	require.Equal(t, deliveries[0].Event, deliveries[1].Event)
	for _, d := range deliveries {
		require.NoError(t, d.Err)
		require.Contains(t, []int{http.StatusOK, http.StatusConflict}, d.Status, "replay or in_progress")
	}
	p := e.onlyPayment()
	require.Equal(t, 1, e.count(`SELECT count(*) FROM psp_events WHERE payment_id = $1`, p.ID))
	require.Equal(t, 1, e.postedTransitions(p.TransferID))

	// A redelivery under another key (e.g. after key cleanup) is dropped
	// by psp_events.
	ev := mustJSON(t, deliveries[0].Event)
	status, resp = e.do(http.MethodPost, "/v1/webhooks/psp", uuid.NewString(), ev)
	require.Equal(t, http.StatusOK, status, string(resp))
	require.JSONEq(t, `{"result":"duplicate"}`, string(resp))
	require.Equal(t, 1, e.count(`SELECT count(*) FROM psp_events WHERE payment_id = $1`, p.ID))
	require.EqualValues(t, 700, e.available(customer.ID))
	e.settle()
}

// Late and out-of-order webhooks arrive after the payment is final and
// change nothing: states only move forward.
func TestPaymentFaultLateWebhook(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		points []faults.Point
		events int
	}{
		{"late", []faults.Point{faults.PSPWebhookLate}, 1},
		{"out of order", []faults.Point{faults.PSPWebhookOutOfOrder}, 2},
		{"late and out of order", []faults.Point{faults.PSPWebhookLate, faults.PSPWebhookOutOfOrder}, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			e := newPayEnv(t, always(t, tc.points...))
			customer, merchant := e.wallet(1000)
			status, resp := e.do(http.MethodPost, "/v1/payments", uuid.NewString(), e.payBody(customer, merchant, 300))
			require.Equal(t, http.StatusCreated, status, string(resp))
			var before paymentJSON
			require.NoError(t, json.Unmarshal(resp, &before))

			e.clock.Advance(time.Minute) // release a delayed webhook
			e.psp.WaitWebhooks()
			deliveries := e.psp.Deliveries()
			require.Len(t, deliveries, tc.events)
			for _, d := range deliveries {
				require.NoError(t, d.Err)
				require.Equal(t, http.StatusOK, d.Status)
			}
			if tc.events == 2 {
				require.Equal(t, psp.EventChargePending, deliveries[1].Event.Type, "stale event last")
			}
			require.Equal(t, before, e.getPayment(before.ID), "unchanged")
			require.Equal(t, tc.events, e.count(`SELECT count(*) FROM psp_events WHERE payment_id = $1`, before.ID))
			require.Equal(t, 1, e.postedTransitions(before.TransferID))
			e.settle()
		})
	}

	// A late webhook for a payment whose request timed out settles it
	// before recovery runs.
	t.Run("late webhook settles a timed-out payment", func(t *testing.T) {
		t.Parallel()
		e := newPayEnv(t, &firstN{n: map[faults.Point]int{faults.PSPTimeoutAfterCharge: 1, faults.PSPWebhookLate: 1}, seen: map[string]int{}})
		customer, merchant := e.wallet(1000)
		status, _ := e.do(http.MethodPost, "/v1/payments", uuid.NewString(), e.payBody(customer, merchant, 300))
		require.Equal(t, http.StatusGatewayTimeout, status)
		p := e.onlyPayment()
		require.Equal(t, "pending", p.Status)
		e.clock.Advance(time.Minute)
		e.psp.WaitWebhooks()
		require.Equal(t, "succeeded", e.getPayment(p.ID).Status)
		e.settle()
	})
}

// The webhook arrives and settles the payment before the PSP answers the
// charge request; Post-RPC then finds it settled and converges.
func TestPaymentFaultWebhookBeforePostRPC(t *testing.T) {
	t.Parallel()
	for _, decline := range []bool{false, true} {
		t.Run(map[bool]string{false: "captured", true: "declined"}[decline], func(t *testing.T) {
			t.Parallel()
			points := []faults.Point{faults.PSPWebhookBeforeResponse}
			if decline {
				points = append(points, faults.PSPDecline)
			}
			e := newPayEnv(t, always(t, points...))
			customer, merchant := e.wallet(1000)
			status, resp := e.do(http.MethodPost, "/v1/payments", uuid.NewString(), e.payBody(customer, merchant, 300))
			p := e.onlyPayment()
			if decline {
				require.Equal(t, http.StatusPaymentRequired, status, string(resp))
				require.Equal(t, "failed", p.Status)
				require.EqualValues(t, 1000, e.available(customer.ID))
			} else {
				require.Equal(t, http.StatusCreated, status, string(resp))
				require.Equal(t, "succeeded", p.Status)
				require.EqualValues(t, 700, e.available(customer.ID))
			}

			deliveries := e.psp.Deliveries()
			require.Len(t, deliveries, 1)
			require.Equal(t, http.StatusOK, deliveries[0].Status)
			// The webhook, not Post-RPC, moved the transfer: the transition
			// carries the webhook's key.
			require.Equal(t, 1, e.count(`
				SELECT count(*) FROM transfer_transitions
				WHERE transfer_id = $1 AND from_status = 'pending' AND idem_merchant_id = $2 AND idem_key = $3`,
				p.TransferID, PSPMerchantID, deliveries[0].Event.ID))
			e.settle()
		})
	}
}
