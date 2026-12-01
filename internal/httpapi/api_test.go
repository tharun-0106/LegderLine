package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/tharun-0106/LegderLine/internal/clock"
	"github.com/tharun-0106/LegderLine/internal/idempotency"
	"github.com/tharun-0106/LegderLine/internal/invariants"
	"github.com/tharun-0106/LegderLine/internal/ledger"
	"github.com/tharun-0106/LegderLine/internal/testdb"
)

type apiClient struct {
	t *testing.T
	h http.Handler
}

var apiEpoch = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

func newAPIClient(t *testing.T) (*apiClient, *pgxpool.Pool) {
	t.Helper()
	pool := testdb.Pool(t)
	clk := clock.NewFake(apiEpoch)
	l := testdb.Ledger(t, pool, clk, discardLogger())
	return newAPIClientFor(t, l, idempotency.NewStore(pool, clk, discardLogger())), pool
}

func newAPIClientFor(t *testing.T, l LedgerService, keys *idempotency.Store) *apiClient {
	return &apiClient{t: t, h: newRouter(l, keys, discardLogger())}
}

// do sends a request with a raw body and returns status and body. A POST
// gets a fresh Idempotency-Key.
func (c *apiClient) do(method, path, body string) (int, []byte) {
	c.t.Helper()
	key := ""
	if method == http.MethodPost {
		key = uuid.NewString()
	}
	return c.doKey(method, path, key, body)
}

// doKey is do with the given Idempotency-Key ("" sends none).
func (c *apiClient) doKey(method, path, key, body string) (int, []byte) {
	c.t.Helper()
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	if key != "" {
		req.Header.Set(idempotency.Header, key)
	}
	c.h.ServeHTTP(rec, req)
	require.Equal(c.t, "application/json", rec.Header().Get("Content-Type"))
	return rec.Code, rec.Body.Bytes()
}

func (c *apiClient) doJSON(method, path string, body any, out any) int {
	c.t.Helper()
	var raw string
	if body != nil {
		b, err := json.Marshal(body)
		require.NoError(c.t, err)
		raw = string(b)
	}
	status, resp := c.do(method, path, raw)
	if out != nil {
		require.NoError(c.t, json.Unmarshal(resp, out), string(resp))
	}
	return status
}

func (c *apiClient) account(normal string, allowNegative bool) accountJSON {
	c.t.Helper()
	var a accountJSON
	status := c.doJSON(http.MethodPost, "/v1/accounts",
		map[string]any{"currency": "INR", "normal_balance": normal, "allow_negative": allowNegative}, &a)
	require.Equal(c.t, http.StatusCreated, status)
	return a
}

func requireErrorBody(t *testing.T, body []byte, code ledger.Code, outcome ledger.Outcome) errorBody {
	t.Helper()
	var e errorBody
	require.NoError(t, json.Unmarshal(body, &e), string(body))
	require.Equal(t, code, e.Error, string(body))
	require.Equal(t, outcome, e.Outcome)
	require.NotEmpty(t, e.Message)
	return e
}

func TestAPIAccounts(t *testing.T) {
	t.Parallel()
	c, pool := newAPIClient(t)

	created := c.account("credit", false)
	require.NotEqual(t, uuid.Nil, created.ID)
	require.Equal(t, "INR", created.Currency)
	require.Equal(t, "credit", created.NormalBalance)

	var got accountJSON
	require.Equal(t, http.StatusOK, c.doJSON(http.MethodGet, "/v1/accounts/"+created.ID.String(), nil, &got))
	require.Equal(t, created, got)

	// Field names are part of the API.
	_, raw := c.do(http.MethodGet, "/v1/accounts/"+created.ID.String(), "")
	var fields map[string]any
	require.NoError(t, json.Unmarshal(raw, &fields))
	for _, k := range []string{"id", "currency", "normal_balance", "allow_negative", "balances",
		"debits_pending", "debits_posted", "credits_pending", "credits_posted", "version", "created_at"} {
		require.Contains(t, fields, k)
	}
	require.Equal(t, map[string]any{"posted": 0.0, "pending": 0.0, "available": 0.0}, fields["balances"])

	tests := []struct {
		name   string
		method string
		path   string
		body   string
		status int
		code   ledger.Code
	}{
		{"unknown account", "GET", "/v1/accounts/" + uuid.NewString(), "", 404, ledger.CodeNotFound},
		{"malformed id", "GET", "/v1/accounts/not-a-uuid", "", 400, ledger.CodeValidationFailed},
		{"bad currency", "POST", "/v1/accounts", `{"currency":"inr","normal_balance":"credit"}`, 400, ledger.CodeValidationFailed},
		{"missing normal_balance", "POST", "/v1/accounts", `{"currency":"INR"}`, 400, ledger.CodeValidationFailed},
		{"unknown field", "POST", "/v1/accounts", `{"currency":"INR","normal_balance":"credit","colour":"red"}`, 400, ledger.CodeValidationFailed},
		{"empty body", "POST", "/v1/accounts", ``, 400, ledger.CodeValidationFailed},
		{"two objects", "POST", "/v1/accounts", `{"currency":"INR","normal_balance":"credit"}{}`, 400, ledger.CodeValidationFailed},
		{"unknown route", "GET", "/v1/nope", "", 404, ledger.CodeNotFound},
		{"wrong method", "DELETE", "/v1/accounts", "", 405, ledger.CodeValidationFailed},
	}
	for _, tc := range tests {
		status, body := c.do(tc.method, tc.path, tc.body)
		require.Equal(t, tc.status, status, "%s: %s", tc.name, body)
		requireErrorBody(t, body, tc.code, ledger.OutcomeDefinite)
	}
	require.NoError(t, invariants.Check(context.Background(), pool))
}

func TestAPITransfers(t *testing.T) {
	t.Parallel()
	c, pool := newAPIClient(t)
	src := c.account("credit", true)
	w := c.account("credit", false)

	req := map[string]any{
		"id": uuid.NewString(), "debit_account": src.ID, "credit_account": w.ID, "amount": 2500, "currency": "INR",
	}
	status, first := c.do(http.MethodPost, "/v1/transfers", mustJSON(t, req))
	require.Equal(t, http.StatusCreated, status, string(first))
	var tr transferJSON
	require.NoError(t, json.Unmarshal(first, &tr))
	require.Equal(t, int64(2500), tr.Amount)
	require.Equal(t, "posted", tr.Status)

	// Same ID, same fields: 200 with the same transfer.
	status, again := c.do(http.MethodPost, "/v1/transfers", mustJSON(t, req))
	require.Equal(t, http.StatusOK, status)
	require.JSONEq(t, string(first), string(again))

	var acct accountJSON
	require.Equal(t, http.StatusOK, c.doJSON(http.MethodGet, "/v1/accounts/"+w.ID.String(), nil, &acct))
	require.Equal(t, balancesJSON{Posted: 2500, Available: 2500}, acct.Balances)

	with := func(k string, v any) string {
		m := map[string]any{}
		for kk, vv := range req {
			m[kk] = vv
		}
		m["id"] = uuid.NewString()
		m[k] = v
		return mustJSON(t, m)
	}
	rawAmount := func(amount string) string {
		return fmt.Sprintf(`{"id":%q,"debit_account":%q,"credit_account":%q,"amount":%s,"currency":"INR"}`,
			uuid.NewString(), src.ID, w.ID, amount)
	}
	reused := map[string]any{}
	for k, v := range req {
		reused[k] = v
	}
	reused["amount"] = 2501

	tests := []struct {
		name   string
		body   string
		status int
		code   ledger.Code
	}{
		{"same id different fields", mustJSON(t, reused), 409, ledger.CodeExistsWithDifferentFields},
		{"insufficient funds", mustJSON(t, map[string]any{
			"id": uuid.NewString(), "debit_account": w.ID, "credit_account": src.ID, "amount": 2501, "currency": "INR",
		}), 422, ledger.CodeInsufficientFunds},
		{"unknown account", with("credit_account", uuid.NewString()), 404, ledger.CodeNotFound},
		{"zero amount", rawAmount("0"), 400, ledger.CodeValidationFailed},
		{"negative amount", rawAmount("-1"), 400, ledger.CodeValidationFailed},
		{"fractional amount", rawAmount("12.5"), 400, ledger.CodeValidationFailed},
		{"exponent amount", rawAmount("1e3"), 400, ledger.CodeValidationFailed},
		{"string amount", rawAmount(`"100"`), 400, ledger.CodeValidationFailed},
		{"amount beyond int64", rawAmount("9223372036854775808"), 400, ledger.CodeValidationFailed},
		{"same account", with("credit_account", src.ID), 400, ledger.CodeValidationFailed},
		{"missing id", with("id", nil), 400, ledger.CodeValidationFailed},
		{"malformed id", with("id", "123"), 400, ledger.CodeValidationFailed},
	}
	for _, tc := range tests {
		status, body := c.do(http.MethodPost, "/v1/transfers", tc.body)
		require.Equal(t, tc.status, status, "%s: %s", tc.name, body)
		requireErrorBody(t, body, tc.code, ledger.OutcomeDefinite)
	}

	// Nothing above moved money.
	require.Equal(t, http.StatusOK, c.doJSON(http.MethodGet, "/v1/accounts/"+w.ID.String(), nil, &acct))
	require.Equal(t, int64(2500), acct.Balances.Available)
	require.NoError(t, invariants.Check(context.Background(), pool))
}

func TestAPIEntries(t *testing.T) {
	t.Parallel()
	c, pool := newAPIClient(t)
	src := c.account("credit", true)
	w := c.account("debit", true)
	for i := range 3 {
		status := c.doJSON(http.MethodPost, "/v1/transfers", map[string]any{
			"id": uuid.NewString(), "debit_account": w.ID, "credit_account": src.ID, "amount": i + 1, "currency": "INR",
		}, nil)
		require.Equal(t, http.StatusCreated, status)
	}

	base := "/v1/accounts/" + w.ID.String() + "/entries"
	var seen []entryJSON
	path := base + "?limit=2"
	for {
		var page entriesPageJSON
		require.Equal(t, http.StatusOK, c.doJSON(http.MethodGet, path, nil, &page))
		seen = append(seen, page.Entries...)
		if page.NextCursor == nil {
			break
		}
		path = base + "?limit=2&after=" + *page.NextCursor
	}
	require.Len(t, seen, 3)
	for i, e := range seen {
		require.Equal(t, "post_debit", e.Kind)
		require.Equal(t, int64(i+1), e.Amount)
		require.Equal(t, w.ID, e.AccountID)
	}

	// An account with no entries returns an empty list, not null.
	_, raw := c.do(http.MethodGet, "/v1/accounts/"+c.account("credit", false).ID.String()+"/entries", "")
	require.JSONEq(t, `{"entries":[],"next_cursor":null}`, string(raw))

	for _, q := range []string{"?limit=0", "?limit=1001", "?limit=x", "?after=x", "?after=-1"} {
		status, body := c.do(http.MethodGet, base+q, "")
		require.Equal(t, http.StatusBadRequest, status, q)
		requireErrorBody(t, body, ledger.CodeValidationFailed, ledger.OutcomeDefinite)
	}
	status, body := c.do(http.MethodGet, "/v1/accounts/"+uuid.NewString()+"/entries", "")
	require.Equal(t, http.StatusNotFound, status)
	requireErrorBody(t, body, ledger.CodeNotFound, ledger.OutcomeDefinite)
	require.NoError(t, invariants.Check(context.Background(), pool))
}

// failingLedger returns err from every call.
type failingLedger struct{ err error }

func (f failingLedger) CreateAccount(context.Context, ledger.NewAccount) (ledger.Account, error) {
	return ledger.Account{}, f.err
}

func (f failingLedger) GetAccount(context.Context, uuid.UUID) (ledger.Account, error) {
	return ledger.Account{}, f.err
}

func (f failingLedger) CreateTransfer(context.Context, ledger.NewTransfer) (ledger.Transfer, bool, error) {
	return ledger.Transfer{}, false, f.err
}

func (f failingLedger) PostPending(context.Context, uuid.UUID, int64) (ledger.Transfer, error) {
	return ledger.Transfer{}, f.err
}

func (f failingLedger) VoidPending(context.Context, uuid.UUID) (ledger.Transfer, error) {
	return ledger.Transfer{}, f.err
}

func (f failingLedger) ListEntries(context.Context, uuid.UUID, int64, int) ([]ledger.Entry, bool, error) {
	return nil, false, f.err
}

// TestErrorMapping checks every DESIGN §10 code end to end through a
// handler, and that unknown failures never leak details or claim to be
// definite.
func TestErrorMapping(t *testing.T) {
	t.Parallel()
	tests := []struct {
		err     error
		status  int
		code    ledger.Code
		outcome ledger.Outcome
	}{
		{ledger.NewError(ledger.CodeValidationFailed, "x"), 400, ledger.CodeValidationFailed, ledger.OutcomeDefinite},
		{ledger.NewError(ledger.CodeNotFound, "x"), 404, ledger.CodeNotFound, ledger.OutcomeDefinite},
		{ledger.NewError(ledger.CodeInsufficientFunds, "x"), 422, ledger.CodeInsufficientFunds, ledger.OutcomeDefinite},
		{ledger.NewError(ledger.CodeKeyReused, "x"), 422, ledger.CodeKeyReused, ledger.OutcomeDefinite},
		{ledger.NewError(ledger.CodeInvalidTransition, "x"), 409, ledger.CodeInvalidTransition, ledger.OutcomeDefinite},
		{ledger.NewError(ledger.CodeInProgress, "x"), 409, ledger.CodeInProgress, ledger.OutcomeIndeterminate},
		{ledger.NewError(ledger.CodePSPDeclined, "x"), 402, ledger.CodePSPDeclined, ledger.OutcomeDefinite},
		{ledger.NewError(ledger.CodePSPTimeout, "x"), 504, ledger.CodePSPTimeout, ledger.OutcomeIndeterminate},
		{ledger.NewError(ledger.CodeInternal, "x"), 500, ledger.CodeInternal, ledger.OutcomeIndeterminate},
		{ledger.NewError(ledger.CodeExistsWithDifferentFields, "x"), 409, ledger.CodeExistsWithDifferentFields, ledger.OutcomeDefinite},
		{errors.New("pq: connection reset by peer"), 500, ledger.CodeInternal, ledger.OutcomeIndeterminate},
		{context.DeadlineExceeded, 500, ledger.CodeInternal, ledger.OutcomeIndeterminate},
		{ledger.NewError("not_in_table", "x"), 500, ledger.CodeInternal, ledger.OutcomeIndeterminate},
	}
	require.Len(t, httpStatus, 10, "add a row above for every mapped code")
	for _, tc := range tests {
		h := newRouter(failingLedger{err: tc.err}, nil, discardLogger())
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/accounts/"+uuid.NewString(), nil))
		require.Equal(t, tc.status, rec.Code, tc.err.Error())
		e := requireErrorBody(t, rec.Body.Bytes(), tc.code, tc.outcome)
		if tc.code == ledger.CodeInternal {
			require.Equal(t, "internal error", e.Message, "internal causes must not leak")
		}
	}
}

func TestDecodeRejectsOversizedBody(t *testing.T) {
	t.Parallel()
	// Rejected by the idempotency middleware before any key is stored, so
	// no store is needed.
	h := newRouter(failingLedger{err: errors.New("must not be called")}, nil, discardLogger())
	body := bytes.Repeat([]byte(" "), maxBodyBytes+1)
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/accounts", bytes.NewReader(body))
	req.Header.Set(idempotency.Header, uuid.NewString())
	h.ServeHTTP(rec, req)
	require.Equal(t, http.StatusBadRequest, rec.Code)
	e := requireErrorBody(t, rec.Body.Bytes(), ledger.CodeValidationFailed, ledger.OutcomeDefinite)
	require.Contains(t, e.Message, "exceeds")
}

func mustJSON(t *testing.T, v any) string {
	t.Helper()
	b, err := json.Marshal(v)
	require.NoError(t, err)
	return string(b)
}

func TestAPITwoPhase(t *testing.T) {
	t.Parallel()
	c, pool := newAPIClient(t)
	src := c.account("credit", true)
	w := c.account("credit", false)
	dst := c.account("credit", false)
	fund := map[string]any{"id": uuid.NewString(), "debit_account": src.ID, "credit_account": w.ID, "amount": 1000, "currency": "INR"}
	require.Equal(t, http.StatusCreated, c.doJSON(http.MethodPost, "/v1/transfers", fund, nil))

	reserve := func(amount int64) transferJSON {
		t.Helper()
		var tr transferJSON
		status := c.doJSON(http.MethodPost, "/v1/transfers", map[string]any{
			"id": uuid.NewString(), "debit_account": w.ID, "credit_account": dst.ID, "amount": amount,
			"currency": "INR", "pending": true, "timeout_seconds": 60,
		}, &tr)
		require.Equal(t, http.StatusCreated, status)
		return tr
	}
	balances := func(id uuid.UUID) balancesJSON {
		t.Helper()
		var a accountJSON
		require.Equal(t, http.StatusOK, c.doJSON(http.MethodGet, "/v1/accounts/"+id.String(), nil, &a))
		return a.Balances
	}

	// Create: pending, with a deadline and no posted amount.
	p := reserve(600)
	require.Equal(t, "pending", p.Status)
	require.NotNil(t, p.TimeoutSeconds)
	require.Equal(t, int32(60), *p.TimeoutSeconds)
	require.NotNil(t, p.ExpiresAt)
	require.Equal(t, time.Date(2026, 1, 1, 0, 1, 0, 0, time.UTC), *p.ExpiresAt)
	require.Nil(t, p.PostedAmount)
	require.Equal(t, balancesJSON{Posted: 1000, Pending: -600, Available: 400}, balances(w.ID))

	// Partial post.
	var posted transferJSON
	require.Equal(t, http.StatusOK, c.doJSON(http.MethodPost, "/v1/transfers/"+p.ID.String()+"/post", map[string]any{"amount": 250}, &posted))
	require.Equal(t, "posted", posted.Status)
	require.Equal(t, int64(600), posted.Amount)
	require.NotNil(t, posted.PostedAmount)
	require.Equal(t, int64(250), *posted.PostedAmount)
	require.Equal(t, balancesJSON{Posted: 750, Available: 750}, balances(w.ID))
	require.Equal(t, balancesJSON{Posted: 250, Available: 250}, balances(dst.ID))

	// Full post with an empty body, and with {}.
	for _, body := range []string{"", "{}"} {
		q := reserve(10)
		status, raw := c.do(http.MethodPost, "/v1/transfers/"+q.ID.String()+"/post", body)
		require.Equal(t, http.StatusOK, status, string(raw))
		var got transferJSON
		require.NoError(t, json.Unmarshal(raw, &got))
		require.Equal(t, int64(10), *got.PostedAmount)
	}

	// Void, with an empty body and with {}.
	for _, body := range []string{"", "{}"} {
		v := reserve(100)
		status, raw := c.do(http.MethodPost, "/v1/transfers/"+v.ID.String()+"/void", body)
		require.Equal(t, http.StatusOK, status, string(raw))
		var got transferJSON
		require.NoError(t, json.Unmarshal(raw, &got))
		require.Equal(t, "voided", got.Status)
		require.Nil(t, got.PostedAmount)
	}
	require.Equal(t, balancesJSON{Posted: 730, Available: 730}, balances(w.ID))

	open := reserve(50)
	newPending := func(amount int64, pending bool, timeout any) string {
		m := map[string]any{"id": uuid.NewString(), "debit_account": w.ID, "credit_account": dst.ID, "amount": amount, "currency": "INR"}
		if pending {
			m["pending"] = true
		}
		if timeout != nil {
			m["timeout_seconds"] = timeout
		}
		return mustJSON(t, m)
	}
	postPath := "/v1/transfers/" + open.ID.String() + "/post"
	tests := []struct {
		name   string
		path   string
		body   string
		status int
		code   ledger.Code
	}{
		{"post a posted transfer", "/v1/transfers/" + p.ID.String() + "/post", "", 409, ledger.CodeInvalidTransition},
		{"void a posted transfer", "/v1/transfers/" + p.ID.String() + "/void", "", 409, ledger.CodeInvalidTransition},
		{"post unknown", "/v1/transfers/" + uuid.NewString() + "/post", "", 404, ledger.CodeNotFound},
		{"void unknown", "/v1/transfers/" + uuid.NewString() + "/void", "", 404, ledger.CodeNotFound},
		{"malformed id", "/v1/transfers/123/post", "", 400, ledger.CodeValidationFailed},
		{"explicit zero amount", postPath, `{"amount":0}`, 400, ledger.CodeValidationFailed},
		{"negative amount", postPath, `{"amount":-5}`, 400, ledger.CodeValidationFailed},
		{"amount above reserved", postPath, `{"amount":51}`, 400, ledger.CodeValidationFailed},
		{"fractional amount", postPath, `{"amount":1.5}`, 400, ledger.CodeValidationFailed},
		{"string amount", postPath, `{"amount":"10"}`, 400, ledger.CodeValidationFailed},
		{"unknown field on void", "/v1/transfers/" + open.ID.String() + "/void", `{"amount":5}`, 400, ledger.CodeValidationFailed},
		{"pending without timeout", "/v1/transfers", newPending(1, true, nil), 400, ledger.CodeValidationFailed},
		{"timeout without pending", "/v1/transfers", newPending(1, false, 60), 400, ledger.CodeValidationFailed},
		{"timeout over 30 days", "/v1/transfers", newPending(1, true, 2592001), 400, ledger.CodeValidationFailed},
		{"fractional timeout", "/v1/transfers", newPending(1, true, 1.5), 400, ledger.CodeValidationFailed},
		{"reservation over available", "/v1/transfers", newPending(681, true, 60), 422, ledger.CodeInsufficientFunds},
	}
	for _, tc := range tests {
		status, body := c.do(http.MethodPost, tc.path, tc.body)
		require.Equal(t, tc.status, status, "%s: %s", tc.name, body)
		requireErrorBody(t, body, tc.code, ledger.OutcomeDefinite)
	}
	// None of the rejected calls touched the open reservation.
	require.Equal(t, balancesJSON{Posted: 730, Pending: -50, Available: 680}, balances(w.ID))
	require.NoError(t, invariants.Check(context.Background(), pool))
}
