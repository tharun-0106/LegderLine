package main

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
	"github.com/tharun-0106/LegderLine/internal/invariants"
	"github.com/tharun-0106/LegderLine/internal/ledger"
	"github.com/tharun-0106/LegderLine/internal/testdb"
)

type apiClient struct {
	t *testing.T
	h http.Handler
}

func newAPIClient(t *testing.T) (*apiClient, *pgxpool.Pool) {
	t.Helper()
	pool := testdb.Pool(t)
	l := ledger.New(pool, clock.NewFake(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)), discardLogger())
	return &apiClient{t: t, h: newRouter(l, discardLogger())}, pool
}

// do sends a request with a raw body and returns status and body.
func (c *apiClient) do(method, path, body string) (int, []byte) {
	c.t.Helper()
	rec := httptest.NewRecorder()
	c.h.ServeHTTP(rec, httptest.NewRequest(method, path, strings.NewReader(body)))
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
		h := newRouter(failingLedger{err: tc.err}, discardLogger())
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
	h := newRouter(failingLedger{err: errors.New("must not be called")}, discardLogger())
	body := bytes.Repeat([]byte(" "), maxBodyBytes+1)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/accounts", bytes.NewReader(body)))
	require.Equal(t, http.StatusBadRequest, rec.Code)
	requireErrorBody(t, rec.Body.Bytes(), ledger.CodeValidationFailed, ledger.OutcomeDefinite)
}

func mustJSON(t *testing.T, v any) string {
	t.Helper()
	b, err := json.Marshal(v)
	require.NoError(t, err)
	return string(b)
}
