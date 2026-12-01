package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/tharun-0106/LegderLine/internal/clock"
	"github.com/tharun-0106/LegderLine/internal/idempotency"
	"github.com/tharun-0106/LegderLine/internal/invariants"
	"github.com/tharun-0106/LegderLine/internal/ledger"
	"github.com/tharun-0106/LegderLine/internal/testdb"
)

// keyEffects returns how many distinct transfers the key's requests touched.
func keyEffects(t *testing.T, pool *pgxpool.Pool, key string) int {
	t.Helper()
	var n int
	require.NoError(t, pool.QueryRow(context.Background(), `
		SELECT count(DISTINCT transfer_id) FROM transfer_transitions
		WHERE idem_merchant_id = $1 AND idem_key = $2`, DefaultMerchantID, key).Scan(&n))
	return n
}

// storedResponse reports whether the key has a stored response.
func storedResponse(t *testing.T, pool *pgxpool.Pool, key string) (exists, stored bool) {
	t.Helper()
	var code *int16
	err := pool.QueryRow(context.Background(), `
		SELECT response_code FROM idempotency_keys WHERE merchant_id = $1 AND key = $2`, DefaultMerchantID, key).Scan(&code)
	if err != nil {
		return false, false
	}
	return true, code != nil
}

func TestAPIIdempotencyKeyRequired(t *testing.T) {
	t.Parallel()
	c, pool := newAPIClient(t)
	src := c.account("credit", true)
	w := c.account("credit", false)
	pendingID := uuid.NewString()
	status, body := c.do(http.MethodPost, "/v1/transfers", mustJSON(t, map[string]any{
		"id": pendingID, "debit_account": src.ID, "credit_account": w.ID, "amount": 10, "currency": "INR",
		"pending": true, "timeout_seconds": 60,
	}))
	require.Equal(t, http.StatusCreated, status, string(body))

	routes := []struct{ path, body string }{
		{"/v1/accounts", `{"currency":"INR","normal_balance":"credit"}`},
		{"/v1/transfers", mustJSON(t, map[string]any{
			"id": uuid.NewString(), "debit_account": src.ID, "credit_account": w.ID, "amount": 1, "currency": "INR"})},
		{"/v1/transfers/" + pendingID + "/post", ``},
		{"/v1/transfers/" + pendingID + "/void", ``},
	}
	keys := []struct {
		name, key, inMsg string
	}{
		{"missing", "", "Idempotency-Key header is required"},
		{"space", "a b", "visible ASCII"},
		{"non-ASCII", "clé", "visible ASCII"},
		{"too long", strings.Repeat("k", idempotency.MaxKeyLength+1), "at most 255 bytes"},
	}
	for _, r := range routes {
		for _, k := range keys {
			status, body := c.doKey(http.MethodPost, r.path, k.key, r.body)
			require.Equal(t, http.StatusBadRequest, status, "%s %s: %s", r.path, k.name, body)
			e := requireErrorBody(t, body, ledger.CodeValidationFailed, ledger.OutcomeDefinite)
			require.Contains(t, e.Message, k.inMsg)
		}
	}
	// Nothing ran, so the pending transfer can still be voided; the key
	// length limit is inclusive.
	longKey := uuid.NewString() + strings.Repeat("k", idempotency.MaxKeyLength-36)
	status, body = c.doKey(http.MethodPost, "/v1/transfers/"+pendingID+"/void", longKey, ``)
	require.Equal(t, http.StatusOK, status, string(body))
	var tr transferJSON
	require.NoError(t, json.Unmarshal(body, &tr))
	require.Equal(t, "voided", tr.Status)
	require.NoError(t, invariants.Check(context.Background(), pool))
}

// TestAPIConcurrentDuplicate is the M3 "done when" test: 50 identical
// requests with one key at once create exactly one transfer; every other
// request replays the stored 201 byte for byte or gets 409 in_progress.
func TestAPIConcurrentDuplicate(t *testing.T) {
	t.Parallel()
	c, pool := newAPIClient(t)
	src := c.account("credit", true)
	w := c.account("credit", false)

	key := uuid.NewString()
	transferID := uuid.New()
	body := mustJSON(t, map[string]any{
		"id": transferID, "debit_account": src.ID, "credit_account": w.ID, "amount": 700, "currency": "INR",
	})

	const n = 50
	type result struct {
		status int
		body   string
	}
	results := make([]result, n)
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := range n {
		wg.Go(func() {
			<-start
			rec := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodPost, "/v1/transfers", strings.NewReader(body))
			req.Header.Set(idempotency.Header, key)
			c.h.ServeHTTP(rec, req)
			results[i] = result{rec.Code, rec.Body.String()}
		})
	}
	close(start)
	wg.Wait()

	var created []string
	inProgress := 0
	for _, r := range results {
		switch r.status {
		case http.StatusCreated:
			created = append(created, r.body)
		case http.StatusConflict:
			requireErrorBody(t, []byte(r.body), ledger.CodeInProgress, ledger.OutcomeIndeterminate)
			inProgress++
		default:
			t.Fatalf("unexpected response %d: %s", r.status, r.body)
		}
	}
	require.NotEmpty(t, created)
	for _, b := range created[1:] {
		require.Equal(t, created[0], b, "replays must be byte-identical")
	}
	require.Equal(t, n, len(created)+inProgress)
	t.Logf("%d created or replayed, %d in_progress", len(created), inProgress)

	// After the dust settles, a retry replays the same bytes.
	status, again := c.doKey(http.MethodPost, "/v1/transfers", key, body)
	require.Equal(t, http.StatusCreated, status)
	require.Equal(t, created[0], string(again))

	// Exactly one transfer, one transition, and the key touched only it.
	var transfers, transitions int
	require.NoError(t, pool.QueryRow(context.Background(),
		`SELECT count(*) FROM transfers WHERE id = $1`, transferID).Scan(&transfers))
	require.NoError(t, pool.QueryRow(context.Background(),
		`SELECT count(*) FROM transfer_transitions WHERE idem_merchant_id = $1 AND idem_key = $2`,
		DefaultMerchantID, key).Scan(&transitions))
	require.Equal(t, 1, transfers)
	require.Equal(t, 1, transitions)
	require.Equal(t, 1, keyEffects(t, pool, key))

	var acct accountJSON
	require.Equal(t, http.StatusOK, c.doJSON(http.MethodGet, "/v1/accounts/"+w.ID.String(), nil, &acct))
	require.Equal(t, int64(700), acct.Balances.Posted, "charged once")
	require.NoError(t, invariants.Check(context.Background(), pool))
}

func TestAPIKeyReuseAndReplay(t *testing.T) {
	t.Parallel()
	c, pool := newAPIClient(t)
	src := c.account("credit", true)
	w := c.account("credit", false)
	transferReq := func(amount int64, pending bool) string {
		m := map[string]any{"id": uuid.New(), "debit_account": src.ID, "credit_account": w.ID, "amount": amount, "currency": "INR"}
		if pending {
			m["pending"], m["timeout_seconds"] = true, 60
		}
		return mustJSON(t, m)
	}

	// A created transfer is replayed with its 201 and exact bytes, even when
	// the retry spaces the body differently.
	key := uuid.NewString()
	body := transferReq(500, false)
	status, first := c.doKey(http.MethodPost, "/v1/transfers", key, body)
	require.Equal(t, http.StatusCreated, status, string(first))
	reordered := " " + strings.Replace(body, "{", "{ ", 1) + "\n"
	for _, b := range []string{body, reordered} {
		status, replay := c.doKey(http.MethodPost, "/v1/transfers", key, b)
		require.Equal(t, http.StatusCreated, status)
		require.Equal(t, first, replay)
	}

	// Same key, different body or route: 422 key_reused, definite.
	for _, r := range []struct{ path, body string }{
		{"/v1/transfers", transferReq(500, false)}, // different transfer id
		{"/v1/accounts", `{"currency":"INR","normal_balance":"credit"}`},
	} {
		status, resp := c.doKey(http.MethodPost, r.path, key, r.body)
		require.Equal(t, http.StatusUnprocessableEntity, status, string(resp))
		requireErrorBody(t, resp, ledger.CodeKeyReused, ledger.OutcomeDefinite)
	}

	// A definite error is stored too, and replayed instead of re-run, even
	// after the account could pay.
	failKey := uuid.NewString()
	overdraft := mustJSON(t, map[string]any{
		"id": uuid.New(), "debit_account": w.ID, "credit_account": src.ID, "amount": 501, "currency": "INR"})
	status, failed := c.doKey(http.MethodPost, "/v1/transfers", failKey, overdraft)
	require.Equal(t, http.StatusUnprocessableEntity, status)
	requireErrorBody(t, failed, ledger.CodeInsufficientFunds, ledger.OutcomeDefinite)
	status, _ = c.do(http.MethodPost, "/v1/transfers", transferReq(1, false)) // now 501 is available
	require.Equal(t, http.StatusCreated, status)
	status, replay := c.doKey(http.MethodPost, "/v1/transfers", failKey, overdraft)
	require.Equal(t, http.StatusUnprocessableEntity, status)
	require.Equal(t, failed, replay)
	require.Equal(t, 0, keyEffects(t, pool, failKey))

	// Post and void retried with their key replay the 200 instead of
	// returning invalid_transition; a new key gets invalid_transition.
	for _, action := range []string{"post", "void"} {
		status, created := c.do(http.MethodPost, "/v1/transfers", transferReq(100, true))
		require.Equal(t, http.StatusCreated, status, string(created))
		var p transferJSON
		require.NoError(t, json.Unmarshal(created, &p))
		path := "/v1/transfers/" + p.ID.String() + "/" + action
		k := uuid.NewString()
		status, done := c.doKey(http.MethodPost, path, k, ``)
		require.Equal(t, http.StatusOK, status, string(done))
		for _, b := range []string{``, `{}`} { // empty body and {} are the same request
			status, replay := c.doKey(http.MethodPost, path, k, b)
			require.Equal(t, http.StatusOK, status)
			require.Equal(t, done, replay)
		}
		status, resp := c.do(http.MethodPost, path, ``)
		require.Equal(t, http.StatusConflict, status)
		requireErrorBody(t, resp, ledger.CodeInvalidTransition, ledger.OutcomeDefinite)
		require.Equal(t, 1, keyEffects(t, pool, k))
	}
	require.NoError(t, invariants.Check(context.Background(), pool))
}

// flakyLedger fails CreateAccount with an indeterminate error the first
// time and succeeds after that.
type flakyLedger struct {
	failingLedger
	calls atomic.Int32
}

func (f *flakyLedger) CreateAccount(_ context.Context, n ledger.NewAccount) (ledger.Account, error) {
	if f.calls.Add(1) == 1 {
		return ledger.Account{}, errors.New("connection reset")
	}
	return ledger.Account{ID: uuid.MustParse("00000000-0000-4000-8000-000000000001"), Currency: n.Currency,
		NormalBalance: n.NormalBalance, CreatedAt: apiEpoch}, nil
}

// TestAPIIndeterminateNotStored: a 500 is not stored, so a retry with the
// same key runs the request again, and its result is what gets stored.
func TestAPIIndeterminateNotStored(t *testing.T) {
	t.Parallel()
	pool := testdb.Pool(t)
	clk := clock.NewFake(apiEpoch)
	f := &flakyLedger{failingLedger: failingLedger{err: errors.New("unused")}}
	c := newAPIClientFor(t, f, idempotency.NewStore(pool, clk, discardLogger()))

	key := uuid.NewString()
	body := `{"currency":"INR","normal_balance":"credit"}`
	status, resp := c.doKey(http.MethodPost, "/v1/accounts", key, body)
	require.Equal(t, http.StatusInternalServerError, status)
	requireErrorBody(t, resp, ledger.CodeInternal, ledger.OutcomeIndeterminate)
	exists, stored := storedResponse(t, pool, key)
	require.True(t, exists)
	require.False(t, stored, "an indeterminate response must not be stored")

	status, created := c.doKey(http.MethodPost, "/v1/accounts", key, body)
	require.Equal(t, http.StatusCreated, status, string(created))
	status, replay := c.doKey(http.MethodPost, "/v1/accounts", key, body)
	require.Equal(t, http.StatusCreated, status)
	require.Equal(t, created, replay)
	require.Equal(t, int32(2), f.calls.Load(), "ran twice, then replayed")
	require.NoError(t, invariants.Check(context.Background(), pool))
}

// blockingLedger blocks the first CreateAccount until release is closed;
// later calls return at once.
type blockingLedger struct {
	failingLedger
	calls   atomic.Int32
	entered chan struct{}
	release chan struct{}
}

func (b *blockingLedger) CreateAccount(_ context.Context, n ledger.NewAccount) (ledger.Account, error) {
	if b.calls.Add(1) == 1 {
		close(b.entered)
		<-b.release
	}
	return ledger.Account{ID: uuid.New(), Currency: n.Currency, NormalBalance: n.NormalBalance, CreatedAt: apiEpoch}, nil
}

// TestAPIInProgressUntilLeaseExpires: while a request holds the key, a
// duplicate gets 409; once the lease has expired, the duplicate takes over
// and the stalled holder can no longer store its response.
func TestAPIInProgressUntilLeaseExpires(t *testing.T) {
	t.Parallel()
	pool := testdb.Pool(t)
	clk := clock.NewFake(apiEpoch)
	b := &blockingLedger{entered: make(chan struct{}), release: make(chan struct{})}
	c := newAPIClientFor(t, b, idempotency.NewStore(pool, clk, discardLogger()))
	key, body := uuid.NewString(), `{"currency":"INR","normal_balance":"credit"}`

	done := make(chan int, 1)
	go func() {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "/v1/accounts", strings.NewReader(body))
		req.Header.Set(idempotency.Header, key)
		c.h.ServeHTTP(rec, req)
		done <- rec.Code
	}()
	<-b.entered

	status, resp := c.doKey(http.MethodPost, "/v1/accounts", key, body)
	require.Equal(t, http.StatusConflict, status)
	requireErrorBody(t, resp, ledger.CodeInProgress, ledger.OutcomeIndeterminate)

	// The holder stalls past its lease; a retry takes over and finishes.
	clk.Advance(idempotency.LeaseDuration)
	status, second := c.doKey(http.MethodPost, "/v1/accounts", key, body)
	require.Equal(t, http.StatusCreated, status, string(second))

	close(b.release)
	require.Equal(t, http.StatusCreated, <-done, "the stalled holder still answers its client")
	// The stalled holder could not overwrite the stored response.
	status, replay := c.doKey(http.MethodPost, "/v1/accounts", key, body)
	require.Equal(t, http.StatusCreated, status)
	require.Equal(t, second, replay)
	require.Equal(t, int32(2), b.calls.Load())
	require.NoError(t, invariants.Check(context.Background(), pool))
}
