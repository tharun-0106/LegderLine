package chaos

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"

	"github.com/tharun-0106/LegderLine/internal/faults"
	"github.com/tharun-0106/LegderLine/internal/idempotency"
)

const (
	currency       = "INR"
	customerCount  = 6
	merchantCount  = 2
	customerFunds  = 100_000
	maxAmount      = 5_000
	maxHoldSeconds = 120
	dupCopies      = 3
)

// workload is the seed's merchant clients. Every random choice comes from
// a per-client rng seeded with (seed, client), drawn before the requests
// it shapes, so a seed fixes each client's plan; backoff jitter has its
// own rng, since how often a request is retried depends on timing.
type workload struct {
	e    *env
	http *http.Client

	customers, merchants []uuid.UUID

	// The linearizability accounts and their allow_negative counterpart;
	// only the linearizability clients touch them (ROADMAP M7).
	linSource   uuid.UUID
	linAccounts []uuid.UUID
	lin         *linHistory

	mu         sync.Mutex
	violations []string
	outcomes   map[string]int
	ops        atomic.Int64
	requests   atomic.Int64
	unresolved atomic.Int64
}

func newWorkload(e *env) *workload {
	tr := &http.Transport{MaxIdleConnsPerHost: e.cfg.Clients * dupCopies}
	return &workload{
		e: e, outcomes: map[string]int{}, lin: newLinHistory(),
		// Above the PSP timeout plus a webhook delivered before the
		// response, so the client never gives up on a live request.
		http: &http.Client{Transport: tr, Timeout: 30 * time.Second},
	}
}

func (w *workload) violate(format string, args ...any) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.violations = append(w.violations, fmt.Sprintf(format, args...))
}

// response is one HTTP exchange; err is a transport error (no answer).
type response struct {
	status int
	body   []byte
	err    error
}

type errorBody struct {
	Error   string `json:"error"`
	Message string `json:"message"`
	Outcome string `json:"outcome"`
}

func (r response) errBody() errorBody {
	var b errorBody
	_ = json.Unmarshal(r.body, &b)
	return b
}

// indeterminate reports whether the outcome is unknown, so the client must
// retry with the same key (DESIGN §10 client rule).
func (r response) indeterminate() bool {
	return r.err != nil || r.status >= 500 || (r.status >= 400 && r.errBody().Outcome == "indeterminate")
}

func (r response) String() string {
	if r.err != nil {
		return "transport error: " + r.err.Error()
	}
	return fmt.Sprintf("%d %s", r.status, strings.TrimSpace(string(r.body)))
}

// label names a definite outcome for the report.
func (r response) label() string {
	if r.status < 300 {
		return fmt.Sprint(r.status)
	}
	return fmt.Sprintf("%d %s", r.status, r.errBody().Error)
}

func (w *workload) send(ctx context.Context, method, path, key, body string) response {
	w.requests.Add(1)
	req, err := http.NewRequestWithContext(ctx, method, w.e.url+path, strings.NewReader(body))
	if err != nil {
		return response{err: err}
	}
	if key != "" {
		req.Header.Set(idempotency.Header, key)
	}
	resp, err := w.http.Do(req)
	if err != nil {
		return response{err: err}
	}
	defer func() { _ = resp.Body.Close() }()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		return response{err: err}
	}
	r := response{status: resp.StatusCode, body: b}
	w.checkContract(method, path, key, r)
	return r
}

// checkContract checks DESIGN §10: every error body carries a code and an
// outcome, and a 5xx is never definite (CLAUDE.md rule 5).
func (w *workload) checkContract(method, path, key string, r response) {
	if r.status < 400 {
		return
	}
	b := r.errBody()
	switch {
	case b.Error == "" || (b.Outcome != "definite" && b.Outcome != "indeterminate"):
		w.violate("contract: %s %s (key %s) answered %s without an error code and outcome", method, path, key, r)
	case r.status >= 500 && b.Outcome != "indeterminate":
		w.violate("contract: %s %s (key %s) answered %s: a 5xx must be indeterminate", method, path, key, r)
	}
}

// call sends a mutating request the way a careful client does: retry an
// indeterminate answer with the same key and backoff. The client faults
// decide, per key, whether it also double-sends, re-sends a finished
// request, or reuses the key with another body; each checks the answer
// the protocol promises (DESIGN §8).
func (w *workload) call(ctx context.Context, jitter *rand.Rand, method, path, key, body string) response {
	r, _ := w.callAt(ctx, jitter, method, path, key, body)
	return r
}

// callAt is call that also returns when the definite answer arrived,
// before the client faults' re-sends (for the linearizability history).
func (w *workload) callAt(ctx context.Context, jitter *rand.Rand, method, path, key, body string) (response, time.Time) {
	in := w.e.inj
	var r response
	if in.Fire(faults.ClientConcurrentDup, key) {
		r = w.concurrent(ctx, method, path, key, body)
	} else {
		r = w.send(ctx, method, path, key, body)
	}
	for attempt := 1; r.indeterminate() && attempt < w.e.cfg.MaxAttempts && ctx.Err() == nil; attempt++ {
		sleep(ctx, backoff(attempt, jitter))
		r = w.send(ctx, method, path, key, body)
	}
	answered := time.Now()
	if r.indeterminate() {
		w.unresolved.Add(1) // the settle phase resolves it
		return r, answered
	}
	w.mu.Lock()
	w.outcomes[r.label()]++
	w.mu.Unlock()

	if in.Fire(faults.ClientRetry, key) {
		again := w.send(ctx, method, path, key, body)
		if !again.indeterminate() && (again.status != r.status || !bytes.Equal(again.body, r.body)) {
			w.violate("client.retry: key %s replayed %s, first answer was %s", key, again, r)
		}
	}
	if in.Fire(faults.ClientKeyMismatch, key) {
		other := w.send(ctx, method, path, key, mismatch(body))
		reused := other.status == http.StatusUnprocessableEntity && other.errBody().Error == "key_reused"
		if !other.indeterminate() && !reused {
			w.violate("client.key_mismatch: key %s reused with another body got %s, want 422 key_reused", key, other)
		}
	}
	return r, answered
}

// concurrent sends dupCopies identical requests at once. One runs; the
// others must get in_progress or a byte-identical replay.
func (w *workload) concurrent(ctx context.Context, method, path, key, body string) response {
	rs := make([]response, dupCopies)
	var wg sync.WaitGroup
	for i := range rs {
		wg.Go(func() { rs[i] = w.send(ctx, method, path, key, body) })
	}
	wg.Wait()
	var first *response
	for i := range rs {
		if rs[i].indeterminate() {
			continue
		}
		if first == nil {
			first = &rs[i]
		} else if rs[i].status != first.status || !bytes.Equal(rs[i].body, first.body) {
			w.violate("client.concurrent_dup: key %s got two different definite answers: %s and %s", key, *first, rs[i])
		}
	}
	if first != nil {
		return *first
	}
	return rs[0]
}

// mismatch returns body with an extra field, so its fingerprint differs.
func mismatch(body string) string {
	var m map[string]any
	if json.Unmarshal([]byte(body), &m) != nil || m == nil {
		m = map[string]any{}
	}
	m["chaos_mismatch"] = true
	b, _ := json.Marshal(m)
	return string(b)
}

func backoff(attempt int, jitter *rand.Rand) time.Duration {
	d := 50 * time.Millisecond << min(attempt-1, 5)
	d = min(d, time.Second)
	return d/2 + time.Duration(jitter.Int64N(int64(d/2)+1))
}

func sleep(ctx context.Context, d time.Duration) {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-t.C:
	}
}

// randomUUID draws a version 4 UUID from rng.
func randomUUID(rng *rand.Rand) uuid.UUID {
	var u uuid.UUID
	binary.LittleEndian.PutUint64(u[:8], rng.Uint64())
	binary.LittleEndian.PutUint64(u[8:], rng.Uint64())
	u[6] = (u[6] & 0x0f) | 0x40
	u[8] = (u[8] & 0x3f) | 0x80
	return u
}

func mustJSON(v any) string {
	b, err := json.Marshal(v)
	if err != nil {
		panic(err) // programmer error: only plain maps are encoded
	}
	return string(b)
}

// setup creates the accounts and funds the customers. Setup requests use
// no client faults, but are retried like any other.
func (w *workload) setup(ctx context.Context) error {
	jitter := rand.New(rand.NewPCG(w.e.seed, 0))
	account := func(key string, allowNegative bool) (uuid.UUID, error) {
		r := w.retry(ctx, jitter, http.MethodPost, "/v1/accounts", key,
			mustJSON(map[string]any{"currency": currency, "normal_balance": "credit", "allow_negative": allowNegative}))
		if r.status != http.StatusCreated {
			return uuid.Nil, fmt.Errorf("setup: create account %s: %s", key, r)
		}
		var a struct {
			ID uuid.UUID `json:"id"`
		}
		if err := json.Unmarshal(r.body, &a); err != nil {
			return uuid.Nil, fmt.Errorf("setup: decode account: %w", err)
		}
		return a.ID, nil
	}
	source, err := account("setup-source", true)
	if err != nil {
		return err
	}
	for i := range customerCount {
		id, err := account(fmt.Sprintf("setup-customer-%d", i), false)
		if err != nil {
			return err
		}
		key := fmt.Sprintf("setup-fund-%d", i)
		r := w.retry(ctx, jitter, http.MethodPost, "/v1/transfers", key, mustJSON(map[string]any{
			"id": randomUUID(jitter), "debit_account": source, "credit_account": id,
			"amount": customerFunds, "currency": currency,
		}))
		if r.status != http.StatusCreated {
			return fmt.Errorf("setup: fund customer %d: %s", i, r)
		}
		w.customers = append(w.customers, id)
	}
	for i := range merchantCount {
		id, err := account(fmt.Sprintf("setup-merchant-%d", i), false)
		if err != nil {
			return err
		}
		w.merchants = append(w.merchants, id)
	}
	if w.e.cfg.LinClients == 0 {
		return nil
	}
	if w.linSource, err = account("setup-lin-source", true); err != nil {
		return err
	}
	for i := range w.e.cfg.LinAccounts {
		id, err := account(fmt.Sprintf("setup-lin-%d", i), false)
		if err != nil {
			return err
		}
		w.linAccounts = append(w.linAccounts, id)
	}
	return nil
}

// retry is call without client faults.
func (w *workload) retry(ctx context.Context, jitter *rand.Rand, method, path, key, body string) response {
	r := w.send(ctx, method, path, key, body)
	for attempt := 1; r.indeterminate() && attempt < 4*w.e.cfg.MaxAttempts && ctx.Err() == nil; attempt++ {
		sleep(ctx, backoff(attempt, jitter))
		r = w.send(ctx, method, path, key, body)
	}
	return r
}

// run runs every client, and alongside them the linearizability clients,
// to the end of its plan.
func (w *workload) run(ctx context.Context) {
	var wg sync.WaitGroup
	for c := range w.e.cfg.Clients {
		wg.Go(func() { w.client(ctx, c) })
	}
	for c := range w.e.cfg.LinClients {
		wg.Go(func() { w.linClient(ctx, c) })
	}
	wg.Wait()
}

// client performs one client's plan: about 60% payments, 25% two-phase
// transfers (posted in full or in part, voided, or left to expire) and 15%
// single-phase transfers.
func (w *workload) client(ctx context.Context, c int) {
	stream := uint64(c) + 1 //nolint:gosec // G115: c is a client index, never negative
	rng := rand.New(rand.NewPCG(w.e.seed, stream))
	jitter := rand.New(rand.NewPCG(w.e.seed^0x6a177e5, stream))
	for op := range w.e.cfg.OpsPerClient {
		if ctx.Err() != nil {
			return
		}
		w.ops.Add(1)
		key := fmt.Sprintf("c%d-o%d", c, op)
		customer := w.customers[rng.IntN(len(w.customers))]
		merchant := w.merchants[rng.IntN(len(w.merchants))]
		amount := 1 + rng.Int64N(maxAmount)
		switch kind := rng.IntN(100); {
		case kind < 60:
			w.call(ctx, jitter, http.MethodPost, "/v1/payments", key, mustJSON(map[string]any{
				"amount": amount, "currency": currency, "debit_account": customer, "credit_account": merchant,
			}))
		case kind < 85:
			w.twoPhase(ctx, rng, jitter, key, customer, merchant, amount)
		default:
			to := merchant
			if rng.IntN(2) == 0 {
				to = w.customers[rng.IntN(len(w.customers))]
			}
			if to == customer {
				to = merchant
			}
			w.call(ctx, jitter, http.MethodPost, "/v1/transfers", key, mustJSON(map[string]any{
				"id": randomUUID(rng), "debit_account": customer, "credit_account": to,
				"amount": amount, "currency": currency,
			}))
		}
	}
}

func (w *workload) twoPhase(ctx context.Context, rng, jitter *rand.Rand, key string, from, to uuid.UUID, amount int64) {
	id := randomUUID(rng)
	timeout := 1 + rng.IntN(maxHoldSeconds)
	action := rng.IntN(100)
	partial := 1 + rng.Int64N(amount)
	r := w.call(ctx, jitter, http.MethodPost, "/v1/transfers", key, mustJSON(map[string]any{
		"id": id, "debit_account": from, "credit_account": to, "amount": amount, "currency": currency,
		"pending": true, "timeout_seconds": timeout,
	}))
	if r.indeterminate() || r.status >= 300 {
		return
	}
	path := "/v1/transfers/" + id.String()
	switch {
	case action < 40:
		w.call(ctx, jitter, http.MethodPost, path+"/post", key+"-post", "{}")
	case action < 60:
		w.call(ctx, jitter, http.MethodPost, path+"/post", key+"-post", mustJSON(map[string]any{"amount": partial}))
	case action < 85:
		w.call(ctx, jitter, http.MethodPost, path+"/void", key+"-void", "{}")
	default: // left for the sweeper
	}
}
