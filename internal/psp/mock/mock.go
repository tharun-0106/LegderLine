// Package mock is an in-process PSP that misbehaves on purpose (DESIGN §11).
// It serves POST /charges (idempotent on the caller's key) and
// GET /charges/{key}, keeps the charge log that invariant I5 is checked
// against, and sends webhooks. Faults come from a faults.Injector, decided
// per charge key.
package mock

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/tharun-0106/LegderLine/internal/clock"
	"github.com/tharun-0106/LegderLine/internal/faults"
	"github.com/tharun-0106/LegderLine/internal/psp"
)

// Options configure a PSP.
type Options struct {
	Clock  clock.Clock
	Faults faults.Injector
	// WebhookURL receives webhooks; empty sends none. It can be set later
	// with SetWebhookURL.
	WebhookURL string
	// Latency is the delay added when faults.PSPLatency fires.
	Latency time.Duration
	// WebhookDelay is the delay of a webhook when faults.PSPWebhookLate
	// fires.
	WebhookDelay time.Duration
	// HTTPClient sends webhooks; nil uses a client with a 10s timeout.
	HTTPClient *http.Client
	Log        *slog.Logger
}

// Delivery is one webhook delivery attempt.
type Delivery struct {
	Event  psp.Event
	Status int // 0 if the request failed
	Err    error
}

// PSP is the mock PSP. It is an http.Handler and safe for concurrent use.
type PSP struct {
	opts Options
	mux  *http.ServeMux

	mu         sync.Mutex
	webhookURL string
	charges    map[string]psp.Charge
	order      []string // keys in creation order
	requests   map[string]int
	deliveries []Delivery

	webhooks sync.WaitGroup
	stop     chan struct{}
	stopOnce sync.Once
}

var _ http.Handler = (*PSP)(nil)

const maxBodyBytes = 1 << 20

// New returns a mock PSP.
func New(opts Options) *PSP {
	if opts.Faults == nil {
		opts.Faults = faults.Noop{}
	}
	if opts.HTTPClient == nil {
		opts.HTTPClient = &http.Client{Timeout: 10 * time.Second}
	}
	if opts.Log == nil {
		opts.Log = slog.New(slog.DiscardHandler)
	}
	p := &PSP{
		opts: opts, webhookURL: opts.WebhookURL,
		charges: make(map[string]psp.Charge), requests: make(map[string]int),
		stop: make(chan struct{}),
	}
	p.mux = http.NewServeMux()
	p.mux.HandleFunc("POST /charges", p.handleCharge)
	p.mux.HandleFunc("GET /charges/{key}", p.handleGet)
	return p
}

// SetWebhookURL changes where webhooks go.
func (p *PSP) SetWebhookURL(u string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.webhookURL = u
}

func (p *PSP) ServeHTTP(w http.ResponseWriter, r *http.Request) { p.mux.ServeHTTP(w, r) }

// Charges returns the charge log in creation order: every charge the PSP
// has made, captured or declined. It is the PSP side of invariants I4/I5.
func (p *PSP) Charges() []psp.Charge {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]psp.Charge, len(p.order))
	for i, k := range p.order {
		out[i] = p.charges[k]
	}
	return out
}

// Requests returns how many POST /charges requests arrived for key.
func (p *PSP) Requests(key string) int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.requests[key]
}

// Deliveries returns every webhook delivery attempt so far.
func (p *PSP) Deliveries() []Delivery {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]Delivery(nil), p.deliveries...)
}

// WaitWebhooks waits until every scheduled webhook has been delivered.
// Delayed webhooks wait on the clock, so with a fake clock advance it
// first.
func (p *PSP) WaitWebhooks() { p.webhooks.Wait() }

// Close drops webhooks that are still waiting for their delay and waits
// for deliveries in flight.
func (p *PSP) Close() {
	p.stopOnce.Do(func() { close(p.stop) })
	p.webhooks.Wait()
}

func (p *PSP) handleCharge(w http.ResponseWriter, r *http.Request) {
	var req psp.ChargeRequest
	dec := json.NewDecoder(io.LimitReader(r.Body, maxBodyBytes))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil {
		http.Error(w, "invalid body: "+err.Error(), http.StatusBadRequest)
		return
	}
	if req.Key == "" || req.Amount <= 0 || len(req.Currency) != 3 {
		http.Error(w, "key, positive amount and currency are required", http.StatusBadRequest)
		return
	}
	ctx := r.Context()
	in := p.opts.Faults
	log := p.opts.Log.With("charge_key", req.Key)

	if in.Fire(faults.PSPLatency, req.Key) && !p.sleep(ctx, p.opts.Latency) {
		return
	}
	p.mu.Lock()
	p.requests[req.Key]++
	p.mu.Unlock()
	if in.Fire(faults.PSPTimeout, req.Key) {
		log.DebugContext(ctx, "fault: hanging before charging")
		<-ctx.Done()
		return
	}

	ch, created, err := p.charge(req)
	if err != nil {
		http.Error(w, err.Error(), http.StatusUnprocessableEntity)
		return
	}
	if created {
		log.DebugContext(ctx, "charge created", "status", ch.Status)
		p.scheduleWebhooks(ctx, ch)
	}

	if in.Fire(faults.PSPTimeoutAfterCharge, req.Key) {
		log.DebugContext(ctx, "fault: hanging after charging")
		<-ctx.Done()
		return
	}
	if in.Fire(faults.PSP500AfterSuccess, req.Key) {
		log.DebugContext(ctx, "fault: 500 after charging")
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}
	writeJSON(w, http.StatusOK, ch)
}

// charge returns the charge for req.Key, creating it if it is new.
func (p *PSP) charge(req psp.ChargeRequest) (psp.Charge, bool, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if ch, ok := p.charges[req.Key]; ok {
		if ch.Amount != req.Amount || ch.Currency != req.Currency {
			return psp.Charge{}, false, fmt.Errorf("key %q was used for %d %s", req.Key, ch.Amount, ch.Currency)
		}
		return ch, false, nil
	}
	ch := psp.Charge{ID: "ch_" + req.Key, Key: req.Key, Amount: req.Amount, Currency: req.Currency, Status: psp.StatusCaptured}
	if p.opts.Faults.Fire(faults.PSPDecline, req.Key) {
		ch.Status = psp.StatusDeclined
	}
	p.charges[req.Key] = ch
	p.order = append(p.order, req.Key)
	return ch, true, nil
}

func (p *PSP) handleGet(w http.ResponseWriter, r *http.Request) {
	key := r.PathValue("key")
	p.mu.Lock()
	ch, ok := p.charges[key]
	p.mu.Unlock()
	if !ok {
		http.Error(w, "no charge for key", http.StatusNotFound)
		return
	}
	writeJSON(w, http.StatusOK, ch)
}

// scheduleWebhooks sends the final event for a new charge, applying the
// webhook faults. Delays are registered on the clock before it returns, so
// a test that has its charge response can advance a fake clock at once.
func (p *PSP) scheduleWebhooks(ctx context.Context, ch psp.Charge) {
	in := p.opts.Faults
	typ := psp.EventChargeSucceeded
	if ch.Status == psp.StatusDeclined {
		typ = psp.EventChargeFailed
	}
	final := psp.Event{ID: psp.EventID(ch.ID, typ), Type: typ, Charge: ch}
	events := []psp.Event{final}
	if in.Fire(faults.PSPWebhookDup, ch.Key) {
		events = append(events, final)
	}
	if in.Fire(faults.PSPWebhookOutOfOrder, ch.Key) {
		stale := psp.Event{ID: psp.EventID(ch.ID, psp.EventChargePending), Type: psp.EventChargePending, Charge: ch}
		events = append(events, stale)
	}

	if in.Fire(faults.PSPWebhookBeforeResponse, ch.Key) {
		// The webhook is handled before the caller hears back.
		p.deliver(context.WithoutCancel(ctx), events[0])
		events = events[1:]
	}
	var delay <-chan time.Time
	if in.Fire(faults.PSPWebhookLate, ch.Key) {
		delay = p.opts.Clock.After(p.opts.WebhookDelay)
	}
	if len(events) == 0 {
		return
	}
	// Webhooks outlive the charge request.
	bg := context.WithoutCancel(ctx)
	p.webhooks.Add(1)
	go func() {
		defer p.webhooks.Done()
		if delay != nil {
			select {
			case <-delay:
			case <-p.stop:
				return
			}
		}
		for _, e := range events {
			p.deliver(bg, e)
		}
	}()
}

// deliver sends e once. A failed delivery is recorded, not retried.
func (p *PSP) deliver(ctx context.Context, e psp.Event) {
	p.mu.Lock()
	target := p.webhookURL
	p.mu.Unlock()
	if target == "" {
		return
	}
	d := Delivery{Event: e}
	defer func() {
		p.mu.Lock()
		p.deliveries = append(p.deliveries, d)
		p.mu.Unlock()
	}()
	body, err := json.Marshal(e)
	if err != nil {
		d.Err = err
		return
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, target, bytes.NewReader(body))
	if err != nil {
		d.Err = err
		return
	}
	req.Header.Set("Content-Type", "application/json")
	// Webhooks go through the receiver's idempotency middleware too.
	req.Header.Set("Idempotency-Key", e.ID)
	resp, err := p.opts.HTTPClient.Do(req)
	if err != nil {
		d.Err = err
		p.opts.Log.WarnContext(ctx, "webhook delivery failed", "event_id", e.ID, "error", err)
		return
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	d.Status = resp.StatusCode
}

// sleep waits d on the clock; it returns false if ctx ends first.
func (p *PSP) sleep(ctx context.Context, d time.Duration) bool {
	select {
	case <-p.opts.Clock.After(d):
		return true
	case <-ctx.Done():
		return false
	}
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

// Server is a PSP served over HTTP on a loopback port.
type Server struct {
	URL string
	srv *http.Server
	ln  net.Listener
	err chan error
}

// Serve listens on a free loopback port and serves p.
func Serve(ctx context.Context, p *PSP) (*Server, error) {
	var lc net.ListenConfig
	ln, err := lc.Listen(ctx, "tcp", "127.0.0.1:0")
	if err != nil {
		return nil, fmt.Errorf("mock psp: listen: %w", err)
	}
	s := &Server{
		URL: "http://" + ln.Addr().String(),
		srv: &http.Server{Handler: p, ReadHeaderTimeout: 5 * time.Second},
		ln:  ln, err: make(chan error, 1),
	}
	go func() { s.err <- s.srv.Serve(ln) }()
	return s, nil
}

// Close stops the server, cutting off requests that hang on a fault.
func (s *Server) Close() error {
	err := s.srv.Close()
	if serveErr := <-s.err; !errors.Is(serveErr, http.ErrServerClosed) && err == nil {
		err = serveErr
	}
	if err != nil && strings.Contains(err.Error(), "use of closed network connection") {
		return nil
	}
	return err
}
