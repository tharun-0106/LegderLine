package faults

import (
	"fmt"
	"hash/fnv"
	"math/rand/v2"
	"sort"
	"sync"
)

// Point names a place where a fault can be injected.
type Point string

// Injection points of the mock PSP (DESIGN §4, §11). The relay's are below;
// the chaos harness (M6) adds its own.
//
//nolint:gosec // G101: fault point names, not credentials
const (
	// PSPLatency delays the PSP's response by the mock's configured latency.
	PSPLatency Point = "psp.latency"
	// PSPTimeout makes the PSP hang without charging until the caller gives
	// up.
	PSPTimeout Point = "psp.timeout"
	// PSPTimeoutAfterCharge makes the PSP charge, then hang until the caller
	// gives up.
	PSPTimeoutAfterCharge Point = "psp.timeout_after_charge"
	// PSP500AfterSuccess makes the PSP charge, then answer 500.
	PSP500AfterSuccess Point = "psp.500_after_success"
	// PSPDecline makes the PSP decline a new charge.
	PSPDecline Point = "psp.decline"
	// PSPWebhookDup delivers a webhook twice.
	PSPWebhookDup Point = "psp.webhook_dup"
	// PSPWebhookLate delays a webhook by the mock's configured delay.
	PSPWebhookLate Point = "psp.webhook_late"
	// PSPWebhookOutOfOrder delivers a stale charge.pending event after the
	// final event.
	PSPWebhookOutOfOrder Point = "psp.webhook_out_of_order"
	// PSPWebhookBeforeResponse delivers the final webhook, and waits for it
	// to be handled, before the PSP answers the charge request.
	PSPWebhookBeforeResponse Point = "psp.webhook_before_response"
)

// Injection points of the outbox relay (DESIGN §4). The id is the event ID.
const (
	// RelayCrash makes the relay crash after publishing an event and before
	// marking it published, so the event is published again after restart.
	RelayCrash Point = "relay.crash"
	// BrokerPartition makes a publish fail without reaching the broker.
	BrokerPartition Point = "broker.partition"
)

// Injection points of the payment service, the sweeper and the chaos
// workload's clients (DESIGN §4). For the payment service and the clients
// the id is the request's idempotency key; for the sweeper it is "pass", so
// the nth arrival is the nth sweep.
const (
	// APICrashPreRPC crashes a payment request after Pre-RPC committed and
	// before the PSP is called.
	APICrashPreRPC Point = "api.crash.pre_rpc"
	// APICrashPostRPC crashes a payment request after the PSP charged and
	// before Post-RPC.
	APICrashPostRPC Point = "api.crash.post_rpc"
	// SweeperDelay makes the expiry sweeper skip a pass.
	SweeperDelay Point = "sweeper.delay"
	// ClientRetry makes a client re-send a finished request with the same
	// key.
	ClientRetry Point = "client.retry"
	// ClientConcurrentDup makes a client send identical requests at once.
	ClientConcurrentDup Point = "client.concurrent_dup"
	// ClientKeyMismatch makes a client reuse a key with a different body.
	ClientKeyMismatch Point = "client.key_mismatch"
	// JournalTamper edits the journal directly as a superuser, bypassing
	// the append-only trigger. The chaos harness applies it once per seed,
	// after the clean checks, and requires the hash chain to show it.
	JournalTamper Point = "journal.tamper"
)

// Injector decides whether a fault fires. id identifies the request (for
// the PSP, the charge key), so a decision depends on which request reaches
// the point and not on goroutine scheduling. Implementations are safe for
// concurrent use.
type Injector interface {
	Fire(p Point, id string) bool
}

// Noop never injects a fault.
type Noop struct{}

var _ Injector = Noop{}

// Fire returns false.
func (Noop) Fire(Point, string) bool { return false }

// Config is the probability, in [0, 1], that each point fires. Points not
// listed never fire.
type Config map[Point]float64

// Seeded injects faults with the probabilities in its Config. Each decision
// is drawn from a *rand.Rand seeded with the seed, the point, the id and how
// many times that point was reached with that id, so a seed fixes the fault
// schedule per request (DESIGN §4 "Determinism, honestly stated").
type Seeded struct {
	seed uint64
	cfg  Config

	mu     sync.Mutex
	nth    map[occurrence]uint64
	counts map[Point]int
}

type occurrence struct {
	p  Point
	id string
}

var _ Injector = (*Seeded)(nil)

// NewSeeded returns a Seeded injector. It fails if a probability is outside
// [0, 1].
func NewSeeded(seed uint64, cfg Config) (*Seeded, error) {
	c := make(Config, len(cfg))
	for p, prob := range cfg {
		if prob < 0 || prob > 1 {
			return nil, fmt.Errorf("faults: probability of %s must be in [0, 1], got %v", p, prob)
		}
		c[p] = prob
	}
	return &Seeded{seed: seed, cfg: c, nth: make(map[occurrence]uint64), counts: make(map[Point]int)}, nil
}

// Fire reports whether p fires for the next arrival of id at p.
func (s *Seeded) Fire(p Point, id string) bool {
	prob := s.cfg[p]
	if prob <= 0 {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	o := occurrence{p, id}
	n := s.nth[o]
	s.nth[o] = n + 1

	fire := prob >= 1
	if !fire {
		h := fnv.New64a()
		_, _ = fmt.Fprintf(h, "%s\x00%s\x00%d", p, id, n)
		fire = rand.New(rand.NewPCG(s.seed, h.Sum64())).Float64() < prob
	}
	if fire {
		s.counts[p]++
	}
	return fire
}

// Counts returns how many times each point fired.
func (s *Seeded) Counts() map[Point]int {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make(map[Point]int, len(s.counts))
	for p, n := range s.counts {
		out[p] = n
	}
	return out
}

// Points returns the configured points in sorted order.
func (s *Seeded) Points() []Point {
	ps := make([]Point, 0, len(s.cfg))
	for p := range s.cfg {
		ps = append(ps, p)
	}
	sort.Slice(ps, func(i, j int) bool { return ps[i] < ps[j] })
	return ps
}
