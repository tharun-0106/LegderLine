package chaos

import (
	"math/rand/v2"
	"sync"
	"sync/atomic"

	"github.com/tharun-0106/LegderLine/internal/faults"
)

// pointRange is a fault point and the probabilities a seed picks from.
type pointRange struct {
	p         faults.Point
	low, high float64
}

// Points is every DESIGN §4 fault the harness schedules during the
// workload. journal.tamper is not scheduled: each seed applies it once,
// after the clean checks (see tamper.go). Hot-account contention belongs
// to the M9 benchmark.
var Points = []pointRange{
	{faults.ClientRetry, 0.05, 0.25},
	{faults.ClientConcurrentDup, 0.05, 0.25},
	{faults.ClientKeyMismatch, 0.03, 0.15},
	{faults.APICrashPreRPC, 0.03, 0.12},
	{faults.APICrashPostRPC, 0.03, 0.12},
	{faults.PSPLatency, 0.05, 0.3},
	{faults.PSPTimeout, 0.03, 0.12},
	{faults.PSPTimeoutAfterCharge, 0.03, 0.12},
	{faults.PSP500AfterSuccess, 0.03, 0.15},
	{faults.PSPDecline, 0.05, 0.25},
	{faults.PSPWebhookDup, 0.05, 0.3},
	{faults.PSPWebhookLate, 0.05, 0.3},
	{faults.PSPWebhookOutOfOrder, 0.05, 0.3},
	{faults.PSPWebhookBeforeResponse, 0.05, 0.25},
	{faults.RelayCrash, 0.02, 0.1},
	{faults.BrokerPartition, 0.05, 0.3},
	{faults.SweeperDelay, 0.1, 0.5},
}

// Schedule returns the fault probabilities of seed. Each point is off,
// low or high, so seeds differ in which faults dominate; over many seeds
// every point fires.
func Schedule(seed uint64) faults.Config {
	rng := rand.New(rand.NewPCG(seed, 0x5eed_c4a05))
	cfg := faults.Config{}
	for _, pr := range Points {
		switch rng.IntN(5) {
		case 0: // off
		case 4:
			cfg[pr.p] = pr.high
		default:
			cfg[pr.p] = pr.low
		}
	}
	return cfg
}

// injector is a seed's one fault injector, shared by the server side and
// the clients. Once quiesced it fires nothing, so the settle phase checks
// that the system converges from the state the faults left. onCrash runs
// when an api.crash.* point fires.
type injector struct {
	seeded  *faults.Seeded
	off     atomic.Bool
	mu      sync.Mutex
	onCrash func()
}

var _ faults.Injector = (*injector)(nil)

func (in *injector) Fire(p faults.Point, id string) bool {
	if in.off.Load() || !in.seeded.Fire(p, id) {
		return false
	}
	if p == faults.APICrashPreRPC || p == faults.APICrashPostRPC {
		in.mu.Lock()
		f := in.onCrash
		in.mu.Unlock()
		if f != nil {
			f()
		}
	}
	return true
}

func (in *injector) setOnCrash(f func()) {
	in.mu.Lock()
	defer in.mu.Unlock()
	in.onCrash = f
}

func (in *injector) quiesce() { in.off.Store(true) }
