package outbox_test

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/tharun-0106/LegderLine/internal/clock"
	"github.com/tharun-0106/LegderLine/internal/faults"
	"github.com/tharun-0106/LegderLine/internal/invariants"
	"github.com/tharun-0106/LegderLine/internal/outbox"
	"github.com/tharun-0106/LegderLine/internal/testdb"
)

var epoch = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

const claimTimeout = 30 * time.Second

type env struct {
	t     *testing.T
	pool  *pgxpool.Pool
	clock *clock.Fake
	log   *slog.Logger
	// ids are the aggregates of this test's events, in creation order.
	ids    []uuid.UUID
	events []uuid.UUID
}

func newEnv(t *testing.T) *env {
	t.Helper()
	return &env{t: t, pool: testdb.Pool(t), clock: clock.NewFake(epoch), log: testLog()}
}

// seed writes n synthetic "test.created" events, one aggregate each, a
// microsecond apart so the relay's order is fixed.
func (e *env) seed(n int) {
	e.t.Helper()
	ctx := context.Background()
	tx, err := e.pool.Begin(ctx)
	require.NoError(e.t, err)
	defer func() { _ = tx.Rollback(ctx) }()
	for i := range n {
		ev := outbox.Event{
			ID: uuid.New(), AggregateID: uuid.New(), Type: "test.created",
			Payload:   json.RawMessage(fmt.Sprintf(`{"n":%d}`, i)),
			CreatedAt: e.clock.Now().Add(time.Duration(len(e.events)) * time.Microsecond),
		}
		require.NoError(e.t, outbox.Write(ctx, tx, ev))
		e.ids = append(e.ids, ev.AggregateID)
		e.events = append(e.events, ev.ID)
	}
	require.NoError(e.t, tx.Commit(ctx))
}

func (e *env) relay(pub outbox.Publisher, inj faults.Injector, batch int) *outbox.Relay {
	e.t.Helper()
	r, err := outbox.NewRelay(e.pool, pub, e.clock, inj, e.log, outbox.RelayOptions{
		SubjectPrefix: "ev", Interval: time.Second, Batch: batch, ClaimTimeout: claimTimeout,
	})
	require.NoError(e.t, err)
	return r.ScopeToAggregates(e.ids...)
}

// unpublished counts this test's events not yet marked published.
func (e *env) unpublished() int {
	e.t.Helper()
	var n int
	require.NoError(e.t, e.pool.QueryRow(context.Background(),
		`SELECT count(*) FROM outbox WHERE id = ANY($1) AND published_at IS NULL`, e.events).Scan(&n))
	return n
}

// finish ends every test (CLAUDE.md rule 7).
func (e *env) finish() {
	e.t.Helper()
	require.NoError(e.t, invariants.Check(context.Background(), e.pool))
}

// memPublisher records every message it accepts.
type memPublisher struct {
	mu   sync.Mutex
	msgs []published
	fail atomic.Bool
}

type published struct {
	subject string
	env     outbox.Envelope
}

func (p *memPublisher) Publish(_ context.Context, subject string, data []byte) error {
	if p.fail.Load() {
		return fmt.Errorf("mem publisher: unavailable")
	}
	var env outbox.Envelope
	if err := json.Unmarshal(data, &env); err != nil {
		return err
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.msgs = append(p.msgs, published{subject, env})
	return nil
}

// counts returns how many times each event was published.
func (p *memPublisher) counts() map[uuid.UUID]int {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := map[uuid.UUID]int{}
	for _, m := range p.msgs {
		out[m.env.ID]++
	}
	return out
}

func (p *memPublisher) all() []published {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]published(nil), p.msgs...)
}

// fireOnce fires point p the first time it is reached with id.
type fireOnce struct {
	p    faults.Point
	id   string
	done atomic.Bool
}

func (f *fireOnce) Fire(p faults.Point, id string) bool {
	return p == f.p && id == f.id && f.done.CompareAndSwap(false, true)
}

// toggle fires point p for every id while on.
type toggle struct {
	p  faults.Point
	on atomic.Bool
}

func (f *toggle) Fire(p faults.Point, _ string) bool { return p == f.p && f.on.Load() }

func testLog() *slog.Logger {
	if os.Getenv("OUTBOX_TEST_LOG") != "" {
		return slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelDebug}))
	}
	return slog.New(slog.DiscardHandler)
}
