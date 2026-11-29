package outbox_test

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/tharun-0106/LegderLine/internal/clock"
	"github.com/tharun-0106/LegderLine/internal/faults"
	"github.com/tharun-0106/LegderLine/internal/outbox"
	"github.com/tharun-0106/LegderLine/internal/testnats"
)

func TestWriteCommitsWithTheTransaction(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	ctx := context.Background()
	count := func(id uuid.UUID) int {
		var n int
		require.NoError(t, e.pool.QueryRow(ctx, `SELECT count(*) FROM outbox WHERE id = $1`, id).Scan(&n))
		return n
	}
	ev := func() outbox.Event {
		return outbox.Event{ID: uuid.New(), AggregateID: uuid.New(), Type: "test.created",
			Payload: json.RawMessage(`{}`), CreatedAt: e.clock.Now()}
	}

	rolledBack := ev()
	tx, err := e.pool.Begin(ctx)
	require.NoError(t, err)
	require.NoError(t, outbox.Write(ctx, tx, rolledBack))
	require.NoError(t, tx.Rollback(ctx))
	require.Zero(t, count(rolledBack.ID), "a rolled-back change leaves no event")

	committed := ev()
	tx, err = e.pool.Begin(ctx)
	require.NoError(t, err)
	require.NoError(t, outbox.Write(ctx, tx, committed))
	require.NoError(t, tx.Commit(ctx))
	require.Equal(t, 1, count(committed.ID))

	// The guard keeps events immutable apart from the relay's bookkeeping.
	_, err = e.pool.Exec(ctx, `UPDATE outbox SET type = 'test.changed' WHERE id = $1`, committed.ID)
	require.ErrorContains(t, err, "only claimed_until and published_at may change")
	_, err = e.pool.Exec(ctx, `DELETE FROM outbox WHERE id = $1`, committed.ID)
	require.ErrorContains(t, err, "DELETE is not allowed")

	for name, bad := range map[string]outbox.Event{
		"no id":        {AggregateID: uuid.New(), Type: "t", Payload: json.RawMessage(`{}`)},
		"no aggregate": {ID: uuid.New(), Type: "t", Payload: json.RawMessage(`{}`)},
		"no type":      {ID: uuid.New(), AggregateID: uuid.New(), Payload: json.RawMessage(`{}`)},
		"bad payload":  {ID: uuid.New(), AggregateID: uuid.New(), Type: "t", Payload: json.RawMessage(`{`)},
	} {
		tx, err := e.pool.Begin(ctx)
		require.NoError(t, err)
		require.Error(t, outbox.Write(ctx, tx, bad), name)
		require.NoError(t, tx.Rollback(ctx))
	}
	e.finish()
}

func TestRelayPublishesAndMarks(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.seed(10)
	pub := &memPublisher{}
	r := e.relay(pub, nil, 3) // several batches

	n, err := r.RunOnce(context.Background())
	require.NoError(t, err)
	require.Equal(t, 10, n)
	require.Zero(t, e.unpublished())

	msgs := pub.all()
	require.Len(t, msgs, 10)
	for i, m := range msgs {
		require.Equal(t, "ev.test.created", m.subject)
		require.Equal(t, e.events[i], m.env.ID, "published oldest first")
		require.Equal(t, e.ids[i], m.env.AggregateID)
		require.JSONEq(t, `{"n":`+strconv.Itoa(i)+`}`, string(m.env.Payload))
	}

	n, err = r.RunOnce(context.Background())
	require.NoError(t, err)
	require.Zero(t, n, "nothing left to publish")
	e.finish()
}

// Two relays at once never claim the same event: each is published once.
func TestRelayConcurrentRelaysClaimDisjointEvents(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.seed(60)
	pub := &memPublisher{}
	relays := []*outbox.Relay{e.relay(pub, nil, 3), e.relay(pub, nil, 3), e.relay(pub, nil, 3)}

	var wg sync.WaitGroup
	var total atomic.Int64
	for _, r := range relays {
		wg.Go(func() {
			n, err := r.RunOnce(context.Background())
			assert.NoError(t, err)
			total.Add(int64(n))
		})
	}
	wg.Wait()
	require.EqualValues(t, 60, total.Load())
	counts := pub.counts()
	require.Len(t, counts, 60)
	for id, c := range counts {
		require.Equal(t, 1, c, "event %s", id)
	}
	require.Zero(t, e.unpublished())
	e.finish()
}

// A relay that crashes after publishing and before marking holds its claim
// until it runs out; a restarted relay then publishes the event again, and
// a consumer applying through Apply applies it once.
func TestRelayCrashRepublishesAndConsumerAppliesOnce(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.seed(5)
	crashOn := e.events[2]
	pub := &memPublisher{}

	n, err := e.relay(pub, &fireOnce{p: faults.RelayCrash, id: crashOn.String()}, 10).RunOnce(context.Background())
	require.ErrorIs(t, err, outbox.ErrCrashed)
	require.Equal(t, 2, n, "the two events before the crash were marked")
	require.Equal(t, 3, e.unpublished(), "the crashed event and the rest of its batch")

	restarted := e.relay(pub, nil, 10)
	n, err = restarted.RunOnce(context.Background())
	require.NoError(t, err)
	require.Zero(t, n, "the crashed relay's claim still holds")

	e.clock.Advance(claimTimeout)
	n, err = restarted.RunOnce(context.Background())
	require.NoError(t, err)
	require.Equal(t, 3, n)
	require.Zero(t, e.unpublished())

	counts := pub.counts()
	require.Equal(t, 2, counts[crashOn], "published before the crash and again after restart")
	for _, id := range e.events {
		if id != crashOn {
			require.Equal(t, 1, counts[id])
		}
	}

	// A consumer applies every delivery, duplicates included, once.
	consumer := "test-" + uuid.NewString()
	effects := map[uuid.UUID]int{}
	for _, m := range pub.all() {
		_, err := outbox.Apply(context.Background(), e.pool, e.clock, consumer, m.env.ID,
			func(context.Context, pgx.Tx) error { effects[m.env.ID]++; return nil })
		require.NoError(t, err)
	}
	require.Len(t, effects, 5)
	for id, c := range effects {
		require.Equal(t, 1, c, "event %s", id)
	}
	e.finish()
}

// While the broker is unreachable nothing is published and every event
// stays in the outbox; once it is back, all are published once.
func TestRelayBrokerOutageKeepsEventsUntilBrokerReturns(t *testing.T) {
	t.Parallel()
	for name, broken := range map[string]func(pub *memPublisher) (faults.Injector, func()){
		"injected partition": func(*memPublisher) (faults.Injector, func()) {
			f := &toggle{p: faults.BrokerPartition}
			f.on.Store(true)
			return f, func() { f.on.Store(false) }
		},
		"publisher error": func(pub *memPublisher) (faults.Injector, func()) {
			pub.fail.Store(true)
			return nil, func() { pub.fail.Store(false) }
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			e := newEnv(t)
			e.seed(4)
			pub := &memPublisher{}
			inj, heal := broken(pub)
			r := e.relay(pub, inj, 10)
			for range 3 {
				n, err := r.RunOnce(context.Background())
				require.Error(t, err)
				require.Zero(t, n)
				e.clock.Advance(time.Second)
			}
			require.Equal(t, 4, e.unpublished())
			require.Empty(t, pub.all())
			var claimed int
			require.NoError(t, e.pool.QueryRow(context.Background(),
				`SELECT count(*) FROM outbox WHERE id = ANY($1) AND claimed_until IS NOT NULL`, e.events).Scan(&claimed))
			require.Zero(t, claimed, "a failed publish releases the relay's claims")

			heal()
			n, err := r.RunOnce(context.Background())
			require.NoError(t, err)
			require.Equal(t, 4, n)
			require.Zero(t, e.unpublished())
			for _, c := range pub.counts() {
				require.Equal(t, 1, c)
			}
			e.finish()
		})
	}
}

func TestApplyOnceUnderConcurrentDuplicates(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.seed(1)
	consumer := "test-" + uuid.NewString()
	var runs, applied atomic.Int64
	var wg sync.WaitGroup
	for range 20 {
		wg.Go(func() {
			ok, err := outbox.Apply(context.Background(), e.pool, e.clock, consumer, e.events[0],
				func(context.Context, pgx.Tx) error { runs.Add(1); return nil })
			assert.NoError(t, err)
			if ok {
				applied.Add(1)
			}
		})
	}
	wg.Wait()
	require.EqualValues(t, 1, runs.Load())
	require.EqualValues(t, 1, applied.Load())
	e.finish()
}

func TestApplyFailureRecordsNothing(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.seed(1)
	consumer := "test-" + uuid.NewString()
	ctx := context.Background()
	boom := errors.New("boom")
	ok, err := outbox.Apply(ctx, e.pool, e.clock, consumer, e.events[0], func(context.Context, pgx.Tx) error { return boom })
	require.ErrorIs(t, err, boom)
	require.False(t, ok)

	ok, err = outbox.Apply(ctx, e.pool, e.clock, consumer, e.events[0], func(context.Context, pgx.Tx) error { return nil })
	require.NoError(t, err)
	require.True(t, ok, "the failed attempt left no dedup row")

	ok, err = outbox.Apply(ctx, e.pool, e.clock, consumer, e.events[0], func(context.Context, pgx.Tx) error {
		t.Fatal("a duplicate must not run")
		return nil
	})
	require.NoError(t, err)
	require.False(t, ok)
	e.finish()
}

// Consume acks applied events, redelivers one whose handler failed, and
// terminates a malformed message instead of redelivering it forever.
func TestConsumeAcksRedeliversAndTerminates(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.seed(3)
	stream := testnats.NewStream(t)
	js := testnats.JetStream(t)
	ctx := context.Background()

	r, err := outbox.NewRelay(e.pool, outbox.NewJetStreamPublisher(js), e.clock, nil, e.log, outbox.RelayOptions{
		SubjectPrefix: stream.Prefix, Interval: time.Second, Batch: 10, ClaimTimeout: claimTimeout,
	})
	require.NoError(t, err)
	n, err := r.ScopeToAggregates(e.ids...).RunOnce(ctx)
	require.NoError(t, err)
	require.Equal(t, 3, n)
	_, err = js.Publish(ctx, stream.Prefix+".test.created", []byte(`not json`))
	require.NoError(t, err)

	cons, err := stream.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{
		Durable: "c", AckPolicy: jetstream.AckExplicitPolicy, AckWait: 30 * time.Second,
	})
	require.NoError(t, err)

	consumer := "test-" + uuid.NewString()
	var mu sync.Mutex
	attempts, effects := map[uuid.UUID]int{}, map[uuid.UUID]int{}
	failFirst := e.events[1]
	handle := func(ctx context.Context, env outbox.Envelope) error {
		mu.Lock()
		attempts[env.ID]++
		first := attempts[env.ID] == 1
		mu.Unlock()
		if env.ID == failFirst && first {
			return errors.New("transient")
		}
		_, err := outbox.Apply(ctx, e.pool, e.clock, consumer, env.ID, func(context.Context, pgx.Tx) error {
			mu.Lock()
			effects[env.ID]++
			mu.Unlock()
			return nil
		})
		return err
	}
	runCtx, stop := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		outbox.Consume(runCtx, cons, clock.Real{}, e.log, outbox.ConsumeOptions{MaxWait: 200 * time.Millisecond}, handle)
	}()
	requireDrained(t, cons)
	stop()
	<-done

	mu.Lock()
	defer mu.Unlock()
	require.Equal(t, 2, attempts[failFirst], "nak'ed once, then redelivered")
	require.Len(t, effects, 3)
	for id, c := range effects {
		require.Equal(t, 1, c, "event %s", id)
	}
	info, err := cons.Info(ctx)
	require.NoError(t, err)
	require.EqualValues(t, 4, info.AckFloor.Stream, "the malformed message was terminated, not left pending")
	e.finish()
}

// requireDrained waits until cons has delivered and had acked every message.
func requireDrained(t *testing.T, cons jetstream.Consumer) {
	t.Helper()
	require.Eventually(t, func() bool {
		info, err := cons.Info(context.Background())
		return err == nil && info.NumPending == 0 && info.NumAckPending == 0
	}, 20*time.Second, 50*time.Millisecond)
}
