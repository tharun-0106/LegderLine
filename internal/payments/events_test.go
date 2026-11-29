package payments_test

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"

	"github.com/tharun-0106/LegderLine/internal/clock"
	"github.com/tharun-0106/LegderLine/internal/faults"
	"github.com/tharun-0106/LegderLine/internal/invariants"
	"github.com/tharun-0106/LegderLine/internal/ledger"
	"github.com/tharun-0106/LegderLine/internal/notifications"
	"github.com/tharun-0106/LegderLine/internal/outbox"
	"github.com/tharun-0106/LegderLine/internal/payments"
	"github.com/tharun-0106/LegderLine/internal/psp"
	"github.com/tharun-0106/LegderLine/internal/testnats"
)

const claimTimeout = 30 * time.Second

type eventRow struct {
	id        uuid.UUID
	typ       string
	payload   payments.EventPayload
	published bool
}

// eventsOf returns payment id's outbox events.
func (e *env) eventsOf(id uuid.UUID) []eventRow {
	e.t.Helper()
	rows, err := e.pool.Query(context.Background(),
		`SELECT id, type, payload, published_at IS NOT NULL FROM outbox WHERE aggregate_id = $1 ORDER BY created_at, id`, id)
	require.NoError(e.t, err)
	defer rows.Close()
	var out []eventRow
	for rows.Next() {
		var r eventRow
		var payload []byte
		require.NoError(e.t, rows.Scan(&r.id, &r.typ, &payload, &r.published))
		require.NoError(e.t, json.Unmarshal(payload, &r.payload))
		out = append(out, r)
	}
	require.NoError(e.t, rows.Err())
	return out
}

// requireOneEvent asserts p has exactly one event, of the type matching
// its final status, and returns it.
func (e *env) requireOneEvent(p payments.Payment) eventRow {
	e.t.Helper()
	evs := e.eventsOf(p.ID)
	require.Len(e.t, evs, 1, "payment %s", p.ID)
	ev := evs[0]
	require.Equal(e.t, "payment."+string(p.Status), ev.typ)
	require.Equal(e.t, payments.EventPayload{
		PaymentID: p.ID, MerchantID: p.MerchantID, Amount: p.Amount,
		Currency: p.Currency, Status: p.Status, PSPChargeID: p.PSPChargeID,
	}, ev.payload)
	return ev
}

// succeed creates n payments of 100 that succeed, under keys k0..k(n-1).
func (e *env) succeed(n int) []payments.Payment {
	e.t.Helper()
	customer, merchant := e.wallet(int64(n) * 100)
	out := make([]payments.Payment, n)
	for i := range out {
		lease, ctx := e.lease(fmt.Sprintf("k%d", i))
		p, err := e.svc.Create(ctx, lease, pay(customer, merchant, 100))
		require.NoError(e.t, err)
		out[i] = p
	}
	return out
}

// pipeline is a test's own stream with the notifications consumer running
// on it, and relays scoped to the test's payments.
type pipeline struct {
	e      *env
	js     jetstream.JetStream
	stream testnats.Stream
	cons   jetstream.Consumer
	ids    []uuid.UUID
}

func (e *env) pipeline(ps []payments.Payment) *pipeline {
	e.t.Helper()
	js := testnats.JetStream(e.t)
	stream := testnats.NewStream(e.t)
	cons, err := notifications.Subscribe(context.Background(), stream, stream.Prefix)
	require.NoError(e.t, err)
	h := notifications.NewHandler(e.pool, e.clock, testLog())
	ctx, stop := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		// Real time only paces the consumer's pulls.
		outbox.Consume(ctx, cons, clock.Real{}, testLog(), outbox.ConsumeOptions{MaxWait: 200 * time.Millisecond}, h.Handle)
	}()
	e.t.Cleanup(func() { stop(); <-done })
	ids := make([]uuid.UUID, len(ps))
	for i, p := range ps {
		ids[i] = p.ID
	}
	return &pipeline{e: e, js: js, stream: stream, cons: cons, ids: ids}
}

func (pl *pipeline) relay(inj faults.Injector) *outbox.Relay {
	pl.e.t.Helper()
	r, err := outbox.NewRelay(pl.e.pool, outbox.NewJetStreamPublisher(pl.js), pl.e.clock, inj, testLog(), outbox.RelayOptions{
		SubjectPrefix: pl.stream.Prefix, Interval: time.Second, Batch: 10, ClaimTimeout: claimTimeout,
	})
	require.NoError(pl.e.t, err)
	return r.ScopeToAggregates(pl.ids...)
}

// published counts how often each event is in the stream.
func (pl *pipeline) published() map[uuid.UUID]int {
	pl.e.t.Helper()
	ctx := context.Background()
	info, err := pl.stream.Info(ctx)
	require.NoError(pl.e.t, err)
	out := map[uuid.UUID]int{}
	for seq := info.State.FirstSeq; seq <= info.State.LastSeq && info.State.Msgs > 0; seq++ {
		msg, err := pl.stream.GetMsg(ctx, seq)
		require.NoError(pl.e.t, err)
		var env outbox.Envelope
		require.NoError(pl.e.t, json.Unmarshal(msg.Data, &env))
		out[env.ID]++
	}
	return out
}

// requireDelivered waits for the consumer to drain, then checks the drain
// half of I7 that Check leaves to the caller: every event of the test's
// payments is published and the notifications consumer applied it once.
func (pl *pipeline) requireDelivered() {
	t := pl.e.t
	t.Helper()
	require.Eventually(t, func() bool {
		info, err := pl.cons.Info(context.Background())
		return err == nil && info.NumPending == 0 && info.NumAckPending == 0
	}, 20*time.Second, 50*time.Millisecond, "notifications consumer did not drain")
	var events, unpublished, dedup, notified int
	require.NoError(t, pl.e.pool.QueryRow(context.Background(), `
		SELECT count(*),
		       count(*) FILTER (WHERE o.published_at IS NULL),
		       (SELECT count(*) FROM consumer_dedup d JOIN outbox x ON x.id = d.event_id
		        WHERE d.consumer = 'notifications' AND x.aggregate_id = ANY($1)),
		       (SELECT count(*) FROM notifications n WHERE n.payment_id = ANY($1))
		FROM outbox o WHERE o.aggregate_id = ANY($1)`, pl.ids).Scan(&events, &unpublished, &dedup, &notified))
	require.Equal(t, len(pl.ids), events, "one event per settled payment")
	require.Zero(t, unpublished)
	require.Equal(t, events, dedup, "every event applied")
	require.Equal(t, events, notified, "every event applied once")
}

// Every settle path writes exactly one event in the transaction that
// settles the payment; duplicate webhooks and late recovery add none.
func TestEventsOnePerSettledPayment(t *testing.T) {
	t.Parallel()
	e := newEnv(t, day)
	customer, merchant := e.wallet(10_000)
	bg := context.Background()
	var all []payments.Payment

	// Post-RPC: captured.
	lease, ctx := e.lease("ok")
	ok, err := e.svc.Create(ctx, lease, pay(customer, merchant, 100))
	require.NoError(t, err)
	e.requireOneEvent(ok)
	all = append(all, ok)

	// Post-RPC: declined.
	e.psp.decline = true
	lease, ctx = e.lease("declined")
	declined, err := e.svc.Create(ctx, lease, pay(customer, merchant, 100))
	requireCode(t, err, ledger.CodePSPDeclined)
	e.requireOneEvent(declined)
	all = append(all, declined)
	e.psp.decline = false

	// A pending payment has no event; the webhook settles it and writes one;
	// a duplicate webhook and a later recovery pass add none.
	e.psp.chargeFaults = []bool{true}
	lease, ctx = e.lease("webhook")
	byWebhook, err := e.svc.Create(ctx, lease, pay(customer, merchant, 100))
	requireCode(t, err, ledger.CodePSPTimeout)
	require.Empty(t, e.eventsOf(byWebhook.ID))
	succeeded := event(byWebhook, psp.EventChargeSucceeded, psp.StatusCaptured)
	_, err = e.svc.HandleWebhook(bg, succeeded)
	require.NoError(t, err)
	res, err := e.svc.HandleWebhook(bg, succeeded)
	require.NoError(t, err)
	require.Equal(t, payments.WebhookDuplicate, res)
	require.NoError(t, lease.Release(ctx))
	_, err = e.recovery.RunOnce(bg)
	require.NoError(t, err)
	byWebhook = e.payment(byWebhook.ID)
	e.requireOneEvent(byWebhook)
	all = append(all, byWebhook)

	// Recovery settles a timed-out payment and writes its event.
	e.psp.chargeFaults = []bool{true}
	lease, ctx = e.lease("recovered")
	recovered, err := e.svc.Create(ctx, lease, pay(customer, merchant, 100))
	requireCode(t, err, ledger.CodePSPTimeout)
	require.NoError(t, lease.Release(ctx))
	n, err := e.recovery.RunOnce(bg)
	require.NoError(t, err)
	require.Equal(t, 1, n)
	recovered = e.payment(recovered.ID)
	require.Equal(t, payments.StatusSucceeded, recovered.Status)
	e.requireOneEvent(recovered)
	all = append(all, recovered)

	// Recovery fails a payment whose hold expired with no charge.
	e.psp.chargeFaults = []bool{false}
	lease, ctx = e.lease("expired")
	expired, err := e.svc.Create(ctx, lease, pay(customer, merchant, 100))
	requireCode(t, err, ledger.CodePSPTimeout)
	require.NoError(t, lease.Release(ctx))
	e.clock.Advance(day)
	expireTransfer(t, e, expired.TransferID)
	_, err = e.recovery.RunOnce(bg)
	require.NoError(t, err)
	expired = e.payment(expired.ID)
	require.Equal(t, payments.StatusFailed, expired.Status)
	e.requireOneEvent(expired)
	all = append(all, expired)

	// The relay and the notifications consumer deliver each once.
	pl := e.pipeline(all)
	n, err = pl.relay(nil).RunOnce(bg)
	require.NoError(t, err)
	require.Equal(t, len(all), n)
	pl.requireDelivered()
	e.finish()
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

// ROADMAP M5: relay crash between publish and mark → duplicate publish →
// the consumer applies once.
func TestEventsRelayCrashDuplicatePublishAppliedOnce(t *testing.T) {
	t.Parallel()
	e := newEnv(t, day)
	ps := e.succeed(5)
	pl := e.pipeline(ps)
	crashed := e.requireOneEvent(ps[2]).id
	bg := context.Background()

	_, err := pl.relay(&fireOnce{p: faults.RelayCrash, id: crashed.String()}).RunOnce(bg)
	require.ErrorIs(t, err, outbox.ErrCrashed)
	require.False(t, e.eventsOf(ps[2].ID)[0].published, "published but never marked")
	require.Equal(t, 1, pl.published()[crashed])

	// The restarted relay waits out the dead relay's claim, then publishes
	// the event again.
	restarted := pl.relay(nil)
	_, err = restarted.RunOnce(bg)
	require.NoError(t, err)
	require.False(t, e.eventsOf(ps[2].ID)[0].published, "the claim still holds")
	e.clock.Advance(claimTimeout)
	_, err = restarted.RunOnce(bg)
	require.NoError(t, err)

	pl.requireDelivered()
	counts := pl.published()
	require.Equal(t, 2, counts[crashed], "the stream really holds a duplicate")
	require.Len(t, counts, 5)
	var notified int
	require.NoError(t, e.pool.QueryRow(bg, `SELECT count(*) FROM notifications WHERE event_id = $1`, crashed).Scan(&notified))
	require.Equal(t, 1, notified, "the duplicate was applied once")
	e.finish()
}

// toggle fires point p for every id while on.
type toggle struct {
	p  faults.Point
	on atomic.Bool
}

func (f *toggle) Fire(p faults.Point, _ string) bool { return p == f.p && f.on.Load() }

// While the broker is unreachable the events stay in the outbox; when it
// is back they are delivered and applied once.
func TestEventsBrokerOutageDeliveredAfterRecovery(t *testing.T) {
	t.Parallel()
	e := newEnv(t, day)
	ps := e.succeed(5)
	pl := e.pipeline(ps)
	partition := &toggle{p: faults.BrokerPartition}
	partition.on.Store(true)
	r := pl.relay(partition)
	bg := context.Background()

	for range 3 {
		n, err := r.RunOnce(bg)
		require.Error(t, err)
		require.Zero(t, n)
		e.clock.Advance(time.Second)
	}
	require.Empty(t, pl.published(), "nothing reached the broker")
	for _, p := range ps {
		require.False(t, e.requireOneEvent(p).published)
	}

	partition.on.Store(false)
	n, err := r.RunOnce(bg)
	require.NoError(t, err)
	require.Equal(t, 5, n)
	pl.requireDelivered()
	for _, c := range pl.published() {
		require.Equal(t, 1, c)
	}
	e.finish()
}

// TestCheckDetectsI7 breaks the outbox, the dedup table or the
// notifications of real payments inside rolled-back REPEATABLE READ
// transactions, with triggers off, and checks that I7 reports each.
func TestCheckDetectsI7(t *testing.T) {
	t.Parallel()
	e := newEnv(t, day)
	ok := e.succeed(1)[0]
	require.NoError(t, invariants.Check(context.Background(), e.pool))

	const (
		dedup  = `INSERT INTO consumer_dedup SELECT 'notifications', id, now() FROM outbox WHERE aggregate_id = $1`
		notify = `INSERT INTO notifications (event_id, payment_id, merchant_id, kind, message, created_at)
		          SELECT id, aggregate_id, 'm', 'succeeded', 'x', now() FROM outbox WHERE aggregate_id = $1`
	)
	tests := []struct {
		name  string
		steps []string // $1 is the succeeded payment's ID
		inMsg string
	}{
		{"final payment without event", []string{`DELETE FROM outbox WHERE aggregate_id = $1`}, "is succeeded but has no event"},
		{"second event for a payment", []string{`INSERT INTO outbox (id, aggregate_id, type, payload, created_at)
			SELECT gen_random_uuid(), aggregate_id, 'payment.failed', payload, created_at FROM outbox WHERE aggregate_id = $1`},
			"has events payment.failed, payment.succeeded"},
		{"event contradicts status", []string{`UPDATE payments SET status = 'failed' WHERE id = $1`}, "is failed but has events payment.succeeded"},
		{"event about no payment", []string{`INSERT INTO outbox (id, aggregate_id, type, payload, created_at)
			VALUES (gen_random_uuid(), gen_random_uuid(), 'payment.succeeded', '{}', now())`}, "which is not a payment"},
		{"payload disagrees", []string{`UPDATE outbox SET payload = jsonb_set(payload, '{amount}', '999') WHERE aggregate_id = $1`},
			"disagrees with payment"},
		{"applied without event", []string{`INSERT INTO consumer_dedup VALUES ('x', gen_random_uuid(), now())`}, "which is not in the outbox"},
		{"applied twice", []string{dedup, notify, notify}, "was applied 2 times"},
		{"effect without dedup row", []string{notify}, "but no dedup row"},
		{"dedup row without effect", []string{dedup}, "has a dedup row but no notification"},
		{"notification about another payment", []string{dedup, `INSERT INTO notifications (event_id, payment_id, merchant_id, kind, message, created_at)
			SELECT id, gen_random_uuid(), 'm', 'succeeded', 'x', now() FROM outbox WHERE aggregate_id = $1`}, "but the event is about"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			// Not parallel: the subtests corrupt the same rows, and a parallel
			// one would wait on another's uncommitted change, holding a pooled
			// connection for the whole wait.
			bg := context.Background()
			tx, err := e.pool.BeginTx(bg, pgx.TxOptions{IsoLevel: pgx.RepeatableRead})
			require.NoError(t, err)
			defer func() { _ = tx.Rollback(bg) }()
			_, err = tx.Exec(bg, `SET LOCAL session_replication_role = replica`)
			require.NoError(t, err)
			for _, s := range tc.steps {
				var args []any
				if strings.Contains(s, "$1") {
					args = []any{ok.ID}
				}
				_, err = tx.Exec(bg, s, args...)
				require.NoError(t, err, s)
			}
			err = invariants.CheckTx(bg, tx)
			var vs invariants.Violations
			require.ErrorAs(t, err, &vs)
			found := false
			for _, v := range vs {
				found = found || (v.Invariant == "I7" && strings.Contains(v.Detail, tc.inMsg))
			}
			require.True(t, found, "I7 %q not reported: %v", tc.inMsg, err)
		})
	}
	e.finish()
}
