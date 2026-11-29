package outbox

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/tharun-0106/LegderLine/internal/clock"
	"github.com/tharun-0106/LegderLine/internal/faults"
)

// Publisher sends one message to the broker. A nil error means the broker
// stored it; any error means it may or may not have, and the relay
// publishes the event again later.
type Publisher interface {
	Publish(ctx context.Context, subject string, data []byte) error
}

// JetStreamPublisher publishes to NATS JetStream and waits for the stream's
// acknowledgement. It sets no Nats-Msg-Id: delivery is at-least-once and
// consumers dedup on the event ID (DESIGN §6).
type JetStreamPublisher struct {
	js jetstream.JetStream
}

var _ Publisher = (*JetStreamPublisher)(nil)

// NewJetStreamPublisher returns a Publisher on js.
func NewJetStreamPublisher(js jetstream.JetStream) *JetStreamPublisher {
	return &JetStreamPublisher{js: js}
}

// Publish publishes data on subject and waits for the PubAck.
func (p *JetStreamPublisher) Publish(ctx context.Context, subject string, data []byte) error {
	if _, err := p.js.Publish(ctx, subject, data); err != nil {
		return fmt.Errorf("outbox: publish %s: %w", subject, err)
	}
	return nil
}

// EnsureStream creates stream name capturing every subject under prefix,
// or updates it to do so.
func EnsureStream(ctx context.Context, js jetstream.JetStream, name, prefix string) (jetstream.Stream, error) {
	s, err := js.CreateOrUpdateStream(ctx, jetstream.StreamConfig{
		Name:     name,
		Subjects: []string{prefix + ".>"},
		Storage:  jetstream.FileStorage,
	})
	if err != nil {
		return nil, fmt.Errorf("outbox: ensure stream %s: %w", name, err)
	}
	return s, nil
}

// ErrCrashed is returned by a relay whose relay.crash fault fired. Like a
// crashed process, the relay is dead: its claims stay until they run out,
// and a new relay must be started.
var ErrCrashed = errors.New("outbox: relay crashed (injected fault)")

// errBrokerPartition is a publish dropped by the broker.partition fault.
var errBrokerPartition = errors.New("outbox: broker unreachable (injected fault)")

// RelayOptions configure a Relay.
type RelayOptions struct {
	// SubjectPrefix is prepended to an event's type: "<prefix>.<type>".
	SubjectPrefix string
	// Interval is how often Run looks for unpublished events.
	Interval time.Duration
	// Batch is how many events one claim takes.
	Batch int
	// ClaimTimeout is how long a claim lasts. A relay that crashes holds its
	// events this long; then another relay publishes them again.
	ClaimTimeout time.Duration
}

// Relay publishes outbox events to the broker (DESIGN §6). Each pass:
//
//  1. Claim (tx 1): take up to Batch unpublished, unclaimed events with
//     FOR UPDATE SKIP LOCKED, set claimed_until, commit.
//  2. Publish each, in order, with no transaction open.
//  3. Mark each published (its own statement) right after its PubAck.
//
// A crash between 2 and 3 publishes the event again once the claim runs
// out; consumers dedup on the event ID. Several relays may run at once.
type Relay struct {
	pool    *pgxpool.Pool
	pub     Publisher
	clock   clock.Clock
	faults  faults.Injector
	log     *slog.Logger
	opts    RelayOptions
	scope   []uuid.UUID
	crashed atomic.Bool
}

// NewRelay returns a Relay. A nil injector injects no faults.
func NewRelay(pool *pgxpool.Pool, pub Publisher, clk clock.Clock, inj faults.Injector, log *slog.Logger, opts RelayOptions) (*Relay, error) {
	switch {
	case opts.SubjectPrefix == "":
		return nil, errors.New("outbox relay: subject prefix is required")
	case opts.Interval <= 0:
		return nil, errors.New("outbox relay: interval must be positive")
	case opts.Batch < 1:
		return nil, errors.New("outbox relay: batch must be positive")
	case opts.ClaimTimeout <= 0:
		return nil, errors.New("outbox relay: claim timeout must be positive")
	}
	if inj == nil {
		inj = faults.Noop{}
	}
	return &Relay{pool: pool, pub: pub, clock: clk, faults: inj, log: log, opts: opts}, nil
}

// ScopeToAggregates limits r to the events of the given aggregates. Tests
// and the chaos harness use it when several relays share one database, so
// that one never publishes another's events.
func (r *Relay) ScopeToAggregates(ids ...uuid.UUID) *Relay {
	r.scope = append([]uuid.UUID{}, ids...)
	return r
}

// Run publishes on every tick until ctx is cancelled or the relay crashes.
// A failed pass is logged and retried on the next tick.
func (r *Relay) Run(ctx context.Context) {
	t := r.clock.NewTicker(r.opts.Interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C():
			_, err := r.RunOnce(ctx)
			switch {
			case errors.Is(err, ErrCrashed):
				r.log.ErrorContext(ctx, "outbox relay crashed")
				return
			case err != nil && ctx.Err() == nil:
				r.log.WarnContext(ctx, "outbox relay pass failed", "error", err)
			}
		}
	}
}

// RunOnce publishes claimable events, batch by batch, until none are left,
// and returns how many it published and marked. It stops at the first
// publish error.
func (r *Relay) RunOnce(ctx context.Context) (int, error) {
	total := 0
	for {
		if r.crashed.Load() {
			return total, ErrCrashed
		}
		events, until, err := r.claim(ctx)
		if err != nil {
			return total, err
		}
		if len(events) == 0 {
			return total, nil
		}
		n, err := r.publish(ctx, events, until)
		total += n
		if err != nil {
			return total, err
		}
	}
}

// A claimed event's previous claim has run out, or it never had one. The
// row lock is held only by this statement's transaction, never across a
// publish (CLAUDE.md rule 2).
const sqlClaim = `
UPDATE outbox SET claimed_until = $2
WHERE id IN (
    SELECT id FROM outbox
    WHERE published_at IS NULL
      AND (claimed_until IS NULL OR claimed_until <= $1)
      AND ($4::uuid[] IS NULL OR aggregate_id = ANY($4))
    ORDER BY created_at, id
    LIMIT $3
    FOR UPDATE SKIP LOCKED
)
RETURNING id, aggregate_id, type, payload, created_at`

func (r *Relay) claim(ctx context.Context) ([]Event, time.Time, error) {
	now := r.clock.Now()
	// Postgres keeps microseconds; truncate so the release fence matches.
	until := now.Add(r.opts.ClaimTimeout).Truncate(time.Microsecond)
	rows, err := r.pool.Query(ctx, sqlClaim, now, until, r.opts.Batch, r.scope)
	if err != nil {
		return nil, time.Time{}, fmt.Errorf("outbox relay: claim: %w", err)
	}
	events, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (Event, error) {
		var e Event
		var payload []byte
		err := row.Scan(&e.ID, &e.AggregateID, &e.Type, &payload, &e.CreatedAt)
		e.Payload, e.CreatedAt = payload, e.CreatedAt.UTC()
		return e, err
	})
	if err != nil {
		return nil, time.Time{}, fmt.Errorf("outbox relay: claim: %w", err)
	}
	// RETURNING has no order; publish oldest first.
	sort.Slice(events, func(i, j int) bool {
		if !events[i].CreatedAt.Equal(events[j].CreatedAt) {
			return events[i].CreatedAt.Before(events[j].CreatedAt)
		}
		return events[i].ID.String() < events[j].ID.String()
	})
	return events, until, nil
}

const sqlMarkPublished = `UPDATE outbox SET published_at = $2 WHERE id = $1 AND published_at IS NULL`

// Releases this relay's own claims, fenced on its claim expiry, so events it
// could not publish are retried on the next pass rather than after the
// claim runs out.
const sqlReleaseClaims = `
UPDATE outbox SET claimed_until = NULL
WHERE id = ANY($1) AND published_at IS NULL AND claimed_until = $2`

func (r *Relay) publish(ctx context.Context, events []Event, until time.Time) (int, error) {
	for i, e := range events {
		log := r.log.With("event_id", e.ID, "event_type", e.Type, "aggregate_id", e.AggregateID)
		body, err := json.Marshal(Envelope{ID: e.ID, Type: e.Type, AggregateID: e.AggregateID, CreatedAt: e.CreatedAt, Payload: e.Payload})
		if err == nil {
			err = r.send(ctx, r.opts.SubjectPrefix+"."+e.Type, e.ID, body)
		}
		if err != nil {
			r.release(ctx, events[i:], until)
			return i, fmt.Errorf("outbox relay: publish event %s: %w", e.ID, err)
		}
		if r.faults.Fire(faults.RelayCrash, e.ID.String()) {
			// Published but not marked; the in-memory batch is lost.
			r.crashed.Store(true)
			log.WarnContext(ctx, "injected relay crash after publish, before mark")
			return i, ErrCrashed
		}
		tag, err := r.pool.Exec(ctx, sqlMarkPublished, e.ID, r.clock.Now())
		if err != nil {
			// Published but not marked: it is published again later.
			return i, fmt.Errorf("outbox relay: mark event %s published: %w", e.ID, err)
		}
		if tag.RowsAffected() != 1 {
			log.DebugContext(ctx, "event already marked published by another relay")
		}
	}
	return len(events), nil
}

func (r *Relay) send(ctx context.Context, subject string, id uuid.UUID, body []byte) error {
	if r.faults.Fire(faults.BrokerPartition, id.String()) {
		return errBrokerPartition
	}
	return r.pub.Publish(ctx, subject, body)
}

func (r *Relay) release(ctx context.Context, events []Event, until time.Time) {
	ids := make([]uuid.UUID, len(events))
	for i, e := range events {
		ids[i] = e.ID
	}
	if _, err := r.pool.Exec(context.WithoutCancel(ctx), sqlReleaseClaims, ids, until); err != nil {
		r.log.WarnContext(ctx, "releasing outbox claims failed; they run out on their own", "error", err)
	}
}
