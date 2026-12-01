package outbox

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/tharun-0106/LegderLine/internal/clock"
)

// Beginner starts a transaction in the consumer's own database.
type Beginner interface {
	Begin(ctx context.Context) (pgx.Tx, error)
}

// The dedup row commits with the event's effect, so a redelivered or
// concurrently delivered event finds it and is skipped. A concurrent
// duplicate waits on the primary key until the first commits or rolls back.
const sqlInsertDedup = `
INSERT INTO consumer_dedup (consumer, event_id, applied_at)
VALUES ($1, $2, $3)
ON CONFLICT (consumer, event_id) DO NOTHING`

// Apply applies event eventID for consumer at most once: in one
// transaction it records the event in consumer_dedup and runs fn, the
// event's effect. applied is false if consumer had already applied the
// event, in which case fn does not run. If fn or the commit fails, nothing
// is recorded and a redelivery applies the event again.
func Apply(ctx context.Context, db Beginner, clk clock.Clock, consumer string, eventID uuid.UUID,
	fn func(ctx context.Context, tx pgx.Tx) error,
) (applied bool, err error) {
	tx, err := db.Begin(ctx)
	if err != nil {
		return false, fmt.Errorf("outbox consumer %s: begin: %w", consumer, err)
	}
	defer func() { _ = tx.Rollback(ctx) }() // no-op after Commit

	tag, err := tx.Exec(ctx, sqlInsertDedup, consumer, eventID, clk.Now())
	if err != nil {
		return false, fmt.Errorf("outbox consumer %s: record event %s: %w", consumer, eventID, err)
	}
	if tag.RowsAffected() == 0 {
		return false, nil
	}
	if err := fn(ctx, tx); err != nil {
		return false, fmt.Errorf("outbox consumer %s: apply event %s: %w", consumer, eventID, err)
	}
	if err := tx.Commit(ctx); err != nil {
		return false, fmt.Errorf("outbox consumer %s: commit event %s: %w", consumer, eventID, err)
	}
	return true, nil
}

// ErrMalformed marks an event a handler can never apply. Consume
// terminates its message instead of redelivering it.
var ErrMalformed = errors.New("outbox: malformed event")

// ConsumeOptions configure Consume.
type ConsumeOptions struct {
	// Batch is how many messages one pull fetches (default 64).
	Batch int
	// MaxWait bounds one pull (default 1s). The broker expires the pull;
	// Consume notices a cancelled ctx at the end of a pull, so stopping
	// takes up to MaxWait (plus the client's 1s grace for the expiry).
	MaxWait time.Duration
	// RetryDelay is how long to wait after a failed pull (default 1s).
	RetryDelay time.Duration
}

// Consume pulls messages from cons until ctx is cancelled and passes each
// decoded envelope to handle. A message is acked once handle returns nil,
// nak'ed (redelivered) on an error, and terminated if it is malformed. The
// broker delivers at least once, so handle must be idempotent; Apply makes
// it so.
func Consume(ctx context.Context, cons jetstream.Consumer, clk clock.Clock, log *slog.Logger, opts ConsumeOptions,
	handle func(ctx context.Context, env Envelope) error,
) {
	if opts.Batch < 1 {
		opts.Batch = 64
	}
	if opts.MaxWait <= 0 {
		opts.MaxWait = time.Second
	}
	if opts.RetryDelay <= 0 {
		opts.RetryDelay = time.Second
	}
	for ctx.Err() == nil {
		if err := fetch(ctx, cons, log, opts, handle); err != nil && ctx.Err() == nil {
			log.WarnContext(ctx, "outbox consumer pull failed", "error", err)
			select {
			case <-ctx.Done():
			case <-clk.After(opts.RetryDelay):
			}
		}
	}
}

func fetch(ctx context.Context, cons jetstream.Consumer, log *slog.Logger, opts ConsumeOptions,
	handle func(ctx context.Context, env Envelope) error,
) error {
	// The pull's lifetime is left to the broker (FetchMaxWait), not to a
	// client-side context deadline: a client that gives up on its own can
	// drop a message the broker delivered just before, leaving it unacked
	// until AckWait (30s by default) runs out and it is redelivered.
	batch, err := cons.Fetch(opts.Batch, jetstream.FetchMaxWait(opts.MaxWait))
	if err != nil {
		return err
	}
	for msg := range batch.Messages() {
		handleMsg(ctx, msg, log, handle)
	}
	err = batch.Error()
	if err == nil || errors.Is(err, nats.ErrTimeout) {
		return nil // the pull expired
	}
	return err
}

func handleMsg(ctx context.Context, msg jetstream.Msg, log *slog.Logger, handle func(ctx context.Context, env Envelope) error) {
	var env Envelope
	err := json.Unmarshal(msg.Data(), &env)
	if err == nil && env.ID == uuid.Nil {
		err = errors.New("event id is missing")
	}
	if err == nil {
		err = handle(ctx, env)
		log = log.With("event_id", env.ID, "event_type", env.Type)
	} else {
		err = fmt.Errorf("%w: %w", ErrMalformed, err)
	}
	var ackErr error
	switch {
	case err == nil:
		ackErr = msg.Ack()
	case errors.Is(err, ErrMalformed):
		log.ErrorContext(ctx, "dropping malformed event", "subject", msg.Subject(), "error", err)
		ackErr = msg.Term()
	default:
		log.WarnContext(ctx, "applying event failed; it will be redelivered", "error", err)
		ackErr = msg.Nak()
	}
	if ackErr != nil {
		// A lost ack means a redelivery, which the dedup absorbs.
		log.WarnContext(ctx, "acknowledging event failed", "error", ackErr)
	}
}
