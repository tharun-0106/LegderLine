// Package notifications is the example outbox consumer (ROADMAP M5). For
// each payment event it writes one row to its own notifications table,
// applying every event once through outbox.Apply.
package notifications

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/tharun-0106/LegderLine/internal/clock"
	"github.com/tharun-0106/LegderLine/internal/outbox"
)

// Consumer is the consumer name in consumer_dedup and the JetStream
// durable consumer's name.
const Consumer = "notifications"

// payload is the part of a payment event this consumer reads. Amount is
// int64 minor units, decoded without a float.
type payload struct {
	PaymentID  uuid.UUID `json:"payment_id"`
	MerchantID string    `json:"merchant_id"`
	Amount     int64     `json:"amount"`
	Currency   string    `json:"currency"`
	Status     string    `json:"status"`
}

const sqlInsertNotification = `
INSERT INTO notifications (event_id, payment_id, merchant_id, kind, message, created_at)
VALUES ($1, $2, $3, $4, $5, $6)`

// Handler applies payment events to the notifications table.
type Handler struct {
	db    outbox.Beginner
	clock clock.Clock
	log   *slog.Logger
}

// NewHandler returns a Handler writing to db.
func NewHandler(db outbox.Beginner, clk clock.Clock, log *slog.Logger) *Handler {
	return &Handler{db: db, clock: clk, log: log}
}

// Handle applies env once: a redelivered event is skipped.
func (h *Handler) Handle(ctx context.Context, env outbox.Envelope) error {
	if !strings.HasPrefix(env.Type, "payment.") {
		return fmt.Errorf("%w: notifications does not handle %q", outbox.ErrMalformed, env.Type)
	}
	var p payload
	if err := json.Unmarshal(env.Payload, &p); err != nil || p.PaymentID == uuid.Nil {
		return fmt.Errorf("%w: event %s: bad payment payload", outbox.ErrMalformed, env.ID)
	}
	kind := strings.TrimPrefix(env.Type, "payment.")
	msg := fmt.Sprintf("payment %s of %d %s %s", p.PaymentID, p.Amount, p.Currency, kind)
	applied, err := outbox.Apply(ctx, h.db, h.clock, Consumer, env.ID, func(ctx context.Context, tx pgx.Tx) error {
		_, err := tx.Exec(ctx, sqlInsertNotification, env.ID, p.PaymentID, p.MerchantID, kind, msg, h.clock.Now())
		return err
	})
	if err != nil {
		return err
	}
	h.log.DebugContext(ctx, "notification event handled", "event_id", env.ID, "payment_id", p.PaymentID, "applied", applied)
	return nil
}

// Subscribe creates or updates the durable pull consumer on stream for
// payment events under prefix.
func Subscribe(ctx context.Context, stream jetstream.Stream, prefix string) (jetstream.Consumer, error) {
	c, err := stream.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{
		Durable:       Consumer,
		FilterSubject: prefix + ".payment.*",
		AckPolicy:     jetstream.AckExplicitPolicy,
		DeliverPolicy: jetstream.DeliverAllPolicy,
	})
	if err != nil {
		return nil, fmt.Errorf("notifications: subscribe: %w", err)
	}
	return c, nil
}

// Run consumes payment events from cons until ctx is cancelled.
func (h *Handler) Run(ctx context.Context, cons jetstream.Consumer, opts outbox.ConsumeOptions) {
	outbox.Consume(ctx, cons, h.clock, h.log, opts, h.Handle)
}
