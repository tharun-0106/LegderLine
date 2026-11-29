package payments

import (
	"context"

	"github.com/google/uuid"

	"github.com/tharun-0106/LegderLine/internal/ledger"
	"github.com/tharun-0106/LegderLine/internal/psp"
)

// WebhookResult says what a webhook did.
type WebhookResult string

// Webhook results.
const (
	// WebhookApplied: the event settled the payment.
	WebhookApplied WebhookResult = "applied"
	// WebhookIgnored: the event was recorded but changed nothing, because it
	// carries no outcome (charge.pending) or the payment was already final.
	WebhookIgnored WebhookResult = "ignored"
	// WebhookDuplicate: the event was seen before.
	WebhookDuplicate WebhookResult = "duplicate"
)

// The dedup row commits with the change the event caused, so an event is
// applied at most once.
const sqlInsertEvent = `
INSERT INTO psp_events (psp_event_id, payment_id, type, received_at)
VALUES ($1, $2, $3, $4)
ON CONFLICT (psp_event_id) DO NOTHING`

// HandleWebhook applies a PSP event. Events only move a payment forward:
// a stale or contradicting event is recorded and ignored. Duplicates are
// dropped on the event ID.
func (s *Service) HandleWebhook(ctx context.Context, ev psp.Event) (WebhookResult, error) {
	id, err := validateEvent(ev)
	if err != nil {
		return "", err
	}
	log := s.log.With("payment_id", id, "psp_event_id", ev.ID, "event_type", ev.Type)

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return "", errInternal(err, "begin")
	}
	defer func() { _ = tx.Rollback(ctx) }() // no-op after Commit

	// Lock the payment first: concurrent deliveries of one event then
	// serialise, and the second sees the first's dedup row.
	p, err := lockPayment(ctx, tx, id)
	if err != nil {
		return "", err
	}
	tag, err := tx.Exec(ctx, sqlInsertEvent, ev.ID, id, string(ev.Type), s.clock.Now())
	if err != nil {
		return "", errInternal(err, "insert psp event")
	}
	if tag.RowsAffected() == 0 {
		log.InfoContext(ctx, "duplicate webhook dropped")
		return WebhookDuplicate, nil
	}

	result := WebhookIgnored
	switch {
	case ev.Type == psp.EventChargePending:
		log.DebugContext(ctx, "webhook carries no outcome")
	case p.Status != StatusPending:
		s.checkAgrees(ctx, p, ev.Charge)
		log.InfoContext(ctx, "webhook for settled payment ignored", "status", p.Status)
	default:
		if p, err = s.applyOutcome(ctx, tx, p, ev.Charge); err != nil {
			return "", err
		}
		result = WebhookApplied
	}
	if err := tx.Commit(ctx); err != nil {
		return "", errInternal(err, "commit")
	}
	if result == WebhookApplied {
		s.logSettled(ctx, p, "webhook")
	}
	return result, nil
}

func validateEvent(ev psp.Event) (uuid.UUID, error) {
	bad := func(format string, args ...any) (uuid.UUID, error) {
		return uuid.Nil, ledger.NewError(ledger.CodeValidationFailed, format, args...)
	}
	if ev.ID == "" {
		return bad("event id is required")
	}
	id, err := uuid.Parse(ev.Charge.Key)
	if err != nil {
		return bad("charge.key must be a payment id")
	}
	switch {
	case ev.Type == psp.EventChargePending:
	case ev.Type == psp.EventChargeSucceeded && ev.Charge.Status == psp.StatusCaptured:
	case ev.Type == psp.EventChargeFailed && ev.Charge.Status == psp.StatusDeclined:
	default:
		return bad("event type %q does not match charge status %q", ev.Type, ev.Charge.Status)
	}
	if ev.Charge.ID == "" {
		return bad("charge.id is required")
	}
	return id, nil
}
