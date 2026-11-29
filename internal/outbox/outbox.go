package outbox

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// Event is one outbox row: a fact about an aggregate, written in the same
// transaction as the change it describes.
type Event struct {
	ID          uuid.UUID
	AggregateID uuid.UUID
	// Type is e.g. "payment.succeeded". The relay publishes the event on
	// "<prefix>.<type>".
	Type      string
	Payload   json.RawMessage
	CreatedAt time.Time
}

// Envelope is the message body the relay publishes. Consumers dedup on ID.
type Envelope struct {
	ID          uuid.UUID       `json:"id"`
	Type        string          `json:"type"`
	AggregateID uuid.UUID       `json:"aggregate_id"`
	CreatedAt   time.Time       `json:"created_at"`
	Payload     json.RawMessage `json:"payload"`
}

const sqlInsertEvent = `
INSERT INTO outbox (id, aggregate_id, type, payload, created_at)
VALUES ($1, $2, $3, $4, $5)`

// Write inserts e in tx, the caller's transaction, so the event commits or
// rolls back with the change it describes.
func Write(ctx context.Context, tx pgx.Tx, e Event) error {
	if e.ID == uuid.Nil || e.AggregateID == uuid.Nil || e.Type == "" {
		return errors.New("outbox: event needs an id, an aggregate id and a type")
	}
	if !json.Valid(e.Payload) {
		return errors.New("outbox: event payload is not valid JSON")
	}
	if _, err := tx.Exec(ctx, sqlInsertEvent, e.ID, e.AggregateID, e.Type, []byte(e.Payload), e.CreatedAt); err != nil {
		return fmt.Errorf("outbox: insert event %s: %w", e.ID, err)
	}
	return nil
}
