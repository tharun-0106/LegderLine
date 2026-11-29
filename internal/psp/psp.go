package psp

import (
	"context"
	"errors"
	"fmt"
)

// Status is a charge's state at the PSP.
type Status string

// Charge statuses. A charge is final once created: the mock PSP captures or
// declines at once.
const (
	StatusCaptured Status = "captured"
	StatusDeclined Status = "declined"
)

// Charge is a charge as the PSP reports it. All amounts are int64 minor
// units.
type Charge struct {
	ID       string `json:"id"`
	Key      string `json:"key"`
	Amount   int64  `json:"amount"`
	Currency string `json:"currency"`
	Status   Status `json:"status"`
}

// ChargeRequest asks the PSP to charge Amount. Key makes the request
// idempotent: the PSP returns the original charge for a key it has seen.
type ChargeRequest struct {
	Key      string `json:"key"`
	Amount   int64  `json:"amount"`
	Currency string `json:"currency"`
}

// EventType is the type of a webhook event.
type EventType string

// Webhook event types. charge.pending carries no outcome; a webhook handler
// that only moves forward ignores it.
const (
	EventChargePending   EventType = "charge.pending"
	EventChargeSucceeded EventType = "charge.succeeded"
	EventChargeFailed    EventType = "charge.failed"
)

// Event is a webhook body. ID is unique per event and is sent again on a
// redelivery.
type Event struct {
	ID     string    `json:"id"`
	Type   EventType `json:"type"`
	Charge Charge    `json:"charge"`
}

// EventID returns the ID the PSP gives the event of type typ for chargeID.
// It is deterministic, so a redelivered event keeps its ID.
func EventID(chargeID string, typ EventType) string {
	return "evt_" + chargeID + "_" + string(typ)
}

// Client is what the payment service needs from a PSP.
//
// Charge returns a charge whose Status is captured or declined; both are
// definite. Any error is indeterminate (*IndeterminateError): the charge
// may or may not exist, and the caller must find out with the same key.
//
// GetCharge returns ErrNotFound if the PSP has no charge for key, which is
// definite only for that moment: a delayed Charge with the key may still
// arrive. Other errors are indeterminate.
type Client interface {
	Charge(ctx context.Context, req ChargeRequest) (Charge, error)
	GetCharge(ctx context.Context, key string) (Charge, error)
}

// ErrNotFound means the PSP has no charge for the key.
var ErrNotFound = errors.New("psp: charge not found")

// IndeterminateError is a PSP call whose outcome is unknown: a timeout, a
// transport error, a 5xx or an unexpected response. Never treat it as a
// decline.
type IndeterminateError struct {
	Op  string
	Err error
}

func (e *IndeterminateError) Error() string {
	return fmt.Sprintf("psp: %s: outcome unknown: %v", e.Op, e.Err)
}

func (e *IndeterminateError) Unwrap() error { return e.Err }
