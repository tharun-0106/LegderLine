package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"time"

	"github.com/google/uuid"

	"github.com/tharun-0106/LegderLine/internal/idempotency"
	"github.com/tharun-0106/LegderLine/internal/ledger"
	"github.com/tharun-0106/LegderLine/internal/payments"
	"github.com/tharun-0106/LegderLine/internal/psp"
)

// PaymentService is what the HTTP API needs from the payment service.
type PaymentService interface {
	Create(ctx context.Context, lease payments.Lease, n payments.NewPayment) (payments.Payment, error)
	Get(ctx context.Context, id uuid.UUID) (payments.Payment, error)
	HandleWebhook(ctx context.Context, ev psp.Event) (payments.WebhookResult, error)
}

var _ PaymentService = (*payments.Service)(nil)

type createPaymentRequest struct {
	Amount        int64     `json:"amount"`
	Currency      string    `json:"currency"`
	DebitAccount  uuid.UUID `json:"debit_account"`
	CreditAccount uuid.UUID `json:"credit_account"`
}

type paymentJSON struct {
	ID            uuid.UUID `json:"id"`
	Status        string    `json:"status"`
	Amount        int64     `json:"amount"`
	Currency      string    `json:"currency"`
	DebitAccount  uuid.UUID `json:"debit_account"`
	CreditAccount uuid.UUID `json:"credit_account"`
	// TransferID is the pending transfer that reserves the amount; it is
	// posted on success and voided on failure.
	TransferID uuid.UUID `json:"transfer_id"`
	// PSPChargeID is null until the PSP outcome is known.
	PSPChargeID *string   `json:"psp_charge_id"`
	CreatedAt   time.Time `json:"created_at"`
	UpdatedAt   time.Time `json:"updated_at"`
}

type webhookResponse struct {
	Result payments.WebhookResult `json:"result"`
}

func toPaymentJSON(p payments.Payment) paymentJSON {
	return paymentJSON{
		ID: p.ID, Status: string(p.Status), Amount: p.Amount, Currency: p.Currency,
		DebitAccount: p.DebitAccount, CreditAccount: p.CreditAccount, TransferID: p.TransferID,
		PSPChargeID: p.PSPChargeID, CreatedAt: p.CreatedAt, UpdatedAt: p.UpdatedAt,
	}
}

// POST /v1/payments. 201 with the payment once the PSP captured it;
// 402 psp_declined (definite) or 504 psp_timeout (indeterminate: retry
// with the same Idempotency-Key, which resumes the payment).
func (a *api) createPayment(w http.ResponseWriter, r *http.Request) {
	var req createPaymentRequest
	if err := decodeJSON(w, r, &req); err != nil {
		a.writeError(w, r, err)
		return
	}
	lease, ok := idempotency.LeaseFrom(r.Context())
	if !ok {
		a.writeError(w, r, errors.New("payment request without an idempotency lease"))
		return
	}
	p, err := a.payments.Create(r.Context(), lease, payments.NewPayment{
		Amount: req.Amount, Currency: req.Currency, DebitAccount: req.DebitAccount, CreditAccount: req.CreditAccount,
	})
	if errors.Is(err, payments.ErrCrashed) {
		// An injected crash (DESIGN §4): drop the connection without an
		// answer. The panic unwinds past the idempotency middleware, so,
		// as after a real crash, the lease is neither completed nor
		// released and the recovery worker takes over once it runs out.
		panic(http.ErrAbortHandler)
	}
	if err != nil {
		a.writeError(w, r, err, "payment_id", p.ID, "idempotency_key", lease.Key())
		return
	}
	writeJSON(w, http.StatusCreated, toPaymentJSON(p))
}

// GET /v1/payments/{id}
func (a *api) getPayment(w http.ResponseWriter, r *http.Request) {
	id, err := pathUUID(r, "id")
	if err != nil {
		a.writeError(w, r, err)
		return
	}
	p, err := a.payments.Get(r.Context(), id)
	if err != nil {
		a.writeError(w, r, err, "payment_id", id)
		return
	}
	writeJSON(w, http.StatusOK, toPaymentJSON(p))
}

// POST /v1/webhooks/psp. 200 with what the event did; a duplicate, stale
// or contradicting event is a 200 too, so the PSP stops redelivering it.
func (a *api) pspWebhook(w http.ResponseWriter, r *http.Request) {
	// Unknown fields are allowed: a PSP adds fields to its events.
	var ev psp.Event
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBodyBytes))
	if err := dec.Decode(&ev); err != nil {
		a.writeError(w, r, jsonError(err))
		return
	}
	if err := dec.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		a.writeError(w, r, ledger.NewError(ledger.CodeValidationFailed, "body must contain a single JSON object"))
		return
	}
	res, err := a.payments.HandleWebhook(r.Context(), ev)
	if err != nil {
		a.writeError(w, r, err, "psp_event_id", ev.ID)
		return
	}
	writeJSON(w, http.StatusOK, webhookResponse{Result: res})
}
