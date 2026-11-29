package payments

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/tharun-0106/LegderLine/internal/ledger"
	"github.com/tharun-0106/LegderLine/internal/outbox"
	"github.com/tharun-0106/LegderLine/internal/psp"
)

const sqlSettlePayment = `
UPDATE payments SET status = $2, psp_charge_id = $3, updated_at = $4
WHERE id = $1 AND status = 'pending'`

const sqlTransferStatus = `SELECT status FROM transfers WHERE id = $1`

// settle applies the PSP's definite answer ch to payment id (Post-RPC, and
// the recovery worker). If another path settled it first, the payment is
// returned as it is.
func (s *Service) settle(ctx context.Context, id uuid.UUID, ch psp.Charge) (Payment, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return Payment{}, errInternal(err, "begin")
	}
	defer func() { _ = tx.Rollback(ctx) }() // no-op after Commit

	p, err := lockPayment(ctx, tx, id)
	if err != nil {
		return Payment{}, err
	}
	if p.Status != StatusPending {
		s.checkAgrees(ctx, p, ch)
		return p, nil
	}
	p, err = s.applyOutcome(ctx, tx, p, ch)
	if err != nil {
		return Payment{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		// The commit may or may not have been applied; whoever looks next
		// sees the payment pending or settled, never half of it.
		return Payment{}, errInternal(err, "commit")
	}
	s.logSettled(ctx, p, "post_rpc")
	return p, nil
}

// lockPayment locks payment id's row. It is always taken before the
// ledger's account locks.
func lockPayment(ctx context.Context, tx pgx.Tx, id uuid.UUID) (Payment, error) {
	p, err := scanPayment(tx.QueryRow(ctx, sqlLockPayment, id))
	if errors.Is(err, pgx.ErrNoRows) {
		return Payment{}, ledger.NewError(ledger.CodeNotFound, "payment %s not found", id)
	}
	if err != nil {
		return Payment{}, errInternal(err, "lock payment %s", id)
	}
	return p, nil
}

// applyOutcome moves locked pending payment p forward by the PSP's answer
// ch, posting or voiding its transfer in tx.
func (s *Service) applyOutcome(ctx context.Context, tx pgx.Tx, p Payment, ch psp.Charge) (Payment, error) {
	if ch.Key != p.PSPKey() || ch.Amount != p.Amount || ch.Currency != p.Currency {
		return Payment{}, errInternal(nil, "psp charge %s (%s, %d %s) does not match payment %s (%d %s)",
			ch.ID, ch.Key, ch.Amount, ch.Currency, p.ID, p.Amount, p.Currency)
	}
	to := StatusSucceeded
	var err error
	switch ch.Status {
	case psp.StatusCaptured:
		_, err = s.ledger.PostPendingTx(ctx, tx, p.TransferID, 0)
	case psp.StatusDeclined:
		to = StatusFailed
		_, err = s.ledger.VoidPendingTx(ctx, tx, p.TransferID)
	default:
		return Payment{}, errInternal(nil, "psp charge %s has status %q", ch.ID, ch.Status)
	}
	if ledger.CodeOf(err) == ledger.CodeInvalidTransition {
		// Only the sweeper moves a payment's transfer outside this path:
		// the hold expired first.
		err = s.afterExpiredHold(ctx, tx, p, to)
	}
	if err != nil {
		return Payment{}, err
	}
	chargeID := ch.ID
	return s.markSettled(ctx, tx, p, to, &chargeID)
}

// afterExpiredHold handles a transfer that left pending without this path.
// A decline is fine: the expiry released the funds. A capture cannot be
// posted any more; it is an error that I5 reports (refunds are out of
// scope).
func (s *Service) afterExpiredHold(ctx context.Context, tx pgx.Tx, p Payment, to Status) error {
	var status string
	if err := tx.QueryRow(ctx, sqlTransferStatus, p.TransferID).Scan(&status); err != nil {
		return errInternal(err, "read transfer %s", p.TransferID)
	}
	if ledger.Status(status) != ledger.StatusExpired {
		return errInternal(nil, "pending payment %s has transfer %s in status %s", p.ID, p.TransferID, status)
	}
	if to == StatusFailed {
		return nil
	}
	s.log.ErrorContext(ctx, "psp captured a charge after the payment's hold expired; it cannot be posted",
		"payment_id", p.ID, "transfer_id", p.TransferID)
	return errInternal(nil, "payment %s: charge captured after the hold expired", p.ID)
}

// markSettled moves locked payment p from pending to to.
func (s *Service) markSettled(ctx context.Context, tx pgx.Tx, p Payment, to Status, chargeID *string) (Payment, error) {
	now := s.clock.Now()
	tag, err := tx.Exec(ctx, sqlSettlePayment, p.ID, string(to), chargeID, now)
	if err != nil {
		return Payment{}, errInternal(err, "update payment %s", p.ID)
	}
	if tag.RowsAffected() != 1 {
		// The row is locked and was pending: this cannot happen.
		return Payment{}, errInternal(nil, "update payment %s: %d rows affected", p.ID, tag.RowsAffected())
	}
	p.Status, p.PSPChargeID, p.UpdatedAt = to, chargeID, now.UTC()
	if err := writeSettledEvent(ctx, tx, p); err != nil {
		return Payment{}, errInternal(err, "write event for payment %s", p.ID)
	}
	return p, nil
}

// Event types the payment service writes to the outbox: one per payment,
// when it reaches a final state.
const (
	EventSucceeded = "payment." + string(StatusSucceeded)
	EventFailed    = "payment." + string(StatusFailed)
)

// EventPayload is the payload of a payment event. Amount is int64 minor
// units, so it is an integer in JSON and never passes through a float.
type EventPayload struct {
	PaymentID   uuid.UUID `json:"payment_id"`
	MerchantID  string    `json:"merchant_id"`
	Amount      int64     `json:"amount"`
	Currency    string    `json:"currency"`
	Status      Status    `json:"status"`
	PSPChargeID *string   `json:"psp_charge_id"`
}

// writeSettledEvent records settled payment p's event in tx, the
// transaction that settled it (DESIGN §6 step 4).
func writeSettledEvent(ctx context.Context, tx pgx.Tx, p Payment) error {
	payload, err := json.Marshal(EventPayload{
		PaymentID: p.ID, MerchantID: p.MerchantID, Amount: p.Amount,
		Currency: p.Currency, Status: p.Status, PSPChargeID: p.PSPChargeID,
	})
	if err != nil {
		return err
	}
	return outbox.Write(ctx, tx, outbox.Event{
		ID: uuid.New(), AggregateID: p.ID, Type: "payment." + string(p.Status),
		Payload: payload, CreatedAt: p.UpdatedAt,
	})
}

// checkAgrees logs a PSP answer that contradicts an already final payment.
// The final state is kept: states only move forward.
func (s *Service) checkAgrees(ctx context.Context, p Payment, ch psp.Charge) {
	want := StatusSucceeded
	if ch.Status == psp.StatusDeclined {
		want = StatusFailed
	}
	if p.Status != want {
		s.log.ErrorContext(ctx, "psp outcome contradicts settled payment", "payment_id", p.ID,
			"status", p.Status, "psp_status", ch.Status, "psp_charge_id", ch.ID)
	}
}

func (s *Service) logSettled(ctx context.Context, p Payment, by string) {
	s.log.InfoContext(ctx, "payment settled", "payment_id", p.ID, "transfer_id", p.TransferID,
		"idempotency_key", p.IdempotencyKey, "status", p.Status, "by", by)
}
