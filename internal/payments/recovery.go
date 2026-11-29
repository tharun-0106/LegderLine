package payments

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/tharun-0106/LegderLine/internal/idempotency"
	"github.com/tharun-0106/LegderLine/internal/ledger"
	"github.com/tharun-0106/LegderLine/internal/psp"
)

// KeyStore is what the recovery worker needs from the idempotency store.
type KeyStore interface {
	TakeOver(ctx context.Context, merchantID, key string) (*idempotency.Lease, error)
}

var _ KeyStore = (*idempotency.Store)(nil)

// Pending payments whose request is not running: the key's lease is free
// or expired. leasable is false when the key row is gone, belongs to a
// later use of the key (after cleanup), or is finished; the worker then
// settles without a lease, since no request can resume that payment.
const sqlSelectStalled = `
SELECT p.id, p.merchant_id, p.idempotency_key,
       (k.key IS NOT NULL AND k.created_at <= p.created_at AND k.response_code IS NULL) AS leasable
FROM payments p
LEFT JOIN idempotency_keys k ON k.merchant_id = p.merchant_id AND k.key = p.idempotency_key
WHERE p.status = 'pending'
  AND (k.locked_until IS NULL OR k.locked_until <= $1)
  AND ($3::text IS NULL OR p.merchant_id = $3)
ORDER BY p.updated_at, p.id
LIMIT $2`

// Recovery settles pending payments whose request crashed or timed out
// (DESIGN §4, §8 step 5). For each, it takes over the key's lease, asks
// the PSP for the charge under the payment's key (re-sending the
// idempotent charge if the PSP has none), and settles. It then releases
// the lease without storing a response: a same-key retry renders the
// final payment, so HTTP mapping stays in one place.
type Recovery struct {
	s        *Service
	keys     KeyStore
	interval time.Duration
	batch    int
	log      *slog.Logger
	merchant *string
}

// NewRecovery returns a Recovery that, every interval, recovers stalled
// payments in batches of up to batch until none are left.
func NewRecovery(s *Service, keys KeyStore, interval time.Duration, batch int, log *slog.Logger) (*Recovery, error) {
	if interval <= 0 {
		return nil, errors.New("payments recovery: interval must be positive")
	}
	if batch < 1 {
		return nil, errors.New("payments recovery: batch must be positive")
	}
	return &Recovery{s: s, keys: keys, interval: interval, batch: batch, log: log}, nil
}

// ScopeToMerchant limits r to merchantID's payments. Tests and the chaos
// harness use it to run several PSPs against one database, so that a
// worker never asks one PSP about another's payments.
func (r *Recovery) ScopeToMerchant(merchantID string) *Recovery {
	r.merchant = &merchantID
	return r
}

// Run recovers on every tick until ctx is cancelled. A failed pass is
// logged and retried on the next tick.
func (r *Recovery) Run(ctx context.Context) {
	t := r.s.clock.NewTicker(r.interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C():
			if _, err := r.RunOnce(ctx); err != nil && ctx.Err() == nil {
				r.log.ErrorContext(ctx, "payment recovery failed", "error", err)
			}
		}
	}
}

// RunOnce makes one pass over up to batch stalled payments and returns how
// many it settled. Payments whose PSP outcome is still unknown stay pending
// for the next pass.
func (r *Recovery) RunOnce(ctx context.Context) (int, error) {
	rows, err := r.s.pool.Query(ctx, sqlSelectStalled, r.s.clock.Now(), r.batch, r.merchant)
	if err != nil {
		return 0, errInternal(err, "select stalled payments")
	}
	type stalled struct {
		id            uuid.UUID
		merchant, key string
		leasable      bool
	}
	list, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (stalled, error) {
		var s stalled
		err := row.Scan(&s.id, &s.merchant, &s.key, &s.leasable)
		return s, err
	})
	if err != nil {
		return 0, errInternal(err, "select stalled payments")
	}
	settled := 0
	for _, st := range list {
		if ctx.Err() != nil {
			return settled, ctx.Err()
		}
		ok, err := r.recover(ctx, st.id, st.merchant, st.key, st.leasable)
		if err != nil {
			r.log.ErrorContext(ctx, "recovering payment failed", "payment_id", st.id, "idempotency_key", st.key, "error", err)
			continue
		}
		if ok {
			settled++
		}
	}
	return settled, nil
}

// recover settles one payment; ok is false if it was left pending or a
// live request owns it.
func (r *Recovery) recover(ctx context.Context, id uuid.UUID, merchant, key string, leasable bool) (ok bool, err error) {
	log := r.log.With("payment_id", id, "idempotency_key", key)
	if leasable {
		lease, err := r.keys.TakeOver(ctx, merchant, key)
		if errors.Is(err, idempotency.ErrNotAvailable) {
			log.DebugContext(ctx, "payment's key was taken by a request; skipping")
			return false, nil
		}
		if err != nil {
			return false, err
		}
		defer func() {
			if relErr := lease.Release(context.WithoutCancel(ctx)); relErr != nil && !errors.Is(relErr, idempotency.ErrLeaseLost) {
				log.WarnContext(ctx, "releasing recovered key failed", "error", relErr)
			}
		}()
		// Transitions made on the request's behalf record its key (I4).
		ctx = ledger.WithIdempotencyKey(ctx, merchant, key)
	}

	p, err := r.s.Get(ctx, id)
	if err != nil {
		return false, err
	}
	if p.Status != StatusPending {
		return false, nil // settled meanwhile, e.g. by a webhook
	}
	ch, err := r.s.psp.GetCharge(ctx, p.PSPKey())
	if errors.Is(err, psp.ErrNotFound) {
		hold, holdErr := r.s.holdState(ctx, p)
		switch {
		case holdErr != nil:
			return false, holdErr
		case hold == holdExpired:
			failErr := r.s.failExpired(ctx, p)
			return failErr == nil, failErr
		case hold == holdPastDeadline:
			// A charge now could not be posted; wait for the sweeper.
			log.WarnContext(ctx, "payment hold is past its deadline; waiting for expiry")
			return false, nil
		}
		// Never reached the PSP, or still on its way: the charge is
		// idempotent on the key, so re-sending cannot charge twice.
		log.InfoContext(ctx, "psp has no charge; re-sending it")
		ch, err = r.s.psp.Charge(ctx, psp.ChargeRequest{Key: p.PSPKey(), Amount: p.Amount, Currency: p.Currency})
	}
	if err != nil {
		log.WarnContext(ctx, "psp outcome still unknown; payment left pending", "error", err)
		return false, nil
	}
	p, err = r.s.settle(ctx, p.ID, ch)
	if err != nil {
		return false, err
	}
	log.InfoContext(ctx, "payment recovered", "status", p.Status)
	return p.Status != StatusPending, nil
}

type hold int

const (
	holdActive       hold = iota // pending, before its deadline
	holdPastDeadline             // pending, but no longer postable
	holdExpired                  // expired by the sweeper
)

// holdState reports the state of p's reservation.
func (s *Service) holdState(ctx context.Context, p Payment) (hold, error) {
	var status string
	var expiresAt *time.Time
	if err := s.pool.QueryRow(ctx, sqlTransferHold, p.TransferID).Scan(&status, &expiresAt); err != nil {
		return 0, errInternal(err, "read transfer %s", p.TransferID)
	}
	switch {
	case ledger.Status(status) == ledger.StatusExpired:
		return holdExpired, nil
	case ledger.Status(status) != ledger.StatusPending || expiresAt == nil:
		return 0, errInternal(nil, "pending payment %s has transfer %s in status %s", p.ID, p.TransferID, status)
	case !s.clock.Now().Before(*expiresAt):
		return holdPastDeadline, nil
	}
	return holdActive, nil
}

const sqlTransferHold = `SELECT status, expires_at FROM transfers WHERE id = $1`

// failExpired marks p failed after its hold expired with no charge at the
// PSP. A new charge now could no longer be posted, so none is sent. If a
// delayed original charge still lands, I5 reports it.
func (s *Service) failExpired(ctx context.Context, p Payment) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return errInternal(err, "begin")
	}
	defer func() { _ = tx.Rollback(ctx) }() // no-op after Commit
	p, err = lockPayment(ctx, tx, p.ID)
	if err != nil {
		return err
	}
	if p.Status != StatusPending {
		return nil
	}
	if p, err = s.markSettled(ctx, tx, p, StatusFailed, nil); err != nil {
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		return errInternal(err, "commit")
	}
	s.log.WarnContext(ctx, "payment failed: hold expired with no charge at the psp", "payment_id", p.ID, "transfer_id", p.TransferID)
	return nil
}
