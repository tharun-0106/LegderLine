package payments

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/tharun-0106/LegderLine/internal/clock"
	"github.com/tharun-0106/LegderLine/internal/faults"
	"github.com/tharun-0106/LegderLine/internal/idempotency"
	"github.com/tharun-0106/LegderLine/internal/ledger"
	"github.com/tharun-0106/LegderLine/internal/psp"
)

// Status is a payment's state. It moves forward once: pending → succeeded
// or pending → failed.
type Status string

// Payment statuses.
const (
	// StatusPending: funds are reserved; the PSP outcome is not known yet.
	StatusPending Status = "pending"
	// StatusSucceeded: the PSP captured the charge; the transfer is posted.
	StatusSucceeded Status = "succeeded"
	// StatusFailed: the PSP declined (the transfer is voided), or the hold
	// expired with no charge at the PSP (the transfer is expired).
	StatusFailed Status = "failed"
)

// PointPendingCreated is the recovery point after Pre-RPC: the payment and
// its pending transfer exist (DESIGN §8 step 3).
const PointPendingCreated idempotency.RecoveryPoint = "pending_created"

// Payment is a payment and the accounts of its transfer. Amounts are int64
// minor units.
type Payment struct {
	ID             uuid.UUID
	MerchantID     string
	IdempotencyKey string
	Amount         int64
	Currency       string
	Status         Status
	// PSPChargeID is set once the PSP outcome is known.
	PSPChargeID   *string
	TransferID    uuid.UUID
	DebitAccount  uuid.UUID
	CreditAccount uuid.UUID
	CreatedAt     time.Time
	UpdatedAt     time.Time
}

// PSPKey is the key the payment is charged under at the PSP: the payment
// ID, which is unique forever.
func (p Payment) PSPKey() string { return p.ID.String() }

// NewPayment is the input to Create.
type NewPayment struct {
	Amount        int64
	Currency      string
	DebitAccount  uuid.UUID
	CreditAccount uuid.UUID
}

// Ledger is what the service needs from the ledger: writes inside its own
// transactions, so that a payment row and its transfer change together.
type Ledger interface {
	CreateTransferTx(ctx context.Context, tx pgx.Tx, n ledger.NewTransfer) (ledger.Transfer, bool, error)
	PostPendingTx(ctx context.Context, tx pgx.Tx, id uuid.UUID, amount int64) (ledger.Transfer, error)
	VoidPendingTx(ctx context.Context, tx pgx.Tx, id uuid.UUID) (ledger.Transfer, error)
}

var _ Ledger = (*ledger.Ledger)(nil)

// Lease is the idempotency lease the payment request runs under.
type Lease interface {
	MerchantID() string
	Key() string
	RecoveryPoint() idempotency.RecoveryPoint
	SetRecoveryPointTx(ctx context.Context, tx pgx.Tx, p idempotency.RecoveryPoint) error
}

var _ Lease = (*idempotency.Lease)(nil)

// Options configure a Service.
type Options struct {
	// HoldTimeout is how long a payment's pending transfer reserves funds.
	// It must be far longer than the PSP outcome takes to resolve.
	HoldTimeout time.Duration
	// Faults decides the api.crash.* faults (DESIGN §4); nil injects none.
	Faults faults.Injector
	// NewPaymentID returns the ID of a payment created under merchantID's
	// key; nil uses a random UUID. The chaos harness derives IDs from its
	// seed, so that PSP faults, which the mock decides by payment ID, follow
	// the seed.
	NewPaymentID func(merchantID, key string) uuid.UUID
}

// ErrCrashed is returned by Create when an api.crash.* fault fired. Like a
// process crash at that line, nothing more runs for the request: the
// handler must drop the connection without answering, so the idempotency
// lease stays held until it runs out and the recovery worker takes over.
var ErrCrashed = errors.New("payments: request crashed (injected fault)")

// Service runs payments. It is safe for concurrent use.
type Service struct {
	pool   *pgxpool.Pool
	ledger Ledger
	psp    psp.Client
	clock  clock.Clock
	log    *slog.Logger
	hold   int64 // seconds
	faults faults.Injector
	newID  func(merchantID, key string) uuid.UUID
}

// New returns a Service.
func New(pool *pgxpool.Pool, l Ledger, client psp.Client, clk clock.Clock, log *slog.Logger, opts Options) (*Service, error) {
	secs := int64(opts.HoldTimeout / time.Second)
	if opts.HoldTimeout%time.Second != 0 || secs < 1 || secs > ledger.MaxTimeoutSeconds {
		return nil, fmt.Errorf("payments: hold timeout must be whole seconds between 1s and %ds, got %s",
			ledger.MaxTimeoutSeconds, opts.HoldTimeout)
	}
	s := &Service{pool: pool, ledger: l, psp: client, clock: clk, log: log, hold: secs,
		faults: opts.Faults, newID: opts.NewPaymentID}
	if s.faults == nil {
		s.faults = faults.Noop{}
	}
	if s.newID == nil {
		s.newID = func(string, string) uuid.UUID { return uuid.New() }
	}
	return s, nil
}

const paymentColumns = `p.id, p.merchant_id, p.idempotency_key, p.amount, p.currency, p.status,
	p.psp_charge_id, p.pending_transfer_id, t.debit_account, t.credit_account, p.created_at, p.updated_at`

const sqlSelectPayment = `
SELECT ` + paymentColumns + `
FROM payments p JOIN transfers t ON t.id = p.pending_transfer_id
WHERE p.id = $1`

// FOR UPDATE OF p locks only the payment row. Locking the transfer row
// here, before the ledger takes the account locks, could deadlock with the
// sweeper, which locks accounts and then updates the transfer.
const sqlLockPayment = sqlSelectPayment + ` FOR UPDATE OF p`

// Newest first: a key may be reused after cleanup, and within one key's
// lifetime it creates at most one payment.
const sqlSelectPaymentByKey = `
SELECT ` + paymentColumns + `
FROM payments p JOIN transfers t ON t.id = p.pending_transfer_id
WHERE p.merchant_id = $1 AND p.idempotency_key = $2
ORDER BY p.created_at DESC
LIMIT 1`

const sqlInsertPayment = `
INSERT INTO payments (id, merchant_id, idempotency_key, amount, currency, status,
                      pending_transfer_id, created_at, updated_at)
VALUES ($1, $2, $3, $4, $5, 'pending', $6, $7, $7)`

// Create runs a payment under lease (DESIGN §6):
//
//  1. Pre-RPC (tx 1): create the payment and a pending transfer reserving
//     the amount, and record PointPendingCreated, in one transaction.
//  2. RPC (no transaction): charge the PSP under the payment's key.
//  3. Post-RPC (tx 2): captured → post the transfer; declined → void it;
//     indeterminate → leave it pending for the webhook or recovery worker.
//
// A lease at PointPendingCreated resumes the existing payment from step 2,
// or returns it if it has been settled meanwhile. Create returns the
// payment with a nil error if it succeeded; a pending payment with a
// psp_timeout error (indeterminate: retry with the same key); a failed one
// with psp_declined (definite).
func (s *Service) Create(ctx context.Context, lease Lease, n NewPayment) (Payment, error) {
	log := s.log.With("idempotency_key", lease.Key())
	var p Payment
	var err error
	switch pt := lease.RecoveryPoint(); pt {
	case idempotency.PointStarted:
		p, err = s.preRPC(ctx, lease, n)
		if err == nil && s.faults.Fire(faults.APICrashPreRPC, lease.Key()) {
			log.WarnContext(ctx, "injected crash after pre-rpc", "payment_id", p.ID)
			return Payment{}, ErrCrashed
		}
	case PointPendingCreated:
		p, err = s.byKey(ctx, lease.MerchantID(), lease.Key())
		if err == nil {
			log.InfoContext(ctx, "resuming payment", "payment_id", p.ID, "status", p.Status)
		}
	default:
		err = errInternal(nil, "unexpected recovery point %q", pt)
	}
	if err != nil {
		if ledger.CodeOf(err) == ledger.CodeInternal {
			log.ErrorContext(ctx, "payment pre-rpc failed", "error", err)
		}
		return Payment{}, err
	}
	if p.Status == StatusPending {
		// The PSP call and Post-RPC finish even if the client goes away;
		// the PSP client's timeout bounds them.
		p, err = s.chargeAndSettle(context.WithoutCancel(ctx), p, lease.Key())
		if err != nil {
			return p, err
		}
	}
	return p, outcomeError(p)
}

// Get returns payment id.
func (s *Service) Get(ctx context.Context, id uuid.UUID) (Payment, error) {
	p, err := scanPayment(s.pool.QueryRow(ctx, sqlSelectPayment, id))
	if errors.Is(err, pgx.ErrNoRows) {
		return Payment{}, ledger.NewError(ledger.CodeNotFound, "payment %s not found", id)
	}
	if err != nil {
		return Payment{}, errInternal(err, "get payment %s", id)
	}
	return p, nil
}

func (s *Service) preRPC(ctx context.Context, lease Lease, n NewPayment) (Payment, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return Payment{}, errInternal(err, "begin")
	}
	defer func() { _ = tx.Rollback(ctx) }() // no-op after Commit

	paymentID, transferID := s.newID(lease.MerchantID(), lease.Key()), uuid.New()
	tr, _, err := s.ledger.CreateTransferTx(ctx, tx, ledger.NewTransfer{
		ID: transferID, DebitAccount: n.DebitAccount, CreditAccount: n.CreditAccount,
		Amount: n.Amount, Currency: n.Currency, Pending: true, TimeoutSeconds: s.hold,
	})
	if err != nil {
		return Payment{}, err
	}
	now := s.clock.Now()
	if _, err := tx.Exec(ctx, sqlInsertPayment, paymentID, lease.MerchantID(), lease.Key(),
		n.Amount, n.Currency, transferID, now); err != nil {
		return Payment{}, errInternal(err, "insert payment")
	}
	if err := lease.SetRecoveryPointTx(ctx, tx, PointPendingCreated); err != nil {
		return Payment{}, errInternal(err, "set recovery point")
	}
	if err := tx.Commit(ctx); err != nil {
		// The commit may or may not have been applied: indeterminate. A
		// retry with the same key finds out from the recovery point.
		return Payment{}, errInternal(err, "commit")
	}
	s.log.InfoContext(ctx, "payment created", "payment_id", paymentID, "transfer_id", transferID,
		"idempotency_key", lease.Key(), "amount", n.Amount, "currency", n.Currency)
	return Payment{
		ID: paymentID, MerchantID: lease.MerchantID(), IdempotencyKey: lease.Key(),
		Amount: n.Amount, Currency: n.Currency, Status: StatusPending,
		TransferID: transferID, DebitAccount: tr.DebitAccount, CreditAccount: tr.CreditAccount,
		CreatedAt: now.UTC(), UpdatedAt: now.UTC(),
	}, nil
}

func (s *Service) byKey(ctx context.Context, merchantID, key string) (Payment, error) {
	p, err := scanPayment(s.pool.QueryRow(ctx, sqlSelectPaymentByKey, merchantID, key))
	if errors.Is(err, pgx.ErrNoRows) {
		return Payment{}, errInternal(nil, "recovery point %s but no payment for the key", PointPendingCreated)
	}
	if err != nil {
		return Payment{}, errInternal(err, "get payment by key")
	}
	return p, nil
}

// chargeAndSettle is RPC + Post-RPC. An indeterminate PSP answer leaves the
// payment pending and is not an error here. requestKey is the key of the
// request running it, which decides the api.crash.post_rpc fault.
func (s *Service) chargeAndSettle(ctx context.Context, p Payment, requestKey string) (Payment, error) {
	log := s.log.With("payment_id", p.ID, "idempotency_key", p.IdempotencyKey)
	ch, err := s.psp.Charge(ctx, psp.ChargeRequest{Key: p.PSPKey(), Amount: p.Amount, Currency: p.Currency})
	if err != nil {
		// Never a decline: the charge may exist. The webhook, a same-key
		// retry or the recovery worker settles it.
		log.WarnContext(ctx, "psp charge outcome unknown; payment left pending", "error", err)
		return p, nil
	}
	if s.faults.Fire(faults.APICrashPostRPC, requestKey) {
		log.WarnContext(ctx, "injected crash after psp charge")
		return p, ErrCrashed
	}
	return s.settle(ctx, p.ID, ch)
}

// outcomeError maps a payment's state to the request's result.
func outcomeError(p Payment) error {
	switch p.Status {
	case StatusSucceeded:
		return nil
	case StatusFailed:
		return ledger.NewError(ledger.CodePSPDeclined, "payment %s failed: the charge was declined", p.ID)
	default:
		return ledger.NewError(ledger.CodePSPTimeout,
			"payment %s is pending: the PSP outcome is not known yet; retry with the same Idempotency-Key", p.ID)
	}
}

func scanPayment(row pgx.Row) (Payment, error) {
	var p Payment
	var status string
	err := row.Scan(&p.ID, &p.MerchantID, &p.IdempotencyKey, &p.Amount, &p.Currency, &status,
		&p.PSPChargeID, &p.TransferID, &p.DebitAccount, &p.CreditAccount, &p.CreatedAt, &p.UpdatedAt)
	if err != nil {
		return Payment{}, fmt.Errorf("scan payment: %w", err)
	}
	p.Status = Status(status)
	p.CreatedAt, p.UpdatedAt = p.CreatedAt.UTC(), p.UpdatedAt.UTC()
	return p, nil
}

func errInternal(err error, format string, args ...any) error {
	return &ledger.Error{Code: ledger.CodeInternal, Message: "payments: " + fmt.Sprintf(format, args...), Err: err}
}
