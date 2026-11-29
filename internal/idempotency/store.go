package idempotency

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/tharun-0106/LegderLine/internal/clock"
	"github.com/tharun-0106/LegderLine/internal/ledger"
)

// LeaseDuration is how long one request owns a key (DESIGN §8). A request
// that arrives while the lease is held gets in_progress.
const LeaseDuration = 30 * time.Second

// RecoveryPoint is the last phase boundary a keyed request has reached
// (DESIGN §8 step 3).
type RecoveryPoint string

// Recovery points of every keyed request. Payments (M4) add their own
// between these two.
const (
	PointStarted  RecoveryPoint = "started"
	PointFinished RecoveryPoint = "finished"
)

// ErrLeaseLost means the lease expired and another request took the key
// over, or the key was finished, so this holder may no longer update it.
var ErrLeaseLost = errors.New("idempotency: lease lost")

// Response is a stored response, replayed byte for byte.
type Response struct {
	Code int
	Body []byte
}

// Store keeps idempotency keys in Postgres. Times come from its clock.
type Store struct {
	pool  *pgxpool.Pool
	clock clock.Clock
	log   *slog.Logger
}

// NewStore returns a Store over pool.
func NewStore(pool *pgxpool.Pool, clk clock.Clock, log *slog.Logger) *Store {
	return &Store{pool: pool, clock: clk, log: log}
}

// ON CONFLICT DO NOTHING waits for a concurrent insert of the same key to
// commit or abort; the SELECT … FOR UPDATE then serialises everyone on the
// one row.
const sqlInsertKey = `
INSERT INTO idempotency_keys (merchant_id, key, request_hash, created_at)
VALUES ($1, $2, $3, $4)
ON CONFLICT (merchant_id, key) DO NOTHING`

const sqlLockKey = `
SELECT request_hash, recovery_point, locked_until, response_code, response_body
FROM idempotency_keys
WHERE merchant_id = $1 AND key = $2
FOR UPDATE`

const sqlTakeLease = `
UPDATE idempotency_keys SET locked_until = $3
WHERE merchant_id = $1 AND key = $2 AND response_code IS NULL
  AND (locked_until IS NULL OR locked_until <= $4)`

// The lease conditions shared by every update a lease holder makes:
// locked_until is the holder's own expiry, which only ever grows from one
// lease to the next, so it fences off a holder whose lease was taken over.
const leaseHeld = `merchant_id = $1 AND key = $2 AND locked_until = $3 AND response_code IS NULL`

const sqlSetRecoveryPoint = `UPDATE idempotency_keys SET recovery_point = $4 WHERE ` + leaseHeld

const sqlComplete = `
UPDATE idempotency_keys
SET response_code = $4, response_body = $5, recovery_point = 'finished', locked_until = NULL
WHERE ` + leaseHeld

const sqlRelease = `UPDATE idempotency_keys SET locked_until = NULL WHERE ` + leaseHeld

// sqlTakeOver takes the lease of a key that has no stored response and
// whose lease is free or has expired. Expiries only grow: the old one is
// at or before now, the new one after it.
const sqlTakeOver = `
UPDATE idempotency_keys SET locked_until = $3
WHERE merchant_id = $1 AND key = $2 AND response_code IS NULL
  AND (locked_until IS NULL OR locked_until <= $4)
RETURNING recovery_point`

// ErrNotAvailable means TakeOver found the key finished, leased by a live
// request, or gone.
var ErrNotAvailable = errors.New("idempotency: key not available for takeover")

// TakeOver leases (merchantID, key) for a background worker resuming an
// unfinished request (DESIGN §8 step 5). It succeeds only if the key has no
// stored response and no live lease; otherwise it returns ErrNotAvailable.
// The worker continues from the lease's RecoveryPoint and ends with
// Complete or Release, like a request.
func (s *Store) TakeOver(ctx context.Context, merchantID, key string) (*Lease, error) {
	now := s.clock.Now()
	until := now.Add(LeaseDuration).Truncate(time.Microsecond)
	var point string
	err := s.pool.QueryRow(ctx, sqlTakeOver, merchantID, key, until, now).Scan(&point)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotAvailable
	}
	if err != nil {
		return nil, internal(err, "take over key")
	}
	return &Lease{s: s, merchantID: merchantID, key: key, until: until, point: RecoveryPoint(point)}, nil
}

// Begin claims (merchantID, key) for a request with fingerprint hash
// (DESIGN §8 step 2). Exactly one of its results is set:
//   - a stored response to replay;
//   - a *Lease: the caller runs the request and must end the lease with
//     Complete or Release (if it does neither, the lease expires);
//   - an error: key_reused (different fingerprint, definite), in_progress
//     (another request holds the lease, indeterminate) or internal.
//
// The transaction commits before Begin returns, so no transaction is held
// while the request runs.
func (s *Store) Begin(ctx context.Context, merchantID, key string, hash []byte) (*Response, *Lease, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, nil, internal(err, "begin")
	}
	defer func() { _ = tx.Rollback(ctx) }() // no-op after Commit

	now := s.clock.Now()
	if _, err := tx.Exec(ctx, sqlInsertKey, merchantID, key, hash, now); err != nil {
		return nil, nil, internal(err, "insert key")
	}
	var (
		storedHash []byte
		point      string
		lockedTill *time.Time
		code       *int16
		body       []byte
	)
	err = tx.QueryRow(ctx, sqlLockKey, merchantID, key).Scan(&storedHash, &point, &lockedTill, &code, &body)
	if errors.Is(err, pgx.ErrNoRows) {
		// Deleted by cleanup between the insert and the lock: retryable.
		return nil, nil, internal(err, "key vanished")
	}
	if err != nil {
		return nil, nil, internal(err, "lock key")
	}

	switch {
	case !bytes.Equal(storedHash, hash):
		return nil, nil, ledger.NewError(ledger.CodeKeyReused,
			"Idempotency-Key %q was already used with a different request", key)
	case code != nil:
		return &Response{Code: int(*code), Body: body}, nil, nil
	case lockedTill != nil && lockedTill.After(now):
		return nil, nil, ledger.NewError(ledger.CodeInProgress,
			"a request with Idempotency-Key %q is in progress; retry with the same key", key)
	}

	// Postgres stores microseconds; the expiry is compared exactly later.
	until := now.Add(LeaseDuration).Truncate(time.Microsecond)
	tag, err := tx.Exec(ctx, sqlTakeLease, merchantID, key, until, now)
	if err != nil {
		return nil, nil, internal(err, "take lease")
	}
	if tag.RowsAffected() != 1 {
		return nil, nil, internal(nil, "take lease: %d rows affected", tag.RowsAffected())
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, nil, internal(err, "commit")
	}
	return nil, &Lease{s: s, merchantID: merchantID, key: key, until: until, point: RecoveryPoint(point)}, nil
}

// Lease is one request's ownership of a key until it completes, is
// released, or LeaseDuration passes.
type Lease struct {
	s          *Store
	merchantID string
	key        string
	until      time.Time
	point      RecoveryPoint
}

// RecoveryPoint is the point reached by earlier holders of this key; a
// request resuming after a crash continues from there.
func (l *Lease) RecoveryPoint() RecoveryPoint { return l.point }

// MerchantID is the merchant that owns the key.
func (l *Lease) MerchantID() string { return l.merchantID }

// Key is the idempotency key.
func (l *Lease) Key() string { return l.key }

// SetRecoveryPointTx records p in the caller's transaction, so that the
// phase boundary commits atomically with the phase's own writes. It is
// fenced like every lease update. RecoveryPoint reports p from now on; if
// tx rolls back, the caller must abandon the lease.
func (l *Lease) SetRecoveryPointTx(ctx context.Context, tx pgx.Tx, p RecoveryPoint) error {
	tag, err := tx.Exec(ctx, sqlSetRecoveryPoint, l.merchantID, l.key, l.until, string(p))
	if err != nil {
		return internal(err, "update key")
	}
	if tag.RowsAffected() != 1 {
		return ErrLeaseLost
	}
	l.point = p
	return nil
}

// SetRecoveryPoint records that the request reached p.
func (l *Lease) SetRecoveryPoint(ctx context.Context, p RecoveryPoint) error {
	if err := l.update(ctx, sqlSetRecoveryPoint, string(p)); err != nil {
		return err
	}
	l.point = p
	return nil
}

// Complete stores resp as the key's final response and ends the lease.
// Every later request with the key and the same fingerprint gets resp.
func (l *Lease) Complete(ctx context.Context, resp Response) error {
	if resp.Code < 100 || resp.Code > 599 {
		return fmt.Errorf("idempotency: invalid status code %d", resp.Code)
	}
	body := resp.Body
	if body == nil {
		body = []byte{}
	}
	if err := l.update(ctx, sqlComplete, int16(resp.Code), body); err != nil { //nolint:gosec // range checked above
		return err
	}
	l.point = PointFinished
	return nil
}

// Release ends the lease without storing a response, so the next request
// with the key runs again. It is used when the outcome is indeterminate.
func (l *Lease) Release(ctx context.Context) error {
	return l.update(ctx, sqlRelease)
}

func (l *Lease) update(ctx context.Context, sql string, args ...any) error {
	tag, err := l.s.pool.Exec(ctx, sql, append([]any{l.merchantID, l.key, l.until}, args...)...)
	if err != nil {
		return internal(err, "update key")
	}
	if tag.RowsAffected() != 1 {
		return ErrLeaseLost
	}
	return nil
}

func internal(err error, format string, args ...any) error {
	return &ledger.Error{Code: ledger.CodeInternal, Message: "idempotency: " + fmt.Sprintf(format, args...), Err: err}
}
