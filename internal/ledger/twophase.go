package ledger

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// Two-phase transfers (DESIGN §5). A pending transfer moves in place to
// posted, voided or expired with a conditional UPDATE; 0 rows affected means
// another actor won or the deadline rule forbids it. The deadline is hard:
// post and void need now < expires_at, expiry needs now >= expires_at, so a
// delayed sweeper only holds funds longer and never changes an outcome.

const sqlTransitionBeforeDeadline = `
UPDATE transfers SET status = $2
WHERE id = $1 AND status = 'pending' AND expires_at > $3`

const sqlTransitionAtDeadline = `
UPDATE transfers SET status = $2
WHERE id = $1 AND status = 'pending' AND expires_at <= $3`

const sqlTransferState = `SELECT status, expires_at FROM transfers WHERE id = $1`

// PostPending posts a pending transfer. amount is the amount to post, at
// most the reserved amount; 0 posts all of it. The unposted remainder is
// released. It fails with invalid_transition if the transfer is not
// pending or its deadline has passed.
func (l *Ledger) PostPending(ctx context.Context, id uuid.UUID, amount int64) (Transfer, error) {
	return l.transition(ctx, id, StatusPosted, amount)
}

// VoidPending voids a pending transfer, releasing the reserved amount. It
// fails with invalid_transition if the transfer is not pending or its
// deadline has passed.
func (l *Ledger) VoidPending(ctx context.Context, id uuid.UUID) (Transfer, error) {
	return l.transition(ctx, id, StatusVoided, 0)
}

// Expire expires pending transfer id once its deadline has passed,
// releasing the reserved amount. It is the sweeper's transition for one
// transfer; before the deadline it fails with invalid_transition.
func (l *Ledger) Expire(ctx context.Context, id uuid.UUID) (Transfer, error) {
	return l.transition(ctx, id, StatusExpired, 0)
}

// PostPendingTx is PostPending inside the caller's transaction (the
// payment service's Post-RPC). It takes the account locks in tx; see
// CreateTransferTx for the lock-order rule. Nothing is durable until the
// caller commits, and a failed commit is indeterminate.
func (l *Ledger) PostPendingTx(ctx context.Context, tx pgx.Tx, id uuid.UUID, amount int64) (Transfer, error) {
	return l.transitionIn(ctx, tx, id, StatusPosted, amount)
}

// VoidPendingTx is VoidPending inside the caller's transaction; see
// PostPendingTx.
func (l *Ledger) VoidPendingTx(ctx context.Context, tx pgx.Tx, id uuid.UUID) (Transfer, error) {
	return l.transitionIn(ctx, tx, id, StatusVoided, 0)
}

// transition moves pending transfer id to status to in its own
// transaction. postAmount is used only for StatusPosted (0 = the full
// reserved amount).
func (l *Ledger) transition(ctx context.Context, id uuid.UUID, to Status, postAmount int64) (Transfer, error) {
	log := l.log.With("transfer_id", id)
	t, err := l.transitionTx(ctx, id, to, postAmount)
	if err != nil {
		if CodeOf(err) == CodeInternal {
			log.ErrorContext(ctx, "transfer transition failed", "to_status", to, "error", err)
		}
		return Transfer{}, err
	}
	log.InfoContext(ctx, "transfer "+string(to), "amount", t.Amount, "posted_amount", t.PostedAmount)
	return t, nil
}

func (l *Ledger) transitionTx(ctx context.Context, id uuid.UUID, to Status, postAmount int64) (Transfer, error) {
	tx, err := l.pool.Begin(ctx)
	if err != nil {
		return Transfer{}, errInternal(err, "begin")
	}
	defer func() { _ = tx.Rollback(ctx) }() // no-op after Commit

	t, err := l.transitionIn(ctx, tx, id, to, postAmount)
	if err != nil {
		return Transfer{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		// The commit may or may not have been applied: indeterminate.
		return Transfer{}, errInternal(err, "commit")
	}
	return t, nil
}

// transitionIn moves pending transfer id to status to in tx.
func (l *Ledger) transitionIn(ctx context.Context, tx pgx.Tx, id uuid.UUID, to Status, postAmount int64) (Transfer, error) {
	if id == uuid.Nil {
		return Transfer{}, errValidation("transfer id is required")
	}
	// Accounts and amount never change after creation, so this read needs
	// no lock; the status is decided by the conditional update below.
	t, err := scanTransfer(tx.QueryRow(ctx, sqlSelectTransfer, id))
	if errors.Is(err, pgx.ErrNoRows) {
		return Transfer{}, errNotFound("transfer %s not found", id)
	}
	if err != nil {
		return Transfer{}, errInternal(err, "get transfer %s", id)
	}
	released := t.Amount
	var posted int64
	if to == StatusPosted {
		posted = postAmount
		if posted == 0 {
			posted = t.Amount
		}
		if posted < 0 || posted > t.Amount {
			return Transfer{}, errValidation("amount must be between 1 and the reserved amount %d", t.Amount)
		}
	}

	debit, credit, err := lockAccounts(ctx, tx, t.DebitAccount, t.CreditAccount)
	if err != nil {
		return Transfer{}, err
	}
	// Read the clock under the locks, so the transition time is when the
	// decision is made.
	now := l.clock.Now()
	sql := sqlTransitionBeforeDeadline
	if to == StatusExpired {
		sql = sqlTransitionAtDeadline
	}
	tag, err := tx.Exec(ctx, sql, t.ID, string(to), now)
	if err != nil {
		return Transfer{}, errInternal(err, "update transfer status")
	}
	if tag.RowsAffected() != 1 {
		return Transfer{}, l.whyNoTransition(ctx, tx, t.ID, to)
	}

	// Release the reservation; posting also moves the posted amount.
	var ok bool
	if debit.DebitsPending, ok = subNonNegative(debit.DebitsPending, released); !ok {
		return Transfer{}, errInternal(nil, "account %s debits_pending %d < reserved %d", debit.ID, debit.DebitsPending, released)
	}
	if credit.CreditsPending, ok = subNonNegative(credit.CreditsPending, released); !ok {
		return Transfer{}, errInternal(nil, "account %s credits_pending %d < reserved %d", credit.ID, credit.CreditsPending, released)
	}
	if to == StatusPosted {
		if debit.DebitsPosted, ok = addChecked(debit.DebitsPosted, posted); !ok {
			return Transfer{}, errValidation("amount would overflow the counters of account %s", debit.ID)
		}
		if credit.CreditsPosted, ok = addChecked(credit.CreditsPosted, posted); !ok {
			return Transfer{}, errValidation("amount would overflow the counters of account %s", credit.ID)
		}
	}
	// Releasing at least as much as is posted cannot lower available, but
	// I3 is checked on every write all the same.
	if err := checkBalances(debit, credit); err != nil {
		return Transfer{}, err
	}
	if err := writeCounters(ctx, tx, debit, credit); err != nil {
		return Transfer{}, err
	}
	if err := insertEntryPair(ctx, tx, t.ID, debit.ID, credit.ID, KindReleaseDebit, KindReleaseCredit, released); err != nil {
		return Transfer{}, err
	}
	transitionAmount := released
	if to == StatusPosted {
		if err := insertEntryPair(ctx, tx, t.ID, debit.ID, credit.ID, KindPostDebit, KindPostCredit, posted); err != nil {
			return Transfer{}, err
		}
		transitionAmount = posted
	}
	from := StatusPending
	if err := insertTransition(ctx, tx, t.ID, &from, to, transitionAmount, now); err != nil {
		return Transfer{}, err
	}
	t.Status = to
	t.PostedAmount = posted
	return t, nil
}

// whyNoTransition explains a conditional update that matched no row. The
// account locks are held, so the transfer's status cannot change under us.
func (l *Ledger) whyNoTransition(ctx context.Context, tx pgx.Tx, id uuid.UUID, to Status) error {
	var status string
	var expiresAt *time.Time
	if err := tx.QueryRow(ctx, sqlTransferState, id).Scan(&status, &expiresAt); err != nil {
		return errInternal(err, "read transfer %s state", id)
	}
	switch {
	case status != string(StatusPending):
		return NewError(CodeInvalidTransition, "transfer %s is %s, cannot move to %s", id, status, to)
	case expiresAt == nil:
		return errInternal(nil, "pending transfer %s has no deadline", id)
	case to == StatusExpired:
		return NewError(CodeInvalidTransition, "transfer %s is not due until %s", id, expiresAt.UTC().Format(time.RFC3339Nano))
	default:
		return NewError(CodeInvalidTransition, "transfer %s expired at %s, cannot move to %s", id, expiresAt.UTC().Format(time.RFC3339Nano), to)
	}
}

// subNonNegative returns a-b for b >= 0, and false if the result would be
// negative.
func subNonNegative(a, b int64) (int64, bool) {
	if a < b {
		return 0, false
	}
	return a - b, true
}
