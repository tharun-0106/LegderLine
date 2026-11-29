package ledger

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// rowlock write path (DESIGN §6): lock both accounts with SELECT … FOR UPDATE
// in ascending ID order, check I3, then write counters, the transfer, its
// journal entries and its transition in one transaction.

const transferColumns = `id, debit_account, credit_account, amount, currency, status, created_at`

const sqlSelectTransfer = `SELECT ` + transferColumns + ` FROM transfers WHERE id = $1`

const sqlLockAccount = `SELECT ` + accountColumns + ` FROM accounts WHERE id = $1 FOR UPDATE`

// ON CONFLICT DO NOTHING waits for a concurrent insert of the same ID to
// commit or abort, so two racing creates cannot both succeed.
const sqlInsertTransfer = `
INSERT INTO transfers (id, debit_account, credit_account, amount, currency, status, created_at)
VALUES ($1, $2, $3, $4, $5, $6, $7)
ON CONFLICT (id) DO NOTHING
RETURNING ` + transferColumns

const sqlUpdateCounters = `
UPDATE accounts
SET debits_pending = $2, debits_posted = $3, credits_pending = $4, credits_posted = $5,
    version = version + 1
WHERE id = $1`

const sqlInsertPostEntries = `
INSERT INTO journal_entries (transfer_id, account_id, kind, amount)
VALUES ($1, $2, 'post_debit', $4), ($1, $3, 'post_credit', $4)`

const sqlInsertTransition = `
INSERT INTO transfer_transitions (transfer_id, from_status, to_status, amount, at)
VALUES ($1, NULL, $2, $3, $4)`

// CreateTransfer records a single-phase (posted) transfer that debits
// DebitAccount and credits CreditAccount by Amount.
//
// IDs are idempotent: if a transfer with n.ID exists with the same fields,
// it is returned with created == false; with different fields the error is
// exists_with_different_fields. A rejected transfer (validation_failed,
// not_found, insufficient_funds) stores nothing, so its ID stays free.
func (l *Ledger) CreateTransfer(ctx context.Context, n NewTransfer) (t Transfer, created bool, err error) {
	if err := n.validate(); err != nil {
		return Transfer{}, false, err
	}
	log := l.log.With("transfer_id", n.ID)

	// Fast path for retries. Correctness does not depend on it: the
	// conflicting insert below catches a transfer created after this read.
	existing, err := l.getTransfer(ctx, n.ID)
	switch {
	case err == nil:
		return sameOrConflict(existing, n)
	case !errors.Is(err, pgx.ErrNoRows):
		return Transfer{}, false, errInternal(err, "get transfer %s", n.ID)
	}

	t, created, err = l.createTransferTx(ctx, n)
	if err != nil {
		if CodeOf(err) == CodeInternal {
			log.ErrorContext(ctx, "create transfer failed", "error", err)
		}
		return Transfer{}, false, err
	}
	if !created {
		// A concurrent create with the same ID won.
		return sameOrConflict(t, n)
	}
	log.InfoContext(ctx, "transfer posted",
		"debit_account", t.DebitAccount, "credit_account", t.CreditAccount, "amount", t.Amount)
	return t, true, nil
}

// createTransferTx runs the write transaction. created is false when the
// ID already existed; t is then the existing transfer.
func (l *Ledger) createTransferTx(ctx context.Context, n NewTransfer) (t Transfer, created bool, err error) {
	tx, err := l.pool.Begin(ctx)
	if err != nil {
		return Transfer{}, false, errInternal(err, "begin")
	}
	defer func() { _ = tx.Rollback(ctx) }() // no-op after Commit

	// Lock in ascending ID order so concurrent transfers between the same
	// accounts in opposite directions cannot deadlock. bytes.Compare on the
	// 16 bytes matches Postgres's uuid ordering.
	first, second := n.DebitAccount, n.CreditAccount
	if bytes.Compare(first[:], second[:]) > 0 {
		first, second = second, first
	}
	locked := make(map[uuid.UUID]Account, 2)
	for _, id := range []uuid.UUID{first, second} {
		a, err := scanAccount(tx.QueryRow(ctx, sqlLockAccount, id))
		if errors.Is(err, pgx.ErrNoRows) {
			return Transfer{}, false, errNotFound("account %s not found", id)
		}
		if err != nil {
			return Transfer{}, false, errInternal(err, "lock account %s", id)
		}
		locked[id] = a
	}
	debit, credit := locked[n.DebitAccount], locked[n.CreditAccount]
	for _, a := range []Account{debit, credit} {
		if a.Currency != n.Currency {
			return Transfer{}, false, errValidation("account %s has currency %s, transfer has %s", a.ID, a.Currency, n.Currency)
		}
	}

	// Insert before the balance check so that an existing ID wins over
	// insufficient_funds.
	t, err = scanTransfer(tx.QueryRow(ctx, sqlInsertTransfer,
		n.ID, n.DebitAccount, n.CreditAccount, n.Amount, n.Currency, string(StatusPosted), l.clock.Now()))
	if errors.Is(err, pgx.ErrNoRows) {
		_ = tx.Rollback(ctx)
		existing, err := l.getTransfer(ctx, n.ID)
		if err != nil {
			return Transfer{}, false, errInternal(err, "get transfer %s after conflict", n.ID)
		}
		return existing, false, nil
	}
	if err != nil {
		return Transfer{}, false, errInternal(err, "insert transfer")
	}

	var ok bool
	if debit.DebitsPosted, ok = addChecked(debit.DebitsPosted, n.Amount); !ok {
		return Transfer{}, false, errValidation("amount would overflow the counters of account %s", debit.ID)
	}
	if credit.CreditsPosted, ok = addChecked(credit.CreditsPosted, n.Amount); !ok {
		return Transfer{}, false, errValidation("amount would overflow the counters of account %s", credit.ID)
	}
	for _, a := range []Account{debit, credit} {
		b, ok := a.balances()
		if !ok {
			return Transfer{}, false, errValidation("amount would overflow the balance of account %s", a.ID)
		}
		// I3, checked under the row locks in the same transaction as the write.
		if !a.AllowNegative && b.Available < 0 {
			return Transfer{}, false, NewError(CodeInsufficientFunds, "account %s has insufficient funds", a.ID)
		}
	}

	for _, a := range []Account{debit, credit} {
		tag, err := tx.Exec(ctx, sqlUpdateCounters, a.ID, a.DebitsPending, a.DebitsPosted, a.CreditsPending, a.CreditsPosted)
		if err != nil {
			return Transfer{}, false, errInternal(err, "update account %s", a.ID)
		}
		if tag.RowsAffected() != 1 {
			return Transfer{}, false, errInternal(nil, "update account %s: %d rows affected", a.ID, tag.RowsAffected())
		}
	}
	tag, err := tx.Exec(ctx, sqlInsertPostEntries, t.ID, debit.ID, credit.ID, t.Amount)
	if err != nil {
		return Transfer{}, false, errInternal(err, "insert journal entries")
	}
	if tag.RowsAffected() != 2 {
		return Transfer{}, false, errInternal(nil, "insert journal entries: %d rows affected", tag.RowsAffected())
	}
	if _, err := tx.Exec(ctx, sqlInsertTransition, t.ID, string(t.Status), t.Amount, t.CreatedAt); err != nil {
		return Transfer{}, false, errInternal(err, "insert transition")
	}
	if err := tx.Commit(ctx); err != nil {
		// The commit may or may not have been applied: indeterminate.
		return Transfer{}, false, errInternal(err, "commit")
	}
	return t, true, nil
}

func (l *Ledger) getTransfer(ctx context.Context, id uuid.UUID) (Transfer, error) {
	return scanTransfer(l.pool.QueryRow(ctx, sqlSelectTransfer, id))
}

// sameOrConflict returns existing if it was created from the same fields
// as n, else an exists_with_different_fields error naming the differences.
func sameOrConflict(existing Transfer, n NewTransfer) (Transfer, bool, error) {
	var diff []string
	if existing.DebitAccount != n.DebitAccount {
		diff = append(diff, "debit_account")
	}
	if existing.CreditAccount != n.CreditAccount {
		diff = append(diff, "credit_account")
	}
	if existing.Amount != n.Amount {
		diff = append(diff, "amount")
	}
	if existing.Currency != n.Currency {
		diff = append(diff, "currency")
	}
	if len(diff) > 0 {
		return Transfer{}, false, NewError(CodeExistsWithDifferentFields,
			"transfer %s already exists with different %s", n.ID, strings.Join(diff, ", "))
	}
	return existing, false, nil
}

func scanTransfer(row pgx.Row) (Transfer, error) {
	var t Transfer
	var status string
	err := row.Scan(&t.ID, &t.DebitAccount, &t.CreditAccount, &t.Amount, &t.Currency, &status, &t.CreatedAt)
	if err != nil {
		return Transfer{}, fmt.Errorf("scan transfer: %w", err)
	}
	t.Status = Status(status)
	t.CreatedAt = t.CreatedAt.UTC()
	return t, nil
}
