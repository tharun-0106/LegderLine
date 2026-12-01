package ledger

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// rowlock write path (DESIGN §6): lock both accounts with SELECT … FOR UPDATE
// in ascending ID order, check I3, then write counters, the transfer, its
// journal entries and its transition in one transaction. Every write
// transaction takes the account locks first and then touches one transfer
// row, so transactions cannot deadlock.

const transferColumns = `id, debit_account, credit_account, amount, currency, status,
	timeout_seconds, expires_at, created_at`

// The posted amount is on the transition into posted (DESIGN §7). max()
// keeps a corrupted history readable; I6 reports it.
const sqlSelectTransfer = `
SELECT ` + transferColumns + `,
       coalesce((SELECT max(tt.amount) FROM transfer_transitions tt
                 WHERE tt.transfer_id = transfers.id AND tt.to_status = 'posted'), 0)
FROM transfers WHERE id = $1`

const sqlLockAccount = `SELECT ` + accountColumns + ` FROM accounts WHERE id = $1 FOR UPDATE`

// ON CONFLICT DO NOTHING waits for a concurrent insert of the same ID to
// commit or abort, so two racing creates cannot both succeed.
const sqlInsertTransfer = `
INSERT INTO transfers (id, debit_account, credit_account, amount, currency, status,
                       timeout_seconds, expires_at, created_at)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
ON CONFLICT (id) DO NOTHING
RETURNING ` + transferColumns + `, CASE status WHEN 'posted' THEN amount ELSE 0 END`

const sqlUpdateCounters = `
UPDATE accounts
SET debits_pending = $2, debits_posted = $3, credits_pending = $4, credits_posted = $5,
    version = version + 1
WHERE id = $1`

const sqlInsertTransition = `
INSERT INTO transfer_transitions (transfer_id, from_status, to_status, amount, at, idem_merchant_id, idem_key)
VALUES ($1, $2, $3, $4, $5, $6, $7)`

// CreateTransfer records a transfer that debits DebitAccount and credits
// CreditAccount by Amount. It is posted at once, or with n.Pending it only
// reserves Amount in the pending counters until PostPending, VoidPending
// or expiry.
//
// IDs are idempotent: if a transfer with n.ID exists with the same fields,
// it is returned (in its current status) with created == false; with
// different fields the error is exists_with_different_fields. A rejected
// transfer (validation_failed, not_found, insufficient_funds) stores
// nothing, so its ID stays free.
//
// In singlewriter mode the transfer is created by its shard's writer, in a
// batch with others (singlewriter.go); the results are the same.
func (l *Ledger) CreateTransfer(ctx context.Context, n NewTransfer) (t Transfer, created bool, err error) {
	if err := n.validate(); err != nil {
		return Transfer{}, false, err
	}
	log := l.log.With("transfer_id", n.ID)
	if l.sw != nil {
		t, created, err = l.sw.submit(ctx, n)
	} else {
		t, created, err = l.createRowLock(ctx, n)
	}
	if err != nil {
		if CodeOf(err) == CodeInternal {
			log.ErrorContext(ctx, "create transfer failed", "error", err)
		}
		return Transfer{}, false, err
	}
	if created {
		log.InfoContext(ctx, "transfer created", "status", t.Status,
			"debit_account", t.DebitAccount, "credit_account", t.CreditAccount, "amount", t.Amount)
	}
	return t, created, nil
}

// createRowLock is CreateTransfer on the rowlock path: one transaction per
// transfer.
func (l *Ledger) createRowLock(ctx context.Context, n NewTransfer) (Transfer, bool, error) {
	// Fast path for retries. Correctness does not depend on it: the
	// conflicting insert below catches a transfer created after this read.
	existing, err := l.getTransfer(ctx, n.ID)
	switch {
	case err == nil:
		return sameOrConflict(existing, n)
	case !errors.Is(err, pgx.ErrNoRows):
		return Transfer{}, false, errInternal(err, "get transfer %s", n.ID)
	}

	t, created, err := l.createTransferTx(ctx, n)
	if err != nil {
		return Transfer{}, false, err
	}
	if !created {
		// A concurrent create with the same ID won.
		return sameOrConflict(t, n)
	}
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

	t, created, err = l.createIn(ctx, tx, n)
	if err != nil || !created {
		return t, created, err
	}
	if err := tx.Commit(ctx); err != nil {
		// The commit may or may not have been applied: indeterminate.
		return Transfer{}, false, errInternal(err, "commit")
	}
	return t, true, nil
}

// CreateTransferTx is CreateTransfer inside the caller's transaction, for
// callers that must write the transfer atomically with their own rows (the
// payment service's Pre-RPC). It takes the account locks in tx, so any row
// the caller locks first must never be locked after account locks
// elsewhere. Nothing is durable until the caller commits, and a failed
// commit is indeterminate. If n.ID exists, the result is as for
// CreateTransfer with created == false.
func (l *Ledger) CreateTransferTx(ctx context.Context, tx pgx.Tx, n NewTransfer) (t Transfer, created bool, err error) {
	if err := n.validate(); err != nil {
		return Transfer{}, false, err
	}
	t, created, err = l.createIn(ctx, tx, n)
	if err != nil {
		return Transfer{}, false, err
	}
	if !created {
		return sameOrConflict(t, n)
	}
	return t, true, nil
}

// createIn writes a validated transfer in tx. created is false when the ID
// already existed; t is then the existing transfer and tx has written
// nothing.
func (l *Ledger) createIn(ctx context.Context, tx pgx.Tx, n NewTransfer) (t Transfer, created bool, err error) {
	debit, credit, err := lockAccounts(ctx, tx, n.DebitAccount, n.CreditAccount)
	if err != nil {
		return Transfer{}, false, err
	}
	if err := checkCurrency(n, debit, credit); err != nil {
		return Transfer{}, false, err
	}

	now := l.clock.Now()
	status := StatusPosted
	var timeout *int64 // validated ≤ MaxTimeoutSeconds; pgx range-checks it for the integer column
	var expiresAt *time.Time
	if n.Pending {
		status = StatusPending
		secs := n.TimeoutSeconds
		exp := now.Add(time.Duration(n.TimeoutSeconds) * time.Second)
		timeout, expiresAt = &secs, &exp
	}

	// Insert before the balance check so that an existing ID wins over
	// insufficient_funds.
	t, err = scanTransfer(tx.QueryRow(ctx, sqlInsertTransfer,
		n.ID, n.DebitAccount, n.CreditAccount, n.Amount, n.Currency, string(status), timeout, expiresAt, now))
	if errors.Is(err, pgx.ErrNoRows) {
		// The conflicting insert waited for the other transaction to
		// commit, so a new statement in READ COMMITTED sees its row.
		existing, err := scanTransfer(tx.QueryRow(ctx, sqlSelectTransfer, n.ID))
		if err != nil {
			return Transfer{}, false, errInternal(err, "get transfer %s after conflict", n.ID)
		}
		return existing, false, nil
	}
	if err != nil {
		return Transfer{}, false, errInternal(err, "insert transfer")
	}

	debitKind, creditKind, err := applyCreate(&debit, &credit, n)
	if err != nil {
		return Transfer{}, false, err
	}
	if err := writeCounters(ctx, tx, debit, credit); err != nil {
		return Transfer{}, false, err
	}
	if err := appendEntries(ctx, tx, entryPair(t.ID, debit.ID, credit.ID, debitKind, creditKind, t.Amount)); err != nil {
		return Transfer{}, false, err
	}
	if err := insertTransition(ctx, tx, t.ID, nil, t.Status, t.Amount, now); err != nil {
		return Transfer{}, false, err
	}
	return t, true, nil
}

// checkCurrency requires both accounts to hold the transfer's currency.
func checkCurrency(n NewTransfer, accts ...Account) error {
	for _, a := range accts {
		if a.Currency != n.Currency {
			return errValidation("account %s has currency %s, transfer has %s", a.ID, a.Currency, n.Currency)
		}
	}
	return nil
}

// applyCreate adds a new transfer's amount to the counters of its locked
// accounts (posted, or pending with n.Pending) and checks I3 and overflow
// on the result. It returns the journal entry kinds to write. On error the
// accounts may be partly changed, so callers that go on must pass copies.
// Both write paths decide through it, so they accept and reject the same
// transfers.
func applyCreate(debit, credit *Account, n NewTransfer) (debitKind, creditKind EntryKind, err error) {
	debitKind, creditKind = KindPostDebit, KindPostCredit
	dCounter, cCounter := &debit.DebitsPosted, &credit.CreditsPosted
	if n.Pending {
		debitKind, creditKind = KindPendingDebit, KindPendingCredit
		dCounter, cCounter = &debit.DebitsPending, &credit.CreditsPending
	}
	var ok bool
	if *dCounter, ok = addChecked(*dCounter, n.Amount); !ok {
		return "", "", errValidation("amount would overflow the counters of account %s", debit.ID)
	}
	if *cCounter, ok = addChecked(*cCounter, n.Amount); !ok {
		return "", "", errValidation("amount would overflow the counters of account %s", credit.ID)
	}
	if err := checkBalances(*debit, *credit); err != nil {
		return "", "", err
	}
	return debitKind, creditKind, nil
}

// lockAccounts locks the two accounts FOR UPDATE in ascending ID order, so
// concurrent transactions on the same pair in opposite directions cannot
// deadlock. bytes.Compare on the 16 bytes matches Postgres's uuid ordering.
func lockAccounts(ctx context.Context, tx pgx.Tx, debitID, creditID uuid.UUID) (debit, credit Account, err error) {
	first, second := debitID, creditID
	if bytes.Compare(first[:], second[:]) > 0 {
		first, second = second, first
	}
	locked := make(map[uuid.UUID]Account, 2)
	for _, id := range []uuid.UUID{first, second} {
		a, err := scanAccount(tx.QueryRow(ctx, sqlLockAccount, id))
		if errors.Is(err, pgx.ErrNoRows) {
			return Account{}, Account{}, errNotFound("account %s not found", id)
		}
		if err != nil {
			return Account{}, Account{}, errInternal(err, "lock account %s", id)
		}
		locked[id] = a
	}
	return locked[debitID], locked[creditID], nil
}

// checkBalances checks I3 and int64 balance overflow on the new counter
// values. It runs under the account locks, in the same transaction as the
// write (CLAUDE.md rule 9).
func checkBalances(accts ...Account) error {
	for _, a := range accts {
		b, ok := a.balances()
		if !ok {
			return errValidation("amount would overflow the balance of account %s", a.ID)
		}
		if !a.AllowNegative && b.Available < 0 {
			return NewError(CodeInsufficientFunds, "account %s has insufficient funds", a.ID)
		}
	}
	return nil
}

func writeCounters(ctx context.Context, tx pgx.Tx, accts ...Account) error {
	for _, a := range accts {
		tag, err := tx.Exec(ctx, sqlUpdateCounters, a.ID, a.DebitsPending, a.DebitsPosted, a.CreditsPending, a.CreditsPosted)
		if err != nil {
			return errInternal(err, "update account %s", a.ID)
		}
		if tag.RowsAffected() != 1 {
			return errInternal(nil, "update account %s: %d rows affected", a.ID, tag.RowsAffected())
		}
	}
	return nil
}

// insertTransition records a state change; from is nil for the creating
// transition. The idempotency key in ctx, if any, is recorded with it (I4).
func insertTransition(ctx context.Context, tx pgx.Tx, transferID uuid.UUID, from *Status, to Status, amount int64, at time.Time) error {
	var fromStr *string
	if from != nil {
		s := string(*from)
		fromStr = &s
	}
	merchantID, key := idempotencyKeyFrom(ctx)
	if _, err := tx.Exec(ctx, sqlInsertTransition, transferID, fromStr, string(to), amount, at, merchantID, key); err != nil {
		return errInternal(err, "insert transition")
	}
	return nil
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
	if existing.TwoPhase() != n.Pending {
		diff = append(diff, "pending")
	}
	var timeout int64
	if existing.TimeoutSeconds != nil {
		timeout = int64(*existing.TimeoutSeconds)
	}
	if timeout != n.TimeoutSeconds {
		diff = append(diff, "timeout_seconds")
	}
	if len(diff) > 0 {
		return Transfer{}, false, NewError(CodeExistsWithDifferentFields,
			"transfer %s already exists with different %s", n.ID, strings.Join(diff, ", "))
	}
	return existing, false, nil
}

// scanTransfer scans transferColumns followed by the posted amount.
func scanTransfer(row pgx.Row) (Transfer, error) {
	var t Transfer
	var status string
	err := row.Scan(&t.ID, &t.DebitAccount, &t.CreditAccount, &t.Amount, &t.Currency, &status,
		&t.TimeoutSeconds, &t.ExpiresAt, &t.CreatedAt, &t.PostedAmount)
	if err != nil {
		return Transfer{}, fmt.Errorf("scan transfer: %w", err)
	}
	t.Status = Status(status)
	t.CreatedAt = t.CreatedAt.UTC()
	if t.ExpiresAt != nil {
		exp := t.ExpiresAt.UTC()
		t.ExpiresAt = &exp
	}
	return t, nil
}
