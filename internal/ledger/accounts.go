package ledger

import (
	"context"
	"errors"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

const accountColumns = `id, currency, normal_balance, allow_negative,
	debits_pending, debits_posted, credits_pending, credits_posted,
	version, created_at`

const sqlInsertAccount = `
INSERT INTO accounts (currency, normal_balance, allow_negative, created_at)
VALUES ($1, $2, $3, $4)
RETURNING ` + accountColumns

const sqlSelectAccount = `SELECT ` + accountColumns + ` FROM accounts WHERE id = $1`

const sqlAccountExists = `SELECT EXISTS (SELECT 1 FROM accounts WHERE id = $1)`

// The extra row ($3 = limit + 1) tells whether another page exists.
const sqlListEntries = `
SELECT seq, transfer_id, account_id, kind, amount
FROM journal_entries
WHERE account_id = $1 AND seq > $2
ORDER BY seq
LIMIT $3`

// MaxEntriesPage is the largest page ListEntries returns.
const MaxEntriesPage = 1000

// CreateAccount creates an account with zero counters. The ID is generated
// by the database.
func (l *Ledger) CreateAccount(ctx context.Context, n NewAccount) (Account, error) {
	if err := n.validate(); err != nil {
		return Account{}, err
	}
	a, err := scanAccount(l.pool.QueryRow(ctx, sqlInsertAccount,
		n.Currency, string(n.NormalBalance), n.AllowNegative, l.clock.Now()))
	if err != nil {
		return Account{}, errInternal(err, "create account")
	}
	l.log.InfoContext(ctx, "account created", "account_id", a.ID, "currency", a.Currency)
	return a, nil
}

// GetAccount returns the account with the given ID.
func (l *Ledger) GetAccount(ctx context.Context, id uuid.UUID) (Account, error) {
	a, err := scanAccount(l.pool.QueryRow(ctx, sqlSelectAccount, id))
	if errors.Is(err, pgx.ErrNoRows) {
		return Account{}, errNotFound("account %s not found", id)
	}
	if err != nil {
		return Account{}, errInternal(err, "get account %s", id)
	}
	return a, nil
}

// ListEntries returns up to limit journal entries of an account with
// seq > after, in seq order, and whether more entries follow.
func (l *Ledger) ListEntries(ctx context.Context, accountID uuid.UUID, after int64, limit int) ([]Entry, bool, error) {
	if limit < 1 || limit > MaxEntriesPage {
		return nil, false, errValidation("limit must be between 1 and %d", MaxEntriesPage)
	}
	if after < 0 {
		return nil, false, errValidation("cursor must be non-negative")
	}
	var exists bool
	if err := l.pool.QueryRow(ctx, sqlAccountExists, accountID).Scan(&exists); err != nil {
		return nil, false, errInternal(err, "check account %s", accountID)
	}
	if !exists {
		return nil, false, errNotFound("account %s not found", accountID)
	}
	rows, err := l.pool.Query(ctx, sqlListEntries, accountID, after, limit+1)
	if err != nil {
		return nil, false, errInternal(err, "list entries of %s", accountID)
	}
	entries, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (Entry, error) {
		var e Entry
		var kind string
		err := r.Scan(&e.Seq, &e.TransferID, &e.AccountID, &kind, &e.Amount)
		e.Kind = EntryKind(kind)
		return e, err
	})
	if err != nil {
		return nil, false, errInternal(err, "list entries of %s", accountID)
	}
	more := len(entries) > limit
	if more {
		entries = entries[:limit]
	}
	return entries, more, nil
}

func scanAccount(row pgx.Row) (Account, error) {
	var a Account
	var nb string
	err := row.Scan(&a.ID, &a.Currency, &nb, &a.AllowNegative,
		&a.DebitsPending, &a.DebitsPosted, &a.CreditsPending, &a.CreditsPosted,
		&a.Version, &a.CreatedAt)
	a.NormalBalance = NormalBalance(nb)
	a.CreatedAt = a.CreatedAt.UTC()
	return a, err
}
