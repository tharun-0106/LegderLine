package invariants

import (
	"context"
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/tharun-0106/LegderLine/internal/psp"
)

// Violation is one broken invariant instance.
type Violation struct {
	// Invariant is the DESIGN §3 number, e.g. "I1".
	Invariant string
	Detail    string
}

// Violations is the error Check returns when any invariant is broken.
type Violations []Violation

func (v Violations) Error() string {
	parts := make([]string, len(v))
	for i, x := range v {
		parts[i] = x.Invariant + ": " + x.Detail
	}
	return fmt.Sprintf("%d invariant violation(s): %s", len(v), strings.Join(parts, "; "))
}

// Each query below reports at most 50 violating rows (LIMIT 50), so that a
// badly broken database still yields a readable error.

// I1: per currency, Σ debits = Σ credits for posted and pending counters.
// sum(bigint) is numeric, so the sums cannot overflow.
const sqlI1 = `
SELECT currency,
       sum(debits_posted)::text,  sum(credits_posted)::text,
       sum(debits_pending)::text, sum(credits_pending)::text
FROM accounts
GROUP BY currency
HAVING sum(debits_posted)  <> sum(credits_posted)
    OR sum(debits_pending) <> sum(credits_pending)
ORDER BY currency
LIMIT 50`

// I2: each account's counters equal the sums of its journal entries
// (see ledger.EntryKind for the formulas).
const sqlI2 = `
WITH j AS (
    SELECT account_id,
           coalesce(sum(amount) FILTER (WHERE kind = 'pending_debit'), 0)
         - coalesce(sum(amount) FILTER (WHERE kind = 'release_debit'), 0)  AS debits_pending,
           coalesce(sum(amount) FILTER (WHERE kind = 'post_debit'), 0)     AS debits_posted,
           coalesce(sum(amount) FILTER (WHERE kind = 'pending_credit'), 0)
         - coalesce(sum(amount) FILTER (WHERE kind = 'release_credit'), 0) AS credits_pending,
           coalesce(sum(amount) FILTER (WHERE kind = 'post_credit'), 0)    AS credits_posted
    FROM journal_entries
    GROUP BY account_id
)
SELECT a.id::text,
       a.debits_pending,  coalesce(j.debits_pending, 0)::text,
       a.debits_posted,   coalesce(j.debits_posted, 0)::text,
       a.credits_pending, coalesce(j.credits_pending, 0)::text,
       a.credits_posted,  coalesce(j.credits_posted, 0)::text
FROM accounts a
LEFT JOIN j ON j.account_id = a.id
WHERE a.debits_pending  <> coalesce(j.debits_pending, 0)
   OR a.debits_posted   <> coalesce(j.debits_posted, 0)
   OR a.credits_pending <> coalesce(j.credits_pending, 0)
   OR a.credits_posted  <> coalesce(j.credits_posted, 0)
ORDER BY a.id
LIMIT 50`

// I3: no overdraft on accounts without allow_negative.
const sqlI3 = `
SELECT id::text, normal_balance,
       CASE normal_balance
           WHEN 'credit' THEN credits_posted::numeric - debits_posted - debits_pending
           ELSE debits_posted::numeric - credits_posted - credits_pending
       END::text AS available
FROM accounts
WHERE NOT allow_negative
  AND CASE normal_balance
          WHEN 'credit' THEN credits_posted::numeric - debits_posted - debits_pending
          ELSE debits_posted::numeric - credits_posted - credits_pending
      END < 0
ORDER BY id
LIMIT 50`

// Option adds inputs to Check.
type Option func(*options)

type options struct {
	charges []psp.Charge
	havePSP bool
}

// WithPSPCharges adds a PSP's charge log, so that I5 (and the PSP side of
// I4) is also checked against what the PSP says it charged.
func WithPSPCharges(charges []psp.Charge) Option {
	return func(o *options) {
		o.charges = append(o.charges, charges...)
		o.havePSP = true
	}
}

// Check verifies the invariants (I1–I8) against a
// consistent snapshot of the database. It returns Violations if any is
// broken, another error if the check itself failed, and nil otherwise.
// It is safe to run while other transactions write.
func Check(ctx context.Context, db *pgxpool.Pool, opts ...Option) error {
	tx, err := db.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return fmt.Errorf("invariants: begin: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	return CheckTx(ctx, tx, opts...)
}

// CheckTx is Check inside the caller's transaction. Use a REPEATABLE READ
// transaction for a consistent result while other transactions write.
func CheckTx(ctx context.Context, tx pgx.Tx, opts ...Option) error {
	var o options
	for _, opt := range opts {
		opt(&o)
	}
	// The checks scan whole tables. Parallel workers would each allocate
	// dynamic shared memory, which many concurrent checks exhaust in a
	// container's default 64 MB /dev/shm; serial plans are fast enough.
	if _, err := tx.Exec(ctx, `SET LOCAL max_parallel_workers_per_gather = 0`); err != nil {
		return fmt.Errorf("invariants: disable parallel query: %w", err)
	}
	var vs Violations
	checks := []struct {
		name string
		run  func(context.Context, pgx.Tx) ([]string, error)
	}{
		{"I1", checkI1},
		{"I2", checkI2},
		{"I3", checkI3},
		{"I4", checkI4},
		{"I5", checkI5(o.charges, o.havePSP)},
		{"I6", checkI6},
		{"I7", checkI7},
		{"I8", checkI8},
	}
	for _, c := range checks {
		details, err := c.run(ctx, tx)
		if err != nil {
			return fmt.Errorf("invariants: %s: %w", c.name, err)
		}
		for _, d := range details {
			vs = append(vs, Violation{Invariant: c.name, Detail: d})
		}
	}
	if len(vs) > 0 {
		return vs
	}
	return nil
}

func checkI1(ctx context.Context, tx pgx.Tx) ([]string, error) {
	return collect(ctx, tx, sqlI1, func(r pgx.CollectableRow) (string, error) {
		var cur, dPosted, cPosted, dPending, cPending string
		if err := r.Scan(&cur, &dPosted, &cPosted, &dPending, &cPending); err != nil {
			return "", err
		}
		return fmt.Sprintf("currency %s: debits_posted %s vs credits_posted %s, debits_pending %s vs credits_pending %s",
			cur, dPosted, cPosted, dPending, cPending), nil
	})
}

func checkI2(ctx context.Context, tx pgx.Tx) ([]string, error) {
	return collect(ctx, tx, sqlI2, func(r pgx.CollectableRow) (string, error) {
		var id string
		var dPend, dPost, cPend, cPost int64
		var jdPend, jdPost, jcPend, jcPost string
		if err := r.Scan(&id, &dPend, &jdPend, &dPost, &jdPost, &cPend, &jcPend, &cPost, &jcPost); err != nil {
			return "", err
		}
		return fmt.Sprintf("account %s: counters (dp=%d dP=%d cp=%d cP=%d) != journal (dp=%s dP=%s cp=%s cP=%s)",
			id, dPend, dPost, cPend, cPost, jdPend, jdPost, jcPend, jcPost), nil
	})
}

func checkI3(ctx context.Context, tx pgx.Tx) ([]string, error) {
	return collect(ctx, tx, sqlI3, func(r pgx.CollectableRow) (string, error) {
		var id, nb, avail string
		if err := r.Scan(&id, &nb, &avail); err != nil {
			return "", err
		}
		return fmt.Sprintf("account %s (%s-normal, no allow_negative): available %s < 0", id, nb, avail), nil
	})
}

func collect(ctx context.Context, tx pgx.Tx, sql string, fn pgx.RowToFunc[string]) ([]string, error) {
	rows, err := tx.Query(ctx, sql)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, fn)
}
