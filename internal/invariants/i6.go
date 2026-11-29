package invariants

import (
	"context"

	"github.com/jackc/pgx/v5"
)

// I6: valid transitions only (DESIGN §5). Four queries, each yielding one
// text detail per violating row (at most 50 each).

// sqlI6Creation: every transfer has exactly one creating transition, to
// pending (two-phase, with a timeout) or posted (single-phase, without),
// for the transfer's amount.
const sqlI6Creation = `
SELECT 'transfer ' || t.id || ': ' || CASE
    WHEN c.n IS NULL THEN 'no creating transition'
    WHEN c.n > 1 THEN c.n || ' creating transitions'
    WHEN c.to_status NOT IN ('pending', 'posted') THEN 'created as ' || c.to_status
    WHEN (c.to_status = 'pending') <> (t.timeout_seconds IS NOT NULL)
        THEN 'created as ' || c.to_status || ' with timeout_seconds ' || coalesce(t.timeout_seconds::text, 'null')
    ELSE 'created with amount ' || c.amount || ', transfer amount ' || t.amount
END
FROM transfers t
LEFT JOIN (
    SELECT transfer_id, count(*) AS n, min(to_status) AS to_status, min(amount) AS amount
    FROM transfer_transitions
    WHERE from_status IS NULL
    GROUP BY transfer_id
) c ON c.transfer_id = t.id
WHERE c.n IS NULL OR c.n > 1
   OR c.to_status NOT IN ('pending', 'posted')
   OR (c.to_status = 'pending') <> (t.timeout_seconds IS NOT NULL)
   OR c.amount <> t.amount
ORDER BY t.id
LIMIT 50`

// sqlI6Moves: every later transition takes a two-phase transfer from
// pending to a final state; a post moves at most the reserved amount, a
// void or expiry releases exactly all of it; and the hard deadline holds:
// post and void before expires_at, expiry at or after it.
const sqlI6Moves = `
SELECT 'transfer ' || t.id || ': ' || CASE
    WHEN tt.from_status <> 'pending' OR tt.to_status NOT IN ('posted', 'voided', 'expired')
        THEN 'invalid transition ' || tt.from_status || ' -> ' || tt.to_status
    WHEN t.timeout_seconds IS NULL
        THEN 'single-phase transfer moved ' || tt.from_status || ' -> ' || tt.to_status
    WHEN tt.to_status = 'posted' AND tt.amount > t.amount
        THEN 'posted ' || tt.amount || ' of reserved ' || t.amount
    WHEN tt.to_status <> 'posted' AND tt.amount <> t.amount
        THEN tt.to_status || ' released ' || tt.amount || ' of reserved ' || t.amount
    WHEN tt.to_status = 'expired'
        THEN 'expired at ' || tt.at || ', before its deadline ' || t.expires_at
    ELSE tt.to_status || ' at ' || tt.at || ', not before its deadline ' || t.expires_at
END
FROM transfer_transitions tt
JOIN transfers t ON t.id = tt.transfer_id
WHERE tt.from_status IS NOT NULL
  AND (tt.from_status <> 'pending'
       OR tt.to_status NOT IN ('posted', 'voided', 'expired')
       OR t.timeout_seconds IS NULL
       OR (tt.to_status = 'posted' AND tt.amount > t.amount)
       OR (tt.to_status <> 'posted' AND tt.amount <> t.amount)
       OR (tt.to_status = 'expired' AND tt.at < t.expires_at)
       OR (tt.to_status IN ('posted', 'voided') AND tt.at >= t.expires_at))
ORDER BY t.id, tt.id
LIMIT 50`

// sqlI6Status: a transfer leaves pending at most once, and its status is
// where its history ends, so a final state never changes.
const sqlI6Status = `
SELECT 'transfer ' || t.id || ': ' || CASE
    WHEN coalesce(x.n, 0) > 1 THEN x.n || ' transitions out of pending'
    ELSE 'status ' || t.status || ' but history ends in ' || coalesce(x.to_status, c.to_status, 'nothing')
END
FROM transfers t
LEFT JOIN (
    SELECT transfer_id, count(*) AS n, max(to_status) AS to_status
    FROM transfer_transitions
    WHERE from_status IS NOT NULL
    GROUP BY transfer_id
) x ON x.transfer_id = t.id
LEFT JOIN (
    SELECT transfer_id, min(to_status) AS to_status
    FROM transfer_transitions
    WHERE from_status IS NULL
    GROUP BY transfer_id
) c ON c.transfer_id = t.id
WHERE coalesce(x.n, 0) > 1
   OR t.status IS DISTINCT FROM coalesce(x.to_status, c.to_status)
ORDER BY t.id
LIMIT 50`

// sqlI6Journal: each transfer's journal records exactly the effects of its
// history (DESIGN §5: post, void and expiry each append new entries). A
// two-phase transfer reserves its amount (pending_*) and, once it leaves
// pending, releases all of it (release_*); post_* is the posted amount.
// Debit kinds are on the debit account, credit kinds on the credit account.
const sqlI6Journal = `
WITH x AS (
    SELECT transfer_id,
           count(*) FILTER (WHERE from_status IS NOT NULL)              AS n_out,
           coalesce(sum(amount) FILTER (WHERE to_status = 'posted'), 0) AS posted
    FROM transfer_transitions
    GROUP BY transfer_id
), je AS (
    SELECT e.transfer_id,
           coalesce(sum(e.amount) FILTER (WHERE e.kind = 'pending_debit'  AND e.account_id = t.debit_account), 0)  AS pd,
           coalesce(sum(e.amount) FILTER (WHERE e.kind = 'pending_credit' AND e.account_id = t.credit_account), 0) AS pc,
           coalesce(sum(e.amount) FILTER (WHERE e.kind = 'release_debit'  AND e.account_id = t.debit_account), 0)  AS rd,
           coalesce(sum(e.amount) FILTER (WHERE e.kind = 'release_credit' AND e.account_id = t.credit_account), 0) AS rc,
           coalesce(sum(e.amount) FILTER (WHERE e.kind = 'post_debit'     AND e.account_id = t.debit_account), 0)  AS od,
           coalesce(sum(e.amount) FILTER (WHERE e.kind = 'post_credit'    AND e.account_id = t.credit_account), 0) AS oc,
           count(*) FILTER (WHERE NOT (
               (e.kind IN ('pending_debit', 'release_debit', 'post_debit') AND e.account_id = t.debit_account)
            OR (e.kind IN ('pending_credit', 'release_credit', 'post_credit') AND e.account_id = t.credit_account))) AS stray
    FROM journal_entries e
    JOIN transfers t ON t.id = e.transfer_id
    GROUP BY e.transfer_id
), j AS (
    SELECT t.id,
           CASE WHEN t.timeout_seconds IS NOT NULL THEN t.amount ELSE 0 END AS reserved,
           CASE WHEN t.timeout_seconds IS NOT NULL AND coalesce(x.n_out, 0) > 0
                THEN t.amount ELSE 0 END AS released,
           coalesce(x.posted, 0) AS posted,
           coalesce(je.pd, 0) AS pd, coalesce(je.pc, 0) AS pc,
           coalesce(je.rd, 0) AS rd, coalesce(je.rc, 0) AS rc,
           coalesce(je.od, 0) AS od, coalesce(je.oc, 0) AS oc,
           coalesce(je.stray, 0) AS stray
    FROM transfers t
    LEFT JOIN x ON x.transfer_id = t.id
    LEFT JOIN je ON je.transfer_id = t.id
)
SELECT 'transfer ' || id || ': journal (debit/credit) pending ' || pd || '/' || pc
    || ', release ' || rd || '/' || rc || ', post ' || od || '/' || oc
    || ', misplaced ' || stray
    || '; history expects pending ' || reserved || ', release ' || released || ', post ' || posted
FROM j
WHERE pd <> reserved OR pc <> reserved
   OR rd <> released OR rc <> released
   OR od <> posted   OR oc <> posted
   OR stray > 0
ORDER BY id
LIMIT 50`

func checkI6(ctx context.Context, tx pgx.Tx) ([]string, error) {
	var all []string
	for _, sql := range []string{sqlI6Creation, sqlI6Moves, sqlI6Status, sqlI6Journal} {
		details, err := collect(ctx, tx, sql, pgx.RowTo[string])
		if err != nil {
			return nil, err
		}
		all = append(all, details...)
	}
	return all, nil
}
