package invariants

import (
	"context"

	"github.com/jackc/pgx/v5"

	"github.com/tharun-0106/LegderLine/internal/psp"
)

// I5: PSP ↔ ledger 1:1 (DESIGN §3). A payment is charged at the PSP under
// its own ID as the key.
//
// The ledger side holds after every commit, so it always runs: a payment's
// status agrees with its transfer (succeeded ⇔ posted for the payment's
// amount; failed ⇔ voided or expired; pending ⇔ pending, or expired while
// recovery catches up).
//
// The PSP side diffs a mock PSP's charge log (WithPSPCharges) against
// payments. It allows a captured charge whose payment is still pending:
// Post-RPC, the webhook or recovery is on its way. Whether anything is left
// pending once they have run is checked by the caller. A charge log only
// covers the payments charged through that PSP, so the reverse direction
// is checked for the payments in the log.

const sqlI5Ledger = `
SELECT 'payment ' || p.id || ': ' || CASE
    WHEN t.timeout_seconds IS NULL THEN 'transfer ' || t.id || ' is not two-phase'
    WHEN p.amount <> t.amount OR p.currency <> t.currency
        THEN p.amount || ' ' || p.currency || ' but transfer ' || t.id || ' reserves ' || t.amount || ' ' || t.currency
    WHEN p.status = 'succeeded'
        THEN 'succeeded but transfer ' || t.id || ' is ' || t.status || ' with ' || coalesce(x.posted, 0) || ' posted'
    ELSE p.status || ' but transfer ' || t.id || ' is ' || t.status
END
FROM payments p
JOIN transfers t ON t.id = p.pending_transfer_id
LEFT JOIN (
    SELECT transfer_id, max(amount) AS posted
    FROM transfer_transitions WHERE to_status = 'posted'
    GROUP BY transfer_id
) x ON x.transfer_id = t.id
WHERE t.timeout_seconds IS NULL
   OR p.amount <> t.amount OR p.currency <> t.currency
   OR (p.status = 'succeeded' AND (t.status <> 'posted' OR coalesce(x.posted, 0) <> p.amount))
   OR (p.status = 'failed' AND t.status NOT IN ('voided', 'expired'))
   OR (p.status = 'pending' AND t.status NOT IN ('pending', 'expired'))
ORDER BY p.id
LIMIT 50`

// $1..$5 are the charge log as parallel arrays.
const sqlI5PSP = `
WITH c AS (
    SELECT * FROM unnest($1::text[], $2::text[], $3::bigint[], $4::text[], $5::text[])
        AS c(key, charge_id, amount, currency, status)
), n AS (
    SELECT key, count(*) AS charges FROM c GROUP BY key
)
SELECT 'charge ' || c.charge_id || ' (key ' || c.key || ', ' || c.status || '): ' || CASE
    WHEN n.charges > 1 THEN 'key charged ' || n.charges || ' times'
    WHEN p.id IS NULL THEN 'no payment with this key'
    WHEN c.amount <> p.amount OR c.currency <> p.currency
        THEN c.amount || ' ' || c.currency || ' but payment is ' || p.amount || ' ' || p.currency
    WHEN c.status = 'captured' AND p.status = 'failed' THEN 'captured but payment failed'
    WHEN c.status = 'captured' AND p.status = 'pending' AND t.status = 'expired'
        THEN 'captured but the payment''s hold expired, so it can never be posted'
    WHEN c.status = 'declined' AND p.status = 'succeeded' THEN 'declined but payment succeeded'
    ELSE 'payment ' || p.status || ' records charge ' || coalesce(p.psp_charge_id, 'none')
END
FROM c
JOIN n ON n.key = c.key
LEFT JOIN payments p ON p.id::text = c.key
LEFT JOIN transfers t ON t.id = p.pending_transfer_id
WHERE n.charges > 1
   OR p.id IS NULL
   OR c.amount <> p.amount OR c.currency <> p.currency
   OR (c.status = 'captured' AND p.status = 'failed')
   OR (c.status = 'captured' AND p.status = 'pending' AND t.status = 'expired')
   OR (c.status = 'declined' AND p.status = 'succeeded')
   OR (p.status <> 'pending' AND p.psp_charge_id IS DISTINCT FROM c.charge_id)
ORDER BY c.key, c.charge_id
LIMIT 50`

func checkI5(charges []psp.Charge, havePSP bool) func(context.Context, pgx.Tx) ([]string, error) {
	return func(ctx context.Context, tx pgx.Tx) ([]string, error) {
		all, err := collect(ctx, tx, sqlI5Ledger, pgx.RowTo[string])
		if err != nil || !havePSP {
			return all, err
		}
		n := len(charges)
		keys, ids, currencies, statuses := make([]string, n), make([]string, n), make([]string, n), make([]string, n)
		amounts := make([]int64, n)
		for i, c := range charges {
			keys[i], ids[i], amounts[i], currencies[i], statuses[i] = c.Key, c.ID, c.Amount, c.Currency, string(c.Status)
		}
		rows, err := tx.Query(ctx, sqlI5PSP, keys, ids, amounts, currencies, statuses)
		if err != nil {
			return nil, err
		}
		fromPSP, err := pgx.CollectRows(rows, pgx.RowTo[string])
		if err != nil {
			return nil, err
		}
		return append(all, fromPSP...), nil
	}
}
