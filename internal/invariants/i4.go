package invariants

import (
	"context"

	"github.com/jackc/pgx/v5"
)

// I4 (ledger side): one key, one effect (DESIGN §3). Each transition records
// the idempotency key of the request that caused it. For every stored key,
// counting only transitions at or after the key's created_at (a key may be
// reused once the cleanup job has deleted it):
//   - the key touched at most one transfer;
//   - a key whose stored response is an error left no money effect: every
//     transfer it touched ended voided or expired, never posted or pending.
//
// The PSP side of I4 (at most one charge per key) comes with M4.
const sqlI4 = `
SELECT 'key ' || quote_literal(k.merchant_id) || '/' || quote_literal(k.key) || ': ' || CASE
    WHEN count(DISTINCT tt.transfer_id) > 1
        THEN 'touched ' || count(DISTINCT tt.transfer_id) || ' transfers'
    ELSE 'stored response ' || k.response_code || ' but transfer '
         || min(t.id::text) FILTER (WHERE t.status IN ('posted', 'pending'))
         || ' it touched is ' || min(t.status) FILTER (WHERE t.status IN ('posted', 'pending'))
END
FROM idempotency_keys k
JOIN transfer_transitions tt
  ON tt.idem_merchant_id = k.merchant_id AND tt.idem_key = k.key AND tt.at >= k.created_at
JOIN transfers t ON t.id = tt.transfer_id
GROUP BY k.merchant_id, k.key, k.response_code
HAVING count(DISTINCT tt.transfer_id) > 1
    OR (k.response_code >= 400 AND bool_or(t.status IN ('posted', 'pending')))
ORDER BY k.merchant_id, k.key
LIMIT 50`

func checkI4(ctx context.Context, tx pgx.Tx) ([]string, error) {
	return collect(ctx, tx, sqlI4, pgx.RowTo[string])
}
