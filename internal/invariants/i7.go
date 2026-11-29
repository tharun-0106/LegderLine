package invariants

import (
	"context"

	"github.com/jackc/pgx/v5"
)

// I7: exactly-once event effects (DESIGN §3). Checked on every snapshot:
//
//   - Source: every final payment has exactly one outbox event, of the
//     type matching its status, whose payload agrees with the payment; a
//     pending payment has none; every payment event is about a payment.
//     The event is written in the transaction that settles the payment.
//   - Every consumer_dedup row names an event in the outbox: nothing was
//     applied that was never emitted.
//   - The notifications consumer applied each event once: every
//     notification has its dedup row, every dedup row has exactly one
//     notification, and the notification is about the event's payment.
//
// That every event was eventually published and applied is checked by the
// caller once the relay and the consumers have drained (as with I5's
// "nothing left pending").

const sqlI7Source = `
WITH ev AS (
    SELECT aggregate_id, count(*) AS n, string_agg(type, ', ' ORDER BY type) AS types
    FROM outbox
    WHERE type LIKE 'payment.%'
    GROUP BY aggregate_id
)
SELECT 'payment ' || p.id || ' is ' || p.status || ' but has '
       || CASE WHEN ev.n IS NULL THEN 'no event' ELSE 'events ' || ev.types END
FROM payments p
LEFT JOIN ev ON ev.aggregate_id = p.id
WHERE (p.status = 'pending' AND ev.n IS NOT NULL)
   OR (p.status <> 'pending' AND (ev.n IS NULL OR ev.n <> 1 OR ev.types <> 'payment.' || p.status))
UNION ALL
SELECT 'event ' || o.id || ' (' || o.type || ') is about ' || o.aggregate_id || ', which is not a payment'
FROM outbox o
LEFT JOIN payments p ON p.id = o.aggregate_id
WHERE o.type LIKE 'payment.%' AND p.id IS NULL
UNION ALL
SELECT 'event ' || o.id || ' (' || o.type || '): payload ' || o.payload::text
       || ' disagrees with payment ' || p.id || ' (' || p.amount || ' ' || p.currency || ', ' || p.status || ')'
FROM outbox o
JOIN payments p ON p.id = o.aggregate_id
WHERE o.type = 'payment.' || p.status
  AND (o.payload->>'payment_id' IS DISTINCT FROM p.id::text
    OR o.payload->>'amount' IS DISTINCT FROM p.amount::text
    OR o.payload->>'currency' IS DISTINCT FROM p.currency::text
    OR o.payload->>'status' IS DISTINCT FROM p.status)
ORDER BY 1
LIMIT 50`

const sqlI7Dedup = `
SELECT 'consumer ' || quote_literal(d.consumer) || ' applied event ' || d.event_id || ', which is not in the outbox'
FROM consumer_dedup d
LEFT JOIN outbox o ON o.id = d.event_id
WHERE o.id IS NULL
ORDER BY d.consumer, d.event_id
LIMIT 50`

const sqlI7Notifications = `
WITH n AS (
    SELECT event_id, count(*) AS n, min(payment_id::text) AS payment_id, max(payment_id::text) AS payment_id_max
    FROM notifications
    GROUP BY event_id
), d AS (
    SELECT event_id FROM consumer_dedup WHERE consumer = 'notifications'
)
SELECT 'notifications: event ' || coalesce(n.event_id, d.event_id) || ' ' || CASE
    WHEN d.event_id IS NULL THEN 'has ' || n.n || ' notification(s) but no dedup row'
    WHEN n.n IS NULL THEN 'has a dedup row but no notification'
    WHEN n.n > 1 THEN 'was applied ' || n.n || ' times'
    ELSE 'notifies payment ' || n.payment_id || ' but the event is about ' || coalesce(o.aggregate_id::text, 'nothing')
END
FROM n
FULL JOIN d ON d.event_id = n.event_id
LEFT JOIN outbox o ON o.id = coalesce(n.event_id, d.event_id)
WHERE d.event_id IS NULL
   OR n.n IS NULL
   OR n.n > 1
   OR n.payment_id IS DISTINCT FROM o.aggregate_id::text
   OR n.payment_id_max IS DISTINCT FROM o.aggregate_id::text
ORDER BY 1
LIMIT 50`

func checkI7(ctx context.Context, tx pgx.Tx) ([]string, error) {
	var all []string
	for _, q := range []string{sqlI7Source, sqlI7Dedup, sqlI7Notifications} {
		got, err := collect(ctx, tx, q, pgx.RowTo[string])
		if err != nil {
			return nil, err
		}
		all = append(all, got...)
	}
	return all, nil
}
