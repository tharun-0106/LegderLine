package invariants

import (
	"cmp"
	"context"
	"fmt"
	"slices"

	"github.com/jackc/pgx/v5"

	"github.com/tharun-0106/LegderLine/internal/ledger"
)

// I8: tamper evidence (DESIGN §3). The journal's hash chain and the sealed
// segments' manifests verify end to end. Check computes it entirely in SQL
// (CheckJournalSQL), independently of the Go implementation (ledger.Verify,
// behind `ledgerctl verify`), so each checks the other's encoding; the
// chaos harness runs both on every seed and every tamper:
//
//   - every entry's hash = sha256(prev_hash ‖ int8send(seq) ‖
//     uuid_send(transfer_id) ‖ uuid_send(account_id) ‖ int8send(amount) ‖
//     convert_to(kind, 'UTF8')), and its prev_hash is the stored hash of the
//     entry before it in seq order (32 zero bytes for the first);
//   - journal_head names the last entry's seq and hash (an empty journal:
//     seq 0 and zeros), so dropping or appending entries at the tail shows;
//   - segments are numbered 1, 2, … by seq, each starts at the first entry
//     after the previous one and ends on an entry, and its manifest_hash =
//     sha256(previous manifest_hash (zeros for the first) ‖
//     int8send(segment_no) ‖ int8send(first_seq) ‖ int8send(last_seq) ‖ its
//     entries' hashes in seq order).

const sqlZeroHash = `decode(repeat('00', 32), 'hex')`

const sqlI8Entries = `
WITH e AS (
    SELECT seq, prev_hash, hash,
           lag(seq)  OVER (ORDER BY seq) AS pred_seq,
           lag(hash) OVER (ORDER BY seq) AS pred_hash,
           sha256(prev_hash || int8send(seq) || uuid_send(transfer_id) || uuid_send(account_id)
                  || int8send(amount) || convert_to(kind, 'UTF8')) AS computed
    FROM journal_entries
)
SELECT seq, CASE
           WHEN pred_seq IS NULL AND prev_hash <> ` + sqlZeroHash + ` THEN 'first entry''s prev_hash is not zero'
           WHEN pred_seq IS NOT NULL AND prev_hash <> pred_hash THEN 'prev_hash does not match the hash of seq ' || pred_seq
           ELSE 'hash does not match the entry''s contents'
       END
FROM e
WHERE prev_hash <> coalesce(pred_hash, ` + sqlZeroHash + `) OR hash <> computed
ORDER BY seq
LIMIT 50`

const sqlI8Head = `
SELECT greatest(h.last_seq, l.seq, 1), 'journal_head ' || CASE
           WHEN h.last_seq IS NULL THEN 'is missing'
           WHEN h.last_seq <> coalesce(l.seq, 0)
               THEN 'is at seq ' || h.last_seq || ' but the journal ends at seq ' || coalesce(l.seq, 0)
           ELSE 'hash does not match the hash of seq ' || coalesce(l.seq, 0)
       END
FROM (SELECT 1) AS one
LEFT JOIN journal_head h ON true
LEFT JOIN LATERAL (SELECT seq, hash FROM journal_entries ORDER BY seq DESC LIMIT 1) l ON true
WHERE h.last_seq IS NULL
   OR h.last_seq <> coalesce(l.seq, 0)
   OR h.last_hash <> coalesce(l.hash, ` + sqlZeroHash + `)`

const sqlI8Segments = `
WITH s AS (
    SELECT segment_no, first_seq, last_seq, manifest_hash,
           row_number() OVER w AS pos,
           coalesce(lag(last_seq) OVER w, 0) AS prev_last,
           coalesce(lag(manifest_hash) OVER w, ` + sqlZeroHash + `) AS prev_manifest
    FROM journal_segments
    WINDOW w AS (ORDER BY segment_no)
), c AS (
    SELECT s.*,
           (SELECT min(seq) FROM journal_entries e WHERE e.seq > s.prev_last) AS next_seq,
           agg.max_seq, agg.n, agg.hashes
    FROM s
    CROSS JOIN LATERAL (
        SELECT max(seq) AS max_seq, count(*) AS n, string_agg(hash, ''::bytea ORDER BY seq) AS hashes
        FROM journal_entries e
        WHERE e.seq BETWEEN s.first_seq AND s.last_seq
    ) agg
)
SELECT first_seq, 'segment ' || segment_no || ' (seq ' || first_seq || '-' || last_seq || '): ' || CASE
           WHEN segment_no <> pos THEN 'numbered out of order (expected ' || pos || ')'
           WHEN first_seq <= prev_last THEN 'overlaps the previous segment, which ends at seq ' || prev_last
           WHEN n = 0 THEN 'has no entries'
           WHEN next_seq IS DISTINCT FROM first_seq
               THEN 'does not start at the first entry after the previous segment (seq '
                    || coalesce(next_seq::text, 'none') || ')'
           WHEN max_seq <> last_seq THEN 'ends at seq ' || last_seq || ' but its last entry is seq ' || max_seq
           ELSE 'manifest does not match'
       END
FROM c
WHERE segment_no <> pos
   OR first_seq <= prev_last
   OR n = 0
   OR next_seq IS DISTINCT FROM first_seq
   OR max_seq <> last_seq
   OR manifest_hash <> sha256(prev_manifest || int8send(segment_no) || int8send(first_seq)
                              || int8send(last_seq) || hashes)
ORDER BY segment_no
LIMIT 50`

func checkI8(ctx context.Context, tx pgx.Tx) ([]string, error) {
	ps, err := CheckJournalSQL(ctx, tx)
	if err != nil {
		return nil, err
	}
	out := make([]string, len(ps))
	for i, p := range ps {
		out[i] = p.String()
	}
	return out, nil
}

// CheckJournalSQL is I8 computed in SQL, independently of ledger.Verify.
// It returns the problems sorted by seq (at most 50 per rule), located as
// ledger.Verify locates them: an entry problem at its seq, a segment
// problem at its first_seq, a head problem at the larger of the head's seq
// and the last entry's. Run it in a REPEATABLE READ transaction for a
// consistent result while others write.
func CheckJournalSQL(ctx context.Context, tx pgx.Tx) ([]ledger.Problem, error) {
	var out []ledger.Problem
	for _, sql := range []string{sqlI8Entries, sqlI8Head, sqlI8Segments} {
		rows, err := tx.Query(ctx, sql)
		if err != nil {
			return nil, fmt.Errorf("invariants: I8 (SQL): %w", err)
		}
		ps, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (ledger.Problem, error) {
			var p ledger.Problem
			err := r.Scan(&p.Seq, &p.Detail)
			return p, err
		})
		if err != nil {
			return nil, fmt.Errorf("invariants: I8 (SQL): %w", err)
		}
		out = append(out, ps...)
	}
	slices.SortStableFunc(out, func(a, b ledger.Problem) int { return cmp.Compare(a.Seq, b.Seq) })
	return out, nil
}
