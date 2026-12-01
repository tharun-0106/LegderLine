package chaos

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/tharun-0106/LegderLine/internal/invariants"
	"github.com/tharun-0106/LegderLine/internal/ledger"
)

// The journal.tamper fault (DESIGN §4): someone with superuser access edits
// the journal directly, bypassing the append-only trigger, and the hash
// chain must show it. A tamper damages its database for good, so it only
// ever runs on a seed's own database (or a test's fresh one), after the
// clean checks.

// TamperKind is one way of editing the journal by hand.
type TamperKind string

// Tamper kinds. "Sealed" below means the edited entry lies in a sealed
// segment, whose manifest covers the stored hashes.
const (
	// TamperAmount changes an entry's amount.
	TamperAmount TamperKind = "amount"
	// TamperAccount moves an entry to the transfer's other account.
	TamperAccount TamperKind = "account"
	// TamperKindFlip turns a debit entry into a credit entry or back.
	TamperKindFlip TamperKind = "kind"
	// TamperHash overwrites an entry's stored hash.
	TamperHash TamperKind = "hash"
	// TamperRehash changes an amount and recomputes that entry's hash, as
	// someone who knows the encoding would; the next link breaks.
	TamperRehash TamperKind = "rehash"
	// TamperDelete deletes an entry that has a successor.
	TamperDelete TamperKind = "delete"
	// TamperDeleteTail deletes the newest entry.
	TamperDeleteTail TamperKind = "delete_tail"
	// TamperReorder swaps the seqs of an entry and its successor.
	TamperReorder TamperKind = "reorder"
	// TamperAppend appends a correctly chained forged entry without
	// moving journal_head.
	TamperAppend TamperKind = "append"
	// TamperManifest edits a sealed segment's manifest hash.
	TamperManifest TamperKind = "manifest"
)

// TamperKinds lists every kind. TamperManifest needs a sealed segment.
var TamperKinds = []TamperKind{
	TamperAmount, TamperAccount, TamperKindFlip, TamperHash, TamperRehash,
	TamperDelete, TamperDeleteTail, TamperReorder, TamperAppend, TamperManifest,
}

// TamperCase is one applied tamper.
type TamperCase struct {
	Kind TamperKind
	// Seq is the edited entry (for TamperManifest, the segment's
	// first_seq).
	Seq int64
	// Expect is the first broken seq that ledger.Verify must report.
	Expect int64
}

func (c TamperCase) String() string {
	return fmt.Sprintf("%s at seq %d (expect first broken seq %d)", c.Kind, c.Seq, c.Expect)
}

type sealedRange struct{ no, first, last int64 }

// ApplyTamper edits the journal of the database behind pool in the way kind
// says, at an entry chosen with rng, and returns what verify must report.
// The journal needs at least two entries; TamperManifest needs a sealed
// segment.
func ApplyTamper(ctx context.Context, pool *pgxpool.Pool, kind TamperKind, rng *rand.Rand) (TamperCase, error) {
	tc := TamperCase{Kind: kind}
	var n int64
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM journal_entries`).Scan(&n); err != nil {
		return tc, fmt.Errorf("tamper: count entries: %w", err)
	}
	if n < 2 {
		return tc, errors.New("tamper: the journal needs at least two entries")
	}
	segs, err := sealedRanges(ctx, pool)
	if err != nil {
		return tc, err
	}

	// Kinds that need a successor pick among all but the last entry.
	pickFrom := n
	switch kind {
	case TamperDelete, TamperReorder, TamperRehash:
		pickFrom = n - 1
	}
	var s, last int64
	if err := pool.QueryRow(ctx, `SELECT seq FROM journal_entries ORDER BY seq OFFSET $1 LIMIT 1`,
		rng.Int64N(pickFrom)).Scan(&s); err != nil {
		return tc, fmt.Errorf("tamper: pick entry: %w", err)
	}
	if err := pool.QueryRow(ctx, `SELECT max(seq) FROM journal_entries`).Scan(&last); err != nil {
		return tc, fmt.Errorf("tamper: last entry: %w", err)
	}
	var next int64
	if s < last {
		if err := pool.QueryRow(ctx, `SELECT min(seq) FROM journal_entries WHERE seq > $1`, s).Scan(&next); err != nil {
			return tc, fmt.Errorf("tamper: next entry: %w", err)
		}
	}

	tx, err := pool.Begin(ctx)
	if err != nil {
		return tc, fmt.Errorf("tamper: begin: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	// Superuser only: skip triggers (the append-only guards and the
	// foreign keys) for this transaction.
	if _, err := tx.Exec(ctx, `SET LOCAL session_replication_role = replica`); err != nil {
		return tc, fmt.Errorf("tamper: bypass triggers: %w", err)
	}

	tc.Seq = s
	tc.Expect = s
	hashChanged := false // whether the stored hashes of sealed entries change
	exec := func(sql string, args ...any) error {
		tag, err := tx.Exec(ctx, sql, args...)
		if err != nil {
			return fmt.Errorf("tamper %s: %w", kind, err)
		}
		if tag.RowsAffected() != 1 {
			return fmt.Errorf("tamper %s: %d rows affected", kind, tag.RowsAffected())
		}
		return nil
	}
	switch kind {
	case TamperAmount:
		err = exec(`UPDATE journal_entries SET amount = amount + 1 WHERE seq = $1`, s)
	case TamperAccount:
		err = exec(`UPDATE journal_entries j SET account_id = (
			SELECT o.account_id FROM journal_entries o
			WHERE o.transfer_id = j.transfer_id AND o.account_id <> j.account_id LIMIT 1)
			WHERE seq = $1`, s)
	case TamperKindFlip:
		err = exec(`UPDATE journal_entries SET kind = CASE
			WHEN kind LIKE '%debit' THEN replace(kind, 'debit', 'credit')
			ELSE replace(kind, 'credit', 'debit') END
			WHERE seq = $1`, s)
	case TamperHash:
		hashChanged = true
		err = exec(`UPDATE journal_entries SET hash = sha256(hash) WHERE seq = $1`, s)
	case TamperRehash:
		hashChanged = true
		tc.Expect = next
		var e ledger.Entry
		var k string
		var prev []byte
		if err = tx.QueryRow(ctx, `SELECT seq, transfer_id, account_id, kind, amount, prev_hash
			FROM journal_entries WHERE seq = $1`, s).Scan(&e.Seq, &e.TransferID, &e.AccountID, &k, &e.Amount, &prev); err != nil {
			return tc, fmt.Errorf("tamper %s: read entry: %w", kind, err)
		}
		e.Kind = ledger.EntryKind(k)
		e.Amount++
		err = exec(`UPDATE journal_entries SET amount = $2, hash = $3 WHERE seq = $1`, s, e.Amount, ledger.EntryHash(prev, e))
	case TamperDelete:
		hashChanged = true
		tc.Expect = next
		err = exec(`DELETE FROM journal_entries WHERE seq = $1`, s)
	case TamperDeleteTail:
		hashChanged = true
		tc.Seq, tc.Expect = last, last
		err = exec(`DELETE FROM journal_entries WHERE seq = $1`, last)
	case TamperReorder:
		hashChanged = true
		if err = exec(`UPDATE journal_entries SET seq = -seq WHERE seq = $1`, s); err == nil {
			if err = exec(`UPDATE journal_entries SET seq = $1 WHERE seq = $2`, s, next); err == nil {
				err = exec(`UPDATE journal_entries SET seq = $1 WHERE seq = $2`, next, -s)
			}
		}
	case TamperAppend:
		var e ledger.Entry
		var k string
		var h []byte
		if err = tx.QueryRow(ctx, `SELECT seq, transfer_id, account_id, kind, amount, hash
			FROM journal_entries WHERE seq = $1`, last).Scan(&e.Seq, &e.TransferID, &e.AccountID, &k, &e.Amount, &h); err != nil {
			return tc, fmt.Errorf("tamper %s: read last entry: %w", kind, err)
		}
		e.Kind = ledger.EntryKind(k)
		e.Seq = last + 1
		tc.Seq, tc.Expect = e.Seq, e.Seq
		err = exec(`INSERT INTO journal_entries (seq, transfer_id, account_id, kind, amount, prev_hash, hash)
			VALUES ($1, $2, $3, $4, $5, $6, $7)`, e.Seq, e.TransferID, e.AccountID, k, e.Amount, h, ledger.EntryHash(h, e))
	case TamperManifest:
		if len(segs) == 0 {
			return tc, errors.New("tamper: manifest needs a sealed segment")
		}
		seg := segs[rng.IntN(len(segs))]
		tc.Seq, tc.Expect = seg.first, seg.first
		err = exec(`UPDATE journal_segments SET manifest_hash = sha256(manifest_hash) WHERE segment_no = $1`, seg.no)
	default:
		return tc, fmt.Errorf("tamper: unknown kind %q", kind)
	}
	if err != nil {
		return tc, err
	}
	if err := tx.Commit(ctx); err != nil {
		return tc, fmt.Errorf("tamper: commit: %w", err)
	}

	// Changing a sealed entry's stored hash, or which entries a segment
	// holds, breaks that segment's manifest, which verify reports at the
	// segment's first_seq.
	if hashChanged {
		for _, seg := range segs {
			if tc.Seq >= seg.first && tc.Seq <= seg.last {
				tc.Expect = min(tc.Expect, seg.first)
			}
		}
	}
	return tc, nil
}

func sealedRanges(ctx context.Context, pool *pgxpool.Pool) ([]sealedRange, error) {
	rows, err := pool.Query(ctx, `SELECT segment_no, first_seq, last_seq FROM journal_segments ORDER BY segment_no`)
	if err != nil {
		return nil, fmt.Errorf("tamper: read segments: %w", err)
	}
	segs, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (sealedRange, error) {
		var s sealedRange
		err := r.Scan(&s.no, &s.first, &s.last)
		return s, err
	})
	if err != nil {
		return nil, fmt.Errorf("tamper: read segments: %w", err)
	}
	return segs, nil
}

// TamperDetection is how the verifiers judged a tamper.
type TamperDetection struct {
	// Verify is ledger.Verify's report (`ledgerctl verify`).
	Verify ledger.Report
	// SQL holds the independent SQL implementation's problems
	// (invariants.CheckJournalSQL), sorted by seq.
	SQL []ledger.Problem
	// I8 holds the I8 violations invariants.Check reported.
	I8 []string
}

// Problems returns why the tamper counts as undetected: verify or the SQL
// check found nothing or put the first broken seq anywhere but tc.Expect,
// or invariants.Check reported no I8 violation. An empty result means
// every verifier caught it, at the right seq.
func (d TamperDetection) Problems(tc TamperCase) []string {
	var out []string
	switch {
	case d.Verify.OK():
		out = append(out, fmt.Sprintf("journal.tamper %s not detected by verify", tc))
	case d.Verify.FirstBroken != tc.Expect:
		out = append(out, fmt.Sprintf("journal.tamper %s: verify reported first broken seq %d (%v)",
			tc, d.Verify.FirstBroken, d.Verify.Problems))
	}
	switch {
	case len(d.SQL) == 0:
		out = append(out, fmt.Sprintf("journal.tamper %s not detected by the SQL check", tc))
	case d.SQL[0].Seq != tc.Expect:
		out = append(out, fmt.Sprintf("journal.tamper %s: the SQL check reported first broken seq %d (%v)",
			tc, d.SQL[0].Seq, d.SQL))
	}
	if len(d.I8) == 0 {
		out = append(out, fmt.Sprintf("journal.tamper %s not detected by I8", tc))
	}
	return out
}

// DetectTamper runs every verifier on the database behind pool.
func DetectTamper(ctx context.Context, pool *pgxpool.Pool) (TamperDetection, error) {
	var d TamperDetection
	var err error
	if d.Verify, err = ledger.VerifyDB(ctx, pool); err != nil {
		return d, err
	}
	if d.SQL, err = journalSQL(ctx, pool); err != nil {
		return d, err
	}
	err = invariants.Check(ctx, pool)
	var vs invariants.Violations
	switch {
	case errors.As(err, &vs):
		for _, v := range vs {
			if v.Invariant == "I8" {
				d.I8 = append(d.I8, v.Detail)
			}
		}
	case err != nil:
		return d, err
	}
	return d, nil
}

// tamper applies this seed's journal.tamper (kind and entry chosen from
// the seed) to its database and returns a violation for each way the
// verifiers missed it.
func (e *env) tamper(ctx context.Context, res *Result) ([]string, error) {
	var segments int64
	if err := e.pool.QueryRow(ctx, `SELECT count(*) FROM journal_segments`).Scan(&segments); err != nil {
		return nil, fmt.Errorf("chaos: tamper: count segments: %w", err)
	}
	kinds := TamperKinds
	if segments == 0 {
		kinds = slices.DeleteFunc(slices.Clone(kinds), func(k TamperKind) bool { return k == TamperManifest })
	}
	rng := rand.New(rand.NewPCG(e.seed, 0x7a3e9e5))
	tc, err := ApplyTamper(ctx, e.pool, kinds[rng.IntN(len(kinds))], rng)
	if err != nil {
		return nil, fmt.Errorf("chaos: %w", err)
	}
	res.Tamper = &tc
	d, err := DetectTamper(ctx, e.pool)
	if err != nil {
		return nil, fmt.Errorf("chaos: tamper: detect: %w", err)
	}
	problems := d.Problems(tc)
	res.TamperDetected = len(problems) == 0
	return problems, nil
}

// journalSQL runs invariants.CheckJournalSQL in its own REPEATABLE READ,
// read-only transaction.
func journalSQL(ctx context.Context, pool *pgxpool.Pool) ([]ledger.Problem, error) {
	tx, err := pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return nil, fmt.Errorf("chaos: journal SQL check: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	return invariants.CheckJournalSQL(ctx, tx)
}
