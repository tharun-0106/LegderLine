package ledger

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"slices"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Verification of the hash chain and sealed segments (DESIGN §3 I8). This
// is the Go implementation that `ledgerctl verify` and the chaos harness
// run; invariant I8 checks the same rules independently in SQL.

// Querier is what Verify reads through; pgx.Tx and *pgxpool.Pool satisfy it.
type Querier interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// Problem is one verification failure, located at a journal seq.
type Problem struct {
	Seq    int64
	Detail string
}

func (p Problem) String() string { return fmt.Sprintf("seq %d: %s", p.Seq, p.Detail) }

// maxProblems bounds the problems a Report keeps; FirstBroken and
// ProblemCount still cover all of them.
const maxProblems = 1000

// Report is the outcome of Verify.
type Report struct {
	// Entries is how many journal entries were checked, LastSeq the
	// highest seq among them, and Head the seq journal_head points at.
	Entries, LastSeq, Head int64
	// Segments is how many sealed segments were checked and SealedThrough
	// the last seq they cover (0 if none).
	Segments, SealedThrough int64
	// FirstBroken is the lowest seq with a problem, 0 if there is none.
	FirstBroken int64
	// ProblemCount is how many problems were found; Problems holds up to
	// maxProblems of them, sorted by seq.
	ProblemCount int
	Problems     []Problem
}

// OK reports whether the journal verified clean.
func (r Report) OK() bool { return r.ProblemCount == 0 }

func (r *Report) add(seq int64, format string, args ...any) {
	if r.FirstBroken == 0 || seq < r.FirstBroken {
		r.FirstBroken = seq
	}
	r.ProblemCount++
	if len(r.Problems) < maxProblems {
		r.Problems = append(r.Problems, Problem{Seq: seq, Detail: fmt.Sprintf(format, args...)})
	}
}

const sqlVerifyHead = `SELECT last_seq, last_hash FROM journal_head`

const sqlVerifySegments = `
SELECT segment_no, first_seq, last_seq, manifest_hash
FROM journal_segments ORDER BY segment_no`

const sqlVerifyEntries = `
SELECT seq, transfer_id, account_id, kind, amount, prev_hash, hash
FROM journal_entries ORDER BY seq`

type segment struct {
	no, first, last int64
	manifest        []byte
}

// VerifyDB runs Verify in its own REPEATABLE READ, read-only transaction,
// so that the journal, its head and its segments are one snapshot.
func VerifyDB(ctx context.Context, pool *pgxpool.Pool) (Report, error) {
	tx, err := pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return Report{}, fmt.Errorf("verify: begin: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	return Verify(ctx, tx)
}

// Verify recomputes the whole hash chain and every segment manifest and
// reports what does not match. q must give a consistent snapshot (a
// REPEATABLE READ transaction) while others write. It checks that:
//
//   - each entry's hash is SHA-256(its prev_hash ‖ its canonical encoding);
//   - each entry's prev_hash is the stored hash of the entry before it in
//     seq order (zeros for the first);
//   - journal_head names the last entry's seq and hash;
//   - segments are numbered 1, 2, …, cover the journal from its first entry
//     with no gap or overlap, begin and end on existing entries, and each
//     manifest is the hash over the previous stored manifest, the segment's
//     range and its entries' stored hashes.
//
// An entry problem is reported at the entry's seq, a segment problem at the
// segment's first_seq and a head problem at the larger of the head's seq
// and the last entry's seq.
func Verify(ctx context.Context, q Querier) (Report, error) {
	var r Report
	var headHash []byte
	switch err := q.QueryRow(ctx, sqlVerifyHead).Scan(&r.Head, &headHash); err {
	case nil:
	case pgx.ErrNoRows:
		r.add(1, "journal_head is missing")
		r.Head = -1
	default:
		return Report{}, fmt.Errorf("verify: read head: %w", err)
	}

	rows, err := q.Query(ctx, sqlVerifySegments)
	if err != nil {
		return Report{}, fmt.Errorf("verify: read segments: %w", err)
	}
	segs, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (segment, error) {
		var s segment
		err := row.Scan(&s.no, &s.first, &s.last, &s.manifest)
		return s, err
	})
	if err != nil {
		return Report{}, fmt.Errorf("verify: read segments: %w", err)
	}
	r.Segments = int64(len(segs))
	if len(segs) > 0 {
		r.SealedThrough = segs[len(segs)-1].last
	}

	sv := segmentVerifier{r: &r, segs: segs}
	// The entries are read as raw binary column values: int8 and uuid in
	// Postgres's binary format are exactly the big-endian bytes of the
	// canonical encoding, text is its UTF-8 bytes, and bytea is the bytes
	// themselves. Hashing them directly, without decoding each row, keeps a
	// full verify cheap (EntryHash, which writers use, encodes the same).
	rows, err = q.Query(ctx, sqlVerifyEntries, pgx.QueryResultFormats{pgx.BinaryFormatCode})
	if err != nil {
		return Report{}, fmt.Errorf("verify: read journal: %w", err)
	}
	defer rows.Close()
	for _, fd := range rows.FieldDescriptions() {
		if fd.Format != pgx.BinaryFormatCode {
			return Report{}, fmt.Errorf("verify: column %s not in binary format (verify needs the extended protocol)", fd.Name)
		}
	}
	var predHash [HashSize]byte // stored hash of the previous entry; zeros before the first
	buf := make([]byte, 0, 2*HashSize+64)
	for rows.Next() {
		v := rows.RawValues()
		// seq, transfer_id, account_id, kind, amount, prev_hash, hash
		if len(v) != 7 || len(v[0]) != 8 || len(v[1]) != 16 || len(v[2]) != 16 || len(v[4]) != 8 {
			return Report{}, fmt.Errorf("verify: unexpected row shape after seq %d", r.LastSeq)
		}
		seq := int64(binary.BigEndian.Uint64(v[0])) //nolint:gosec // G115: int8 wire bytes are two's complement
		prevHash, storedHash := v[5], v[6]
		r.Entries++
		if !bytes.Equal(prevHash, predHash[:]) {
			if r.Entries == 1 {
				r.add(seq, "first entry's prev_hash is not zero")
			} else {
				r.add(seq, "prev_hash does not match the hash of seq %d", r.LastSeq)
			}
		}
		buf = append(buf[:0], prevHash...)
		buf = append(buf, v[0]...) // seq
		buf = append(buf, v[1]...) // transfer_id
		buf = append(buf, v[2]...) // account_id
		buf = append(buf, v[4]...) // amount
		buf = append(buf, v[3]...) // kind
		if sum := sha256.Sum256(buf); !bytes.Equal(sum[:], storedHash) {
			r.add(seq, "hash does not match the entry's contents")
		}
		sv.entry(seq, storedHash)
		if len(storedHash) == HashSize {
			copy(predHash[:], storedHash)
		} else {
			predHash = [HashSize]byte{0xff} // a stored hash of the wrong length links to nothing
		}
		r.LastSeq = seq
	}
	if err := rows.Err(); err != nil {
		return Report{}, fmt.Errorf("verify: read journal: %w", err)
	}
	sv.finish()

	if r.Head >= 0 {
		at := max(r.Head, r.LastSeq, 1)
		switch {
		case r.Head != r.LastSeq:
			r.add(at, "journal_head is at seq %d but the journal ends at seq %d", r.Head, r.LastSeq)
		case !bytes.Equal(headHash, predHash[:]):
			r.add(at, "journal_head's hash does not match the hash of seq %d", r.LastSeq)
		}
	}
	slices.SortStableFunc(r.Problems, func(a, b Problem) int { return cmp.Compare(a.Seq, b.Seq) })
	return r, nil
}

// segmentVerifier checks segments while the entries stream past in seq
// order.
type segmentVerifier struct {
	r    *Report
	segs []segment
	i    int // index of the segment the stream is in or before

	cur       *Manifest
	n         int64 // entries seen in segs[i]
	lastSeen  int64 // seq of the last entry seen in segs[i]
	prevLast  int64 // last_seq of the previous segment
	firstSeen bool  // whether the stream has entered segs[i]
	gap       bool  // whether an entry before segs[i] was reported
}

func (v *segmentVerifier) entry(seq int64, hash []byte) {
	for v.i < len(v.segs) && seq > v.segs[v.i].last {
		v.close()
	}
	if v.i >= len(v.segs) {
		return
	}
	s := v.segs[v.i]
	if seq < s.first {
		// After the previous segment and before this one: the segment
		// does not start at the first entry after its predecessor.
		if !v.gap {
			v.gap = true
			v.r.add(s.first, "segment %d does not start at the first entry after the previous segment (seq %d)", s.no, seq)
		}
		return
	}
	if !v.firstSeen {
		v.firstSeen = true
		if seq != s.first {
			v.r.add(s.first, "segment %d starts at seq %d, but its first entry is seq %d", s.no, s.first, seq)
		}
		v.start()
	}
	v.cur.Add(hash)
	v.n++
	v.lastSeen = seq
}

func (v *segmentVerifier) start() {
	s := v.segs[v.i]
	prev := ZeroHash
	if v.i > 0 {
		prev = v.segs[v.i-1].manifest
	}
	v.cur = NewManifest(prev, s.no, s.first, s.last)
}

// close finishes segs[i] and moves to the next segment.
func (v *segmentVerifier) close() {
	s := v.segs[v.i]
	if s.no != int64(v.i)+1 {
		v.r.add(s.first, "segment %d is numbered out of order (expected %d)", s.no, v.i+1)
	}
	if s.first <= v.prevLast {
		v.r.add(s.first, "segment %d starts at seq %d, overlapping the previous segment ending at %d", s.no, s.first, v.prevLast)
	}
	switch {
	case !v.firstSeen:
		v.r.add(s.first, "segment %d (seq %d–%d) has no entries", s.no, s.first, s.last)
	case v.lastSeen != s.last:
		v.r.add(s.first, "segment %d ends at seq %d, but its last entry is seq %d", s.no, s.last, v.lastSeen)
	case !bytes.Equal(v.cur.Sum(), s.manifest):
		v.r.add(s.first, "segment %d (seq %d–%d, %d entries) manifest does not match", s.no, s.first, s.last, v.n)
	}
	v.prevLast = s.last
	v.i++
	v.cur, v.n, v.lastSeen, v.firstSeen, v.gap = nil, 0, 0, false, false
}

func (v *segmentVerifier) finish() {
	for v.i < len(v.segs) {
		v.close()
	}
}
