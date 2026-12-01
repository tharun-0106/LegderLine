package ledger

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"hash"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// Hash chain (DESIGN §3 I8, §7). Each journal entry stores
//
//	hash = SHA-256(prev_hash ‖ canonical entry)
//
// where prev_hash is the hash of the entry before it in seq order (32 zero
// bytes for the first entry) and the canonical entry is the fixed-width
//
//	int64 seq ‖ transfer_id (16 bytes) ‖ account_id (16 bytes) ‖ int64 amount ‖ kind (UTF-8)
//
// with big-endian two's-complement integers. This is exactly Postgres's
// int8send(seq) ‖ uuid_send(transfer_id) ‖ uuid_send(account_id) ‖
// int8send(amount) ‖ convert_to(kind, 'UTF8'), which the migration's
// backfill and invariant I8 compute in SQL. kind is last, so the encoding
// is unambiguous.
//
// Appends are serialised by the single journal_head row (last_seq,
// last_hash): a writer advances it by the number of entries it appends,
// which locks the row until its transaction ends, so seqs are handed out in
// commit order and every committed prefix of the journal is visible.

// HashSize is the length of entry hashes and manifest hashes.
const HashSize = sha256.Size

// ZeroHash is the prev_hash of the first entry and the previous manifest of
// the first segment.
var ZeroHash = make([]byte, HashSize)

// EntryHash returns SHA-256(prev ‖ canonical e).
func EntryHash(prev []byte, e Entry) []byte {
	h := sha256.New()
	h.Write(prev)
	writeInt64(h, e.Seq)
	h.Write(e.TransferID[:])
	h.Write(e.AccountID[:])
	writeInt64(h, e.Amount)
	h.Write([]byte(e.Kind))
	return h.Sum(nil)
}

// Manifest accumulates a segment's manifest hash:
//
//	SHA-256(prev manifest ‖ int64 segment_no ‖ int64 first_seq ‖ int64 last_seq ‖ entry hashes in seq order)
//
// prev is ZeroHash for segment 1.
type Manifest struct{ h hash.Hash }

// NewManifest starts the manifest of segment no covering [first, last].
func NewManifest(prev []byte, no, first, last int64) *Manifest {
	h := sha256.New()
	h.Write(prev)
	writeInt64(h, no)
	writeInt64(h, first)
	writeInt64(h, last)
	return &Manifest{h: h}
}

// Add adds the next entry hash of the segment.
func (m *Manifest) Add(entryHash []byte) { m.h.Write(entryHash) }

// Sum returns the manifest hash.
func (m *Manifest) Sum() []byte { return m.h.Sum(nil) }

func writeInt64(h hash.Hash, v int64) {
	var b [8]byte
	binary.BigEndian.PutUint64(b[:], uint64(v)) //nolint:gosec // G115: two's-complement bytes, as int8send
	h.Write(b[:])
}

// sqlAdvanceHead locks the head and reserves n seqs. last_hash is not
// changed here, so RETURNING gives the previous head.
const sqlAdvanceHead = `
UPDATE journal_head SET last_seq = last_seq + $1
RETURNING last_seq - $1, last_hash`

// sqlInsertEntries inserts the entries and moves the head's hash to the
// last one, in one statement.
const sqlInsertEntries = `
WITH ins AS (
    INSERT INTO journal_entries (seq, transfer_id, account_id, kind, amount, prev_hash, hash)
    SELECT * FROM unnest($1::bigint[], $2::uuid[], $3::uuid[], $4::text[], $5::bigint[], $6::bytea[], $7::bytea[])
    RETURNING 1
), head AS (
    UPDATE journal_head SET last_hash = $8 RETURNING 1
)
SELECT (SELECT count(*) FROM ins), (SELECT count(*) FROM head)`

// appendEntries appends entries (their Seq is assigned here) to the
// journal in tx, chained after the current head. It locks journal_head
// until tx ends, so callers append once, after taking every other lock
// they need (account and payment locks), to keep the lock order acyclic.
func appendEntries(ctx context.Context, tx pgx.Tx, entries []Entry) error {
	n := int64(len(entries))
	if n == 0 {
		return nil
	}
	var lastSeq int64
	var prev []byte
	if err := tx.QueryRow(ctx, sqlAdvanceHead, n).Scan(&lastSeq, &prev); err != nil {
		return errInternal(err, "advance journal head")
	}
	seqs := make([]int64, n)
	transfers := make([]uuid.UUID, n)
	accounts := make([]uuid.UUID, n)
	kinds := make([]string, n)
	amounts := make([]int64, n)
	prevs := make([][]byte, n)
	hashes := make([][]byte, n)
	for i := range entries {
		e := &entries[i]
		e.Seq = lastSeq + int64(i) + 1
		h := EntryHash(prev, *e)
		seqs[i], transfers[i], accounts[i], kinds[i], amounts[i] = e.Seq, e.TransferID, e.AccountID, string(e.Kind), e.Amount
		prevs[i], hashes[i] = prev, h
		prev = h
	}
	var inserted, heads int64
	if err := tx.QueryRow(ctx, sqlInsertEntries, seqs, transfers, accounts, kinds, amounts, prevs, hashes, prev).
		Scan(&inserted, &heads); err != nil {
		return errInternal(err, "insert journal entries")
	}
	if inserted != n || heads != 1 {
		return errInternal(nil, "insert journal entries: %d of %d inserted, %d heads moved", inserted, n, heads)
	}
	return nil
}

// entryPair is one debit-side and one credit-side entry of the same amount.
func entryPair(transferID, debitID, creditID uuid.UUID, debitKind, creditKind EntryKind, amount int64) []Entry {
	return []Entry{
		{TransferID: transferID, AccountID: debitID, Kind: debitKind, Amount: amount},
		{TransferID: transferID, AccountID: creditID, Kind: creditKind, Amount: amount},
	}
}
