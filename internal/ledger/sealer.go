package ledger

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
)

// Sealing (DESIGN §3 I8, §7): every SegmentSize journal entries become one
// journal_segments row whose manifest_hash chains the previous segment's
// manifest, the segment's range and its entries' hashes (see Manifest).

const sqlLastSegment = `
SELECT segment_no, last_seq, manifest_hash
FROM journal_segments ORDER BY segment_no DESC LIMIT 1`

const sqlEntryHash = `SELECT hash FROM journal_entries WHERE seq = $1`

// Appends commit in seq order (journal_head), so the entries after the last
// sealed seq that this statement sees are a gap-free prefix of what will
// ever be there.
const sqlSegmentEntries = `
SELECT seq, transfer_id, account_id, kind, amount, prev_hash, hash
FROM journal_entries WHERE seq > $1 ORDER BY seq LIMIT $2`

// A concurrent sealer that sealed the same segment first wins; this one
// inserts nothing.
const sqlInsertSegment = `
INSERT INTO journal_segments (segment_no, first_seq, last_seq, manifest_hash, sealed_at)
VALUES ($1, $2, $3, $4, $5)
ON CONFLICT DO NOTHING`

// SealAvailable seals every full segment of size entries that is not
// sealed yet and returns how many it sealed. It refuses to seal over a
// broken chain: the error names the first bad seq, and that segment stays
// unsealed for `ledgerctl verify` to report.
func (l *Ledger) SealAvailable(ctx context.Context, size int) (int, error) {
	if size < 1 {
		return 0, errValidation("segment size must be positive")
	}
	sealed := 0
	for ctx.Err() == nil {
		ok, err := l.sealNext(ctx, size)
		if err != nil {
			return sealed, err
		}
		if !ok {
			return sealed, nil
		}
		sealed++
	}
	return sealed, ctx.Err()
}

// sealNext seals the next segment if size unsealed entries exist. ok is
// false when there are too few entries, or when a concurrent sealer
// inserted the segment first.
func (l *Ledger) sealNext(ctx context.Context, size int) (ok bool, err error) {
	tx, err := l.pool.Begin(ctx)
	if err != nil {
		return false, errInternal(err, "begin")
	}
	defer func() { _ = tx.Rollback(ctx) }()

	var no, after int64
	var prevManifest []byte
	err = tx.QueryRow(ctx, sqlLastSegment).Scan(&no, &after, &prevManifest)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		prevManifest = ZeroHash
	case err != nil:
		return false, errInternal(err, "read last segment")
	}
	// The hash the first entry of the new segment must link to.
	link := ZeroHash
	if no > 0 {
		var h []byte
		if err := tx.QueryRow(ctx, sqlEntryHash, after).Scan(&h); err != nil {
			return false, errInternal(err, "read hash of sealed seq %d", after)
		}
		link = h
	}

	rows, err := tx.Query(ctx, sqlSegmentEntries, after, size)
	if err != nil {
		return false, errInternal(err, "read entries to seal")
	}
	type stored struct {
		e          Entry
		prev, hash []byte
	}
	entries, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (stored, error) {
		var s stored
		var kind string
		err := row.Scan(&s.e.Seq, &s.e.TransferID, &s.e.AccountID, &kind, &s.e.Amount, &s.prev, &s.hash)
		s.e.Kind = EntryKind(kind)
		return s, err
	})
	if err != nil {
		return false, errInternal(err, "read entries to seal")
	}
	if len(entries) < size {
		return false, nil
	}

	first, last := entries[0].e.Seq, entries[len(entries)-1].e.Seq
	m := NewManifest(prevManifest, no+1, first, last)
	for _, s := range entries {
		if !bytes.Equal(s.prev, link) {
			return false, errInternal(nil, "refusing to seal segment %d: seq %d does not link to its predecessor", no+1, s.e.Seq)
		}
		if !bytes.Equal(EntryHash(s.prev, s.e), s.hash) {
			return false, errInternal(nil, "refusing to seal segment %d: seq %d hash does not match its contents", no+1, s.e.Seq)
		}
		m.Add(s.hash)
		link = s.hash
	}
	tag, err := tx.Exec(ctx, sqlInsertSegment, no+1, first, last, m.Sum(), l.clock.Now())
	if err != nil {
		return false, errInternal(err, "insert segment %d", no+1)
	}
	if tag.RowsAffected() == 0 {
		return false, nil
	}
	if err := tx.Commit(ctx); err != nil {
		return false, errInternal(err, "commit segment %d", no+1)
	}
	l.log.InfoContext(ctx, "journal segment sealed", "segment_no", no+1, "first_seq", first, "last_seq", last)
	return true, nil
}

// Sealer periodically seals full journal segments. Time comes from the
// Ledger's clock.
type Sealer struct {
	l        *Ledger
	interval time.Duration
	size     int
	log      *slog.Logger
}

// NewSealer returns a Sealer that, every interval, seals every full
// segment of size entries.
func NewSealer(l *Ledger, interval time.Duration, size int, log *slog.Logger) (*Sealer, error) {
	if interval <= 0 {
		return nil, errors.New("sealer: interval must be positive")
	}
	if size < 1 {
		return nil, errors.New("sealer: segment size must be positive")
	}
	return &Sealer{l: l, interval: interval, size: size, log: log}, nil
}

// Run seals on every tick until ctx is cancelled. A failed pass is logged
// and retried on the next tick.
func (s *Sealer) Run(ctx context.Context) {
	t := s.l.clock.NewTicker(s.interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C():
			if _, err := s.l.SealAvailable(ctx, s.size); err != nil && ctx.Err() == nil {
				s.log.ErrorContext(ctx, "seal failed", "error", err)
			}
		}
	}
}
