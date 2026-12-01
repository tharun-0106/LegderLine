package ledger_test

import (
	"context"
	"encoding/hex"
	"log/slog"
	"sync"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/tharun-0106/LegderLine/internal/clock"
	"github.com/tharun-0106/LegderLine/internal/invariants"
	"github.com/tharun-0106/LegderLine/internal/ledger"
	"github.com/tharun-0106/LegderLine/internal/testdb"
)

// TestEntryHashGolden pins the canonical encoding (the expected values were
// computed independently with Python hashlib): changing it would make
// every stored chain fail to verify.
func TestEntryHashGolden(t *testing.T) {
	t.Parallel()
	e := ledger.Entry{
		Seq:        42,
		TransferID: uuid.MustParse("11111111-2222-3333-4444-555555555555"),
		AccountID:  uuid.MustParse("66666666-7777-8888-9999-aaaaaaaaaaaa"),
		Kind:       ledger.KindPostCredit,
		Amount:     12345,
	}
	h := ledger.EntryHash(ledger.ZeroHash, e)
	require.Equal(t, "8da833421c433c988b481957987ce861aff63cb0a86287ef8e2b4dc7bfbea2b9", hex.EncodeToString(h))
	m := ledger.NewManifest(ledger.ZeroHash, 1, 42, 42)
	m.Add(h)
	require.Equal(t, "13ba788ddf0fae86f45dbaae7bf161dfda3472b1f84b7c417ca9169c9ff99420", hex.EncodeToString(m.Sum()))
}

// TestEntryHashMatchesSQL checks the Go encoding against the SQL one that
// the migration's backfill and invariant I8 use, including negative and
// extreme integers.
func TestEntryHashMatchesSQL(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	pool := testdb.Pool(t)
	prev := ledger.EntryHash(ledger.ZeroHash, ledger.Entry{Seq: 1, Kind: ledger.KindPendingDebit, Amount: 1})
	for _, e := range []ledger.Entry{
		{Seq: 1, TransferID: uuid.New(), AccountID: uuid.New(), Kind: ledger.KindPendingDebit, Amount: 1},
		{Seq: 1 << 40, TransferID: uuid.New(), AccountID: uuid.New(), Kind: ledger.KindReleaseCredit, Amount: 1<<63 - 1},
		{Seq: -7, TransferID: uuid.Nil, AccountID: uuid.New(), Kind: ledger.KindPostDebit, Amount: -1},
	} {
		var sqlHash []byte
		require.NoError(t, pool.QueryRow(ctx, `SELECT sha256($1::bytea || int8send($2::bigint) || uuid_send($3::uuid)
			|| uuid_send($4::uuid) || int8send($5::bigint) || convert_to($6::text, 'UTF8'))`,
			prev, e.Seq, e.TransferID, e.AccountID, e.Amount, string(e.Kind)).Scan(&sqlHash))
		require.Equal(t, sqlHash, ledger.EntryHash(prev, e), "entry %+v", e)

		var sqlManifest []byte
		require.NoError(t, pool.QueryRow(ctx, `SELECT sha256($1::bytea || int8send($2::bigint) || int8send($3::bigint)
			|| int8send($4::bigint) || $5::bytea || $6::bytea)`, prev, int64(3), e.Seq, e.Seq+1, sqlHash, prev).Scan(&sqlManifest))
		m := ledger.NewManifest(prev, 3, e.Seq, e.Seq+1)
		m.Add(sqlHash)
		m.Add(prev)
		require.Equal(t, sqlManifest, m.Sum())
	}
	requireInvariants(t, pool)
}

func freshLedger(t *testing.T) (*ledger.Ledger, *pgxpool.Pool) {
	t.Helper()
	pool := testdb.Fresh(t)
	return testdb.Ledger(t, pool, clock.NewFake(epoch), slog.New(slog.DiscardHandler)), pool
}

func requireVerified(t *testing.T, pool *pgxpool.Pool) ledger.Report {
	t.Helper()
	r, err := ledger.VerifyDB(context.Background(), pool)
	require.NoError(t, err)
	require.True(t, r.OK(), "verify: %v", r.Problems)
	return r
}

// TestChainUnderConcurrency runs single-phase transfers and racing
// post/void/expire on a few accounts from many goroutines. The chain must
// verify, and seqs must be gap-free, since a seq is taken from
// journal_head inside the appending transaction.
func TestChainUnderConcurrency(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	l, pool := freshLedger(t)
	src := source(t, l)
	accts := []ledger.Account{wallet(t, l), wallet(t, l), wallet(t, l)}
	for _, a := range accts {
		mustTransfer(t, l, transfer(src, a, 10_000))
	}

	var wg sync.WaitGroup
	for g := range 16 {
		wg.Go(func() {
			for i := range 20 {
				a, b := accts[(g+i)%3], accts[(g+i+1)%3]
				if i%2 == 0 {
					_, _, _ = l.CreateTransfer(ctx, transfer(a, b, int64(1+i)))
					continue
				}
				tr, _, err := l.CreateTransfer(ctx, pending(a, b, 5, 60))
				if err != nil {
					continue
				}
				var inner sync.WaitGroup
				inner.Go(func() { _, _ = l.PostPending(ctx, tr.ID, 3) })
				inner.Go(func() { _, _ = l.VoidPending(ctx, tr.ID) })
				inner.Wait()
			}
		})
	}
	wg.Wait()

	r := requireVerified(t, pool)
	require.Positive(t, r.Entries)
	require.Equal(t, r.Entries, r.LastSeq, "seqs are not gap-free")
	require.Equal(t, r.LastSeq, r.Head)
	requireInvariants(t, pool)
}

// TestRolledBackAppendLeavesNoGap: a transaction that appended entries and
// rolled back also rolls back its head move, so the next append reuses
// the seqs.
func TestRolledBackAppendLeavesNoGap(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	l, pool := freshLedger(t)
	src, w := source(t, l), wallet(t, l)
	mustTransfer(t, l, transfer(src, w, 10))

	tx, err := pool.Begin(ctx)
	require.NoError(t, err)
	_, _, err = l.CreateTransferTx(ctx, tx, transfer(src, w, 5))
	require.NoError(t, err)
	require.NoError(t, tx.Rollback(ctx))

	mustTransfer(t, l, transfer(src, w, 7))
	r := requireVerified(t, pool)
	require.EqualValues(t, 4, r.Entries)
	require.EqualValues(t, 4, r.LastSeq)
	requireInvariants(t, pool)
}

// TestSealer seals only full segments, never twice, also with concurrent
// sealers, and refuses to seal over a broken chain.
func TestSealer(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	l, pool := freshLedger(t)
	src, w := source(t, l), wallet(t, l)
	for range 13 { // 26 entries
		mustTransfer(t, l, transfer(src, w, 1))
	}

	_, err := l.SealAvailable(ctx, 0)
	requireCode(t, err, ledger.CodeValidationFailed)
	n, err := l.SealAvailable(ctx, 8)
	require.NoError(t, err)
	require.Equal(t, 3, n)
	n, err = l.SealAvailable(ctx, 8)
	require.NoError(t, err)
	require.Zero(t, n, "a partial segment must stay unsealed")
	r := requireVerified(t, pool)
	require.EqualValues(t, 3, r.Segments)
	require.EqualValues(t, 24, r.SealedThrough)

	// 40 more entries; 8 sealers race over the next 8 segments (66 / 8).
	for range 20 {
		mustTransfer(t, l, transfer(src, w, 1))
	}
	var wg sync.WaitGroup
	var mu sync.Mutex
	total := 0
	for range 8 {
		wg.Go(func() {
			n, err := l.SealAvailable(ctx, 8)
			assert.NoError(t, err)
			mu.Lock()
			total += n
			mu.Unlock()
		})
	}
	wg.Wait()
	require.Equal(t, 5, total, "each segment is sealed exactly once")
	r = requireVerified(t, pool)
	require.EqualValues(t, 8, r.Segments)
	require.EqualValues(t, 64, r.SealedThrough)

	// Break an unsealed entry; the sealer must refuse that segment.
	for range 3 {
		mustTransfer(t, l, transfer(src, w, 1))
	}
	tx, err := pool.Begin(ctx)
	require.NoError(t, err)
	_, err = tx.Exec(ctx, `SET LOCAL session_replication_role = replica`)
	require.NoError(t, err)
	_, err = tx.Exec(ctx, `UPDATE journal_entries SET amount = amount + 1 WHERE seq = 67`)
	require.NoError(t, err)
	require.NoError(t, tx.Commit(ctx))
	n, err = l.SealAvailable(ctx, 8)
	require.ErrorContains(t, err, "refusing to seal segment 9: seq 67 hash does not match")
	require.Zero(t, n)

	r, err = ledger.VerifyDB(ctx, pool)
	require.NoError(t, err)
	require.EqualValues(t, 67, r.FirstBroken)
	require.EqualValues(t, 8, r.Segments)
	// The tamper breaks I2 and I8; the test ends with that check.
	err = invariants.Check(ctx, pool)
	require.ErrorContains(t, err, "I8: seq 67: hash does not match")
}
