package ledger_test

import (
	"context"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/tharun-0106/LegderLine/internal/clock"
	"github.com/tharun-0106/LegderLine/internal/ledger"
	"github.com/tharun-0106/LegderLine/internal/testdb"
)

// These tests always run the singlewriter path; the rest of the suite runs
// in the mode `make test` selects (testdb.WriteModeEnv), so it covers both.

func newSingleWriter(t *testing.T, shards, batch int) *ledger.Ledger {
	t.Helper()
	l, err := ledger.Open(testdb.Pool(t), clock.NewFake(epoch), slog.New(slog.DiscardHandler),
		ledger.Options{WriteMode: ledger.WriteSingleWriter, Shards: shards, BatchSize: batch})
	require.NoError(t, err)
	t.Cleanup(l.Close)
	return l
}

// TestSingleWriterHotAccount sends 1,000 concurrent transfers from 50
// wallets into one hot account. All succeed, the hot balance is exact, and
// the writers batch them.
func TestSingleWriterHotAccount(t *testing.T) {
	t.Parallel()
	const (
		wallets   = 50
		transfers = 1000
		amount    = 10
	)
	l := newSingleWriter(t, 4, 32)
	pool := testdb.Pool(t)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	hot := wallet(t, l)
	payers := make([]ledger.Account, wallets)
	crossShard := 0
	for i := range payers {
		payers[i] = funded(t, l, transfers/wallets*amount)
		if ledger.ShardOf(l, payers[i].ID) != ledger.ShardOf(l, hot.ID) {
			crossShard++
		}
	}
	require.Positive(t, crossShard, "some payers should sit on another shard than the hot account")
	batches0, applied0 := ledger.WriterStats(l)

	errs := make(chan error, transfers)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := range transfers {
		wg.Go(func() {
			<-start
			_, created, err := l.CreateTransfer(ctx, transfer(payers[i%wallets], hot, amount))
			if err == nil && !created {
				err = context.Canceled // unreachable: fresh IDs
			}
			errs <- err
		})
	}
	close(start)
	wg.Wait()
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}

	require.Equal(t, int64(transfers*amount), available(t, l, hot.ID))
	require.Equal(t, int64(transfers), account(t, l, hot.ID).Version, "version counts transfers, not batches")
	for _, p := range payers {
		require.Zero(t, available(t, l, p.ID))
	}
	batches, applied := ledger.WriterStats(l)
	batches, applied = batches-batches0, applied-applied0
	require.Equal(t, int64(transfers), applied)
	require.Less(t, batches, applied, "the writers should batch concurrent transfers")
	t.Logf("%d transfers in %d batches", applied, batches)
	requireInvariants(t, pool)
}

// TestSingleWriterBatchOutcomes runs one batch holding every kind of
// outcome. Each request gets its own answer, judged against the requests
// before it in the batch, and only the accepted transfers are stored.
func TestSingleWriterBatchOutcomes(t *testing.T) {
	t.Parallel()
	l := newSingleWriter(t, 4, 32)
	pool := testdb.Pool(t)
	ctx := context.Background()

	src := source(t, l)
	w := funded(t, l, 100)
	w2 := wallet(t, l)
	usd := mustAccount(t, l, ledger.NewAccount{Currency: "USD", NormalBalance: ledger.NormalCredit, AllowNegative: true})
	existing := mustTransfer(t, l, transfer(src, w2, 5))

	ok := transfer(w, w2, 60)
	existingDiff := ledger.NewTransfer{ID: existing.ID, DebitAccount: src.ID, CreditAccount: w2.ID, Amount: 6, Currency: "INR"}
	dupDiff := ok
	dupDiff.Amount = 61
	hold := pending(w, w2, 40, 60)
	unknown := transfer(w, ledger.Account{ID: uuid.New()}, 1)
	wrongCurrency := transfer(usd, w2, 1)

	batch := []ledger.NewTransfer{
		ok,                  // 0: created
		transfer(w, w2, 50), // 1: only 40 left after 0
		{ID: existing.ID, DebitAccount: src.ID, CreditAccount: w2.ID, Amount: 5, Currency: "INR"}, // 2: existing, same fields
		existingDiff,  // 3
		ok,            // 4: repeats 0
		dupDiff,       // 5: repeats 0's ID with other fields
		unknown,       // 6
		hold,          // 7: reserves the last 40
		wrongCurrency, // 8
	}
	res := ledger.ApplyBatch(ctx, l, batch)
	require.Len(t, res, len(batch))

	require.NoError(t, res[0].Err)
	require.True(t, res[0].Created)
	require.Equal(t, ledger.Transfer{ID: ok.ID, DebitAccount: w.ID, CreditAccount: w2.ID, Amount: 60, Currency: "INR",
		Status: ledger.StatusPosted, PostedAmount: 60, CreatedAt: epoch}, res[0].Transfer)
	requireCode(t, res[1].Err, ledger.CodeInsufficientFunds)
	require.NoError(t, res[2].Err)
	require.False(t, res[2].Created)
	require.Equal(t, existing, res[2].Transfer)
	requireCode(t, res[3].Err, ledger.CodeExistsWithDifferentFields)
	require.NoError(t, res[4].Err)
	require.False(t, res[4].Created)
	require.Equal(t, res[0].Transfer, res[4].Transfer)
	requireCode(t, res[5].Err, ledger.CodeExistsWithDifferentFields)
	requireCode(t, res[6].Err, ledger.CodeNotFound)
	require.NoError(t, res[7].Err)
	require.True(t, res[7].Created)
	require.Equal(t, ledger.StatusPending, res[7].Transfer.Status)
	require.Equal(t, epoch.Add(60*time.Second), *res[7].Transfer.ExpiresAt)
	requireCode(t, res[8].Err, ledger.CodeValidationFailed)

	require.Zero(t, available(t, l, w.ID))
	require.Equal(t, ledger.Balances{Posted: 65, Pending: 40, Available: 65}, account(t, l, w2.ID).Balances())
	require.Equal(t, []string{"->posted:60"}, transitionsOf(t, pool, ok.ID))
	require.Equal(t, []string{"D post_debit:60", "C post_credit:60"}, entriesOf(t, pool, res[0].Transfer))
	require.Equal(t, []string{"D pending_debit:40", "C pending_credit:40"}, entriesOf(t, pool, res[7].Transfer))
	for _, id := range []uuid.UUID{batch[1].ID, unknown.ID, wrongCurrency.ID} {
		var n int
		require.NoError(t, pool.QueryRow(ctx, `SELECT count(*) FROM transfers WHERE id = $1`, id).Scan(&n))
		require.Zero(t, n, "rejected transfer %s must not be stored", id)
	}
	requireInvariants(t, pool)
}

// TestSingleWriterBesidePerTxPaths races shard-written creates against
// posts and voids, which stay on the per-transaction path, on the same
// accounts. Both lock accounts FOR UPDATE in ascending order and append
// the journal last, so nothing deadlocks and the counters stay exact.
func TestSingleWriterBesidePerTxPaths(t *testing.T) {
	t.Parallel()
	const holds = 40
	l := newSingleWriter(t, 4, 8)
	pool := testdb.Pool(t)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	payer := funded(t, l, 100_000)
	merchant := funded(t, l, holds) // covers its outgoing holds whatever the order
	ids := make([]uuid.UUID, holds)
	for i := range ids {
		ids[i] = mustTransfer(t, l, pending(payer, merchant, 100, 3600)).ID
	}

	errs := make(chan error, 3*holds)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i, id := range ids {
		wg.Go(func() {
			<-start
			var err error
			if i%2 == 0 {
				_, err = l.PostPending(ctx, id, 60)
			} else {
				_, err = l.VoidPending(ctx, id)
			}
			errs <- err
		})
		wg.Go(func() {
			<-start
			_, _, err := l.CreateTransfer(ctx, transfer(payer, merchant, 7))
			errs <- err
		})
		wg.Go(func() {
			<-start
			_, _, err := l.CreateTransfer(ctx, pending(merchant, payer, 1, 3600))
			errs <- err
		})
	}
	close(start)
	wg.Wait()
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}
	// merchant: its funding, +60 per post (20), +7 per create (40); it
	// reserves 1 per outgoing hold (40) from its posted balance.
	const posted = holds + 20*60 + 40*7
	require.Equal(t, ledger.Balances{Posted: posted, Pending: -40, Available: posted - 40},
		account(t, l, merchant.ID).Balances())
	requireInvariants(t, pool)
}

func TestSingleWriterLifecycle(t *testing.T) {
	t.Parallel()
	pool := testdb.Pool(t)
	log := slog.New(slog.DiscardHandler)

	for _, tc := range []struct {
		in   string
		want ledger.WriteMode
	}{{"", ledger.WriteRowLock}, {"rowlock", ledger.WriteRowLock}, {"singlewriter", ledger.WriteSingleWriter}} {
		got, err := ledger.ParseWriteMode(tc.in)
		require.NoError(t, err)
		require.Equal(t, tc.want, got)
	}
	_, err := ledger.ParseWriteMode("batch")
	require.Error(t, err)
	_, err = ledger.Open(pool, clock.NewFake(epoch), log, ledger.Options{WriteMode: "batch"})
	require.Error(t, err)
	_, err = ledger.Open(pool, clock.NewFake(epoch), log, ledger.Options{WriteMode: ledger.WriteSingleWriter, Shards: -1})
	require.Error(t, err)

	rl, err := ledger.Open(pool, clock.NewFake(epoch), log, ledger.Options{})
	require.NoError(t, err)
	require.Equal(t, ledger.WriteRowLock, rl.WriteMode())
	rl.Close() // no-op

	l := newSingleWriter(t, 2, 4)
	require.Equal(t, ledger.WriteSingleWriter, l.WriteMode())
	src, w := source(t, l), wallet(t, l)

	// A caller whose context is already done gets internal (indeterminate),
	// and the writer does not apply its transfer.
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	n := transfer(src, w, 5)
	_, _, err = l.CreateTransfer(cancelled, n)
	requireCode(t, err, ledger.CodeInternal)
	require.Equal(t, ledger.OutcomeIndeterminate, ledger.CodeInternal.Outcome())
	mustTransfer(t, l, transfer(src, w, 1)) // let the shard drain the cancelled request first
	var stored int
	require.NoError(t, pool.QueryRow(context.Background(), `SELECT count(*) FROM transfers WHERE id = $1`, n.ID).Scan(&stored))
	require.Zero(t, stored)

	l.Close()
	l.Close()
	_, _, err = l.CreateTransfer(context.Background(), transfer(src, w, 5))
	requireCode(t, err, ledger.CodeInternal)
	requireInvariants(t, pool)
}
