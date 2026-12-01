package ledger

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"log/slog"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/tharun-0106/LegderLine/internal/clock"
)

// singlewriter write path (DESIGN §6). Accounts are hashed into N shards.
// Each shard has one goroutine that drains a channel of create-transfer
// requests and applies up to B of them per database transaction, then
// answers each caller. A transfer goes to the shard of the lower of its two
// accounts' shards; the shard goroutine holds its own shard's mutex for the
// batch and takes the mutexes of the higher shards its batch touches, in
// ascending order, so shards are always locked in ascending order and
// cannot deadlock.
//
// A batch still locks its accounts FOR UPDATE (in ascending ID order) and
// appends the journal last, exactly like the rowlock path. So the shard
// writers can share accounts with the paths that stay per-transaction (post,
// void, expiry, the payment service's *Tx calls) and with other processes.
// What batching saves on a hot account is one lock, one counter update and
// one journal append per batch instead of per transfer.

// WriteMode selects how CreateTransfer writes (LEDGER_WRITE_MODE).
type WriteMode string

// Write modes.
const (
	// WriteRowLock creates each transfer in its own transaction.
	WriteRowLock WriteMode = "rowlock"
	// WriteSingleWriter creates transfers in batches, one writer per shard.
	WriteSingleWriter WriteMode = "singlewriter"
)

// ParseWriteMode parses a LEDGER_WRITE_MODE value; "" is rowlock.
func ParseWriteMode(s string) (WriteMode, error) {
	switch WriteMode(s) {
	case "", WriteRowLock:
		return WriteRowLock, nil
	case WriteSingleWriter:
		return WriteSingleWriter, nil
	}
	return "", fmt.Errorf("ledger: write mode must be %q or %q, got %q", WriteRowLock, WriteSingleWriter, s)
}

// Defaults for Options in singlewriter mode. Every batch still takes the
// one journal_head lock to append, so shards do not commit in parallel;
// more of them only split the queue into smaller batches. Two keep the
// cross-shard path in use while batching as well as one does (M9 bench).
const (
	DefaultShards    = 2
	DefaultBatchSize = 100
)

// maxBatchAttempts bounds how often a batch is re-run after a writer outside
// the shards created one of its transfer IDs first.
const maxBatchAttempts = 3

// Options configures Open.
type Options struct {
	// WriteMode is rowlock (the default) or singlewriter.
	WriteMode WriteMode
	// Shards is the number of shard writers in singlewriter mode (0 =
	// DefaultShards). Each holds one pool connection while it runs a batch.
	Shards int
	// BatchSize is the most transfers one shard transaction applies (0 =
	// DefaultBatchSize).
	BatchSize int
}

// Open returns a Ledger in the given write mode. In singlewriter mode it
// starts the shard writers; Close stops them.
func Open(pool *pgxpool.Pool, clk clock.Clock, log *slog.Logger, opts Options) (*Ledger, error) {
	mode, err := ParseWriteMode(string(opts.WriteMode))
	if err != nil {
		return nil, err
	}
	l := New(pool, clk, log)
	if mode == WriteRowLock {
		return l, nil
	}
	if opts.Shards < 0 || opts.BatchSize < 0 {
		return nil, fmt.Errorf("ledger: shards and batch size must not be negative, got %d and %d", opts.Shards, opts.BatchSize)
	}
	if opts.Shards == 0 {
		opts.Shards = DefaultShards
	}
	if opts.BatchSize == 0 {
		opts.BatchSize = DefaultBatchSize
	}
	l.sw = newSingleWriter(l, opts.Shards, opts.BatchSize)
	return l, nil
}

// WriteMode reports l's write mode.
func (l *Ledger) WriteMode() WriteMode {
	if l.sw != nil {
		return WriteSingleWriter
	}
	return WriteRowLock
}

// Close stops the shard writers in singlewriter mode, after their running
// batches. Transfers still queued are answered internal (indeterminate;
// they were not applied), and later CreateTransfer calls fail the same
// way. It is a no-op in rowlock mode and safe to call more than once.
func (l *Ledger) Close() {
	if l.sw != nil {
		l.sw.close()
	}
}

type swRequest struct {
	ctx           context.Context // the caller's; only checked for cancellation
	n             NewTransfer
	merchant, key *string // the caller's idempotency key (I4)
	reply         chan swResult
}

type swResult struct {
	t       Transfer
	created bool
	err     error
}

type shard struct {
	// mu is held by whichever shard writer is running a batch that touches
	// this shard's accounts.
	mu   sync.Mutex
	reqs chan *swRequest
}

type singleWriter struct {
	l      *Ledger
	shards []*shard
	batch  int

	closed    chan struct{} // closed by close
	stopped   chan struct{} // closed once every shard goroutine has returned
	closeOnce sync.Once
	wg        sync.WaitGroup

	batches, applied atomic.Int64 // batch transactions committed, transfers created
}

func newSingleWriter(l *Ledger, shards, batch int) *singleWriter {
	w := &singleWriter{l: l, batch: batch, closed: make(chan struct{}), stopped: make(chan struct{})}
	for range shards {
		w.shards = append(w.shards, &shard{reqs: make(chan *swRequest, batch)})
	}
	for i := range w.shards {
		w.wg.Go(func() { w.run(i) })
	}
	return w
}

func (w *singleWriter) close() {
	w.closeOnce.Do(func() {
		close(w.closed)
		w.wg.Wait()
		close(w.stopped)
	})
}

// shardOf hashes an account to its shard.
func (w *singleWriter) shardOf(id uuid.UUID) int {
	h := fnv.New64a()
	_, _ = h.Write(id[:])                         // a hash.Hash never returns an error
	return int(h.Sum64() % uint64(len(w.shards))) //nolint:gosec // G115: the result is below len(w.shards)
}

// submit hands n to its shard writer and waits for the answer.
func (w *singleWriter) submit(ctx context.Context, n NewTransfer) (Transfer, bool, error) {
	merchant, key := idempotencyKeyFrom(ctx)
	r := &swRequest{ctx: ctx, n: n, merchant: merchant, key: key, reply: make(chan swResult, 1)}
	s := min(w.shardOf(n.DebitAccount), w.shardOf(n.CreditAccount))
	select {
	case <-w.closed:
		return Transfer{}, false, errInternal(nil, "ledger is closed")
	default:
	}
	select {
	case w.shards[s].reqs <- r:
	case <-w.closed:
		return Transfer{}, false, errInternal(nil, "ledger is closed")
	case <-ctx.Done():
		return Transfer{}, false, errInternal(ctx.Err(), "queue transfer %s", n.ID)
	}
	select {
	case res := <-r.reply:
		return res.t, res.created, res.err
	case <-ctx.Done():
		// The writer may still apply it: indeterminate.
		return Transfer{}, false, errInternal(ctx.Err(), "wait for transfer %s", n.ID)
	case <-w.stopped:
		select {
		case res := <-r.reply:
			return res.t, res.created, res.err
		default:
			// Queued after the writer drained its channel: never applied.
			return Transfer{}, false, errInternal(nil, "ledger is closed")
		}
	}
}

// run is shard i's writer.
func (w *singleWriter) run(i int) {
	s := w.shards[i]
	for {
		var first *swRequest
		select {
		case <-w.closed:
			w.drain(s)
			return
		case first = <-s.reqs:
		}
		batch := []*swRequest{first}
	fill:
		for len(batch) < w.batch {
			select {
			case r := <-s.reqs:
				batch = append(batch, r)
			default:
				break fill
			}
		}
		w.process(i, batch)
	}
}

// drain answers the requests left in s once the writer is closed.
func (w *singleWriter) drain(s *shard) {
	for {
		select {
		case r := <-s.reqs:
			r.reply <- swResult{err: errInternal(nil, "ledger is closed")}
		default:
			return
		}
	}
}

// process runs one batch for shard i and answers its callers.
func (w *singleWriter) process(i int, batch []*swRequest) {
	live := batch[:0]
	for _, r := range batch {
		if err := r.ctx.Err(); err != nil {
			// The caller has gone; not applying it keeps the answer it got
			// (indeterminate) honest either way.
			r.reply <- swResult{err: errInternal(err, "transfer %s cancelled before it was applied", r.n.ID)}
			continue
		}
		live = append(live, r)
	}
	if len(live) == 0 {
		return
	}

	// Lock this shard and every higher shard the batch touches, ascending.
	locks := []int{i}
	for _, r := range live {
		if o := max(w.shardOf(r.n.DebitAccount), w.shardOf(r.n.CreditAccount)); o != i && !slices.Contains(locks, o) {
			locks = append(locks, o)
		}
	}
	slices.Sort(locks)
	for _, s := range locks {
		w.shards[s].mu.Lock()
	}
	results := w.apply(context.Background(), live)
	for _, s := range slices.Backward(locks) {
		w.shards[s].mu.Unlock()
	}
	for k, r := range live {
		r.reply <- results[k]
	}
}

// errBatchConflict means a writer outside the shards inserted one of the
// batch's transfer IDs after the batch read them; the batch is re-run.
var errBatchConflict = errors.New("transfer id created concurrently")

// apply runs a batch in one transaction, re-running it after an ID
// conflict. Any batch-level failure answers every request internal
// (indeterminate): even a request rejected in memory was judged against
// state that may never have committed.
func (w *singleWriter) apply(ctx context.Context, batch []*swRequest) []swResult {
	var err error
	for range maxBatchAttempts {
		var results []swResult
		var created int
		results, created, err = w.applyTx(ctx, batch)
		if err == nil {
			w.batches.Add(1)
			w.applied.Add(int64(created))
			return results
		}
		if !errors.Is(err, errBatchConflict) {
			break
		}
	}
	w.l.log.ErrorContext(ctx, "single writer batch failed", "transfers", len(batch), "error", err)
	results := make([]swResult, len(batch))
	for k := range results {
		results[k].err = errInternal(err, "apply transfer batch")
	}
	return results
}

const sqlLockAccountSet = `SELECT ` + accountColumns + ` FROM accounts WHERE id = ANY($1) ORDER BY id FOR UPDATE`

const sqlSelectTransferSet = `
SELECT ` + transferColumns + `,
       coalesce((SELECT max(tt.amount) FROM transfer_transitions tt
                 WHERE tt.transfer_id = transfers.id AND tt.to_status = 'posted'), 0)
FROM transfers WHERE id = ANY($1)`

const sqlInsertTransferSet = `
INSERT INTO transfers (id, debit_account, credit_account, amount, currency, status,
                       timeout_seconds, expires_at, created_at)
SELECT u.id, u.debit, u.credit, u.amount, u.currency, u.status, u.timeout, u.expires, $9
FROM unnest($1::uuid[], $2::uuid[], $3::uuid[], $4::bigint[], $5::text[], $6::text[],
            $7::integer[], $8::timestamptz[])
     AS u(id, debit, credit, amount, currency, status, timeout, expires)
ON CONFLICT (id) DO NOTHING
RETURNING ` + transferColumns + `, CASE status WHEN 'posted' THEN amount ELSE 0 END`

const sqlUpdateCounterSet = `
UPDATE accounts a
SET debits_pending = u.dp, debits_posted = u.dpo, credits_pending = u.cp, credits_posted = u.cpo,
    version = a.version + u.n
FROM unnest($1::uuid[], $2::bigint[], $3::bigint[], $4::bigint[], $5::bigint[], $6::bigint[])
     AS u(id, dp, dpo, cp, cpo, n)
WHERE a.id = u.id`

const sqlInsertTransitionSet = `
INSERT INTO transfer_transitions (transfer_id, from_status, to_status, amount, at, idem_merchant_id, idem_key)
SELECT u.t, NULL, u.s, u.a, $4, u.m, u.k
FROM unnest($1::uuid[], $2::text[], $3::bigint[], $5::text[], $6::text[]) AS u(t, s, a, m, k)`

// accepted is a transfer the batch creates.
type accepted struct {
	n   NewTransfer
	req *swRequest
}

// applyTx runs one attempt of a batch. It returns each request's result
// and how many transfers it created.
func (w *singleWriter) applyTx(ctx context.Context, batch []*swRequest) ([]swResult, int, error) {
	l := w.l
	tx, err := l.pool.Begin(ctx)
	if err != nil {
		return nil, 0, fmt.Errorf("begin: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }() // no-op after Commit

	// 1. Lock every account of the batch, ascending.
	var ids []uuid.UUID
	for _, r := range batch {
		ids = append(ids, r.n.DebitAccount, r.n.CreditAccount)
	}
	slices.SortFunc(ids, func(a, b uuid.UUID) int { return bytes.Compare(a[:], b[:]) })
	ids = slices.Compact(ids)
	rows, err := tx.Query(ctx, sqlLockAccountSet, ids)
	if err != nil {
		return nil, 0, fmt.Errorf("lock accounts: %w", err)
	}
	locked, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (Account, error) { return scanAccount(r) })
	if err != nil {
		return nil, 0, fmt.Errorf("lock accounts: %w", err)
	}
	accts := make(map[uuid.UUID]*Account, len(locked))
	for k := range locked {
		accts[locked[k].ID] = &locked[k]
	}

	// 2. Transfers that already exist, so an existing ID wins over every
	// other outcome, as on the rowlock path.
	tids := make([]uuid.UUID, len(batch))
	for k, r := range batch {
		tids[k] = r.n.ID
	}
	rows, err = tx.Query(ctx, sqlSelectTransferSet, tids)
	if err != nil {
		return nil, 0, fmt.Errorf("read transfers: %w", err)
	}
	found, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (Transfer, error) { return scanTransfer(r) })
	if err != nil {
		return nil, 0, fmt.Errorf("read transfers: %w", err)
	}
	existing := make(map[uuid.UUID]Transfer, len(found))
	for _, t := range found {
		existing[t.ID] = t
	}

	// 3. Decide each request in arrival order against the in-memory
	// counters. A request whose result is not final yet is answered from
	// the inserted row once the batch commits: as its creator, or as a
	// repeat of an ID created earlier in the batch.
	results := make([]swResult, len(batch))
	const (
		decided = iota
		creates
		repeats
	)
	outcome := make([]int, len(batch))
	inBatch := make(map[uuid.UUID]NewTransfer)
	var acc []accepted
	applied := make(map[uuid.UUID]int64) // transfers applied per account
	for k, r := range batch {
		n := r.n
		if t, ok := existing[n.ID]; ok {
			results[k].t, results[k].created, results[k].err = sameOrConflict(t, n)
			continue
		}
		if first, ok := inBatch[n.ID]; ok {
			if _, _, err := sameOrConflict(provisional(first), n); err != nil {
				results[k].err = err
			} else {
				outcome[k] = repeats
			}
			continue
		}
		if results[k].err = decide(accts, n); results[k].err != nil {
			continue
		}
		outcome[k] = creates
		inBatch[n.ID] = n
		applied[n.DebitAccount]++
		applied[n.CreditAccount]++
		acc = append(acc, accepted{n: n, req: r})
	}
	if len(acc) == 0 {
		return results, 0, nil
	}

	// 4. Insert the transfers. A missing row means a writer outside the
	// shards created that ID since step 2: re-run the batch.
	now := l.clock.Now()
	created, err := insertTransferSet(ctx, tx, acc, now)
	if err != nil {
		return nil, 0, err
	}
	if len(created) != len(acc) {
		return nil, 0, errBatchConflict
	}

	// 5. Counters, once per account.
	if err := writeCounterSet(ctx, tx, accts, applied); err != nil {
		return nil, 0, err
	}

	// 6. One journal append for the batch (head lock last), then the
	// creating transitions, each with its own request's idempotency key.
	var entries []Entry
	for _, a := range acc {
		dk, ck := KindPostDebit, KindPostCredit
		if a.n.Pending {
			dk, ck = KindPendingDebit, KindPendingCredit
		}
		entries = append(entries, entryPair(a.n.ID, a.n.DebitAccount, a.n.CreditAccount, dk, ck, a.n.Amount)...)
	}
	if err := appendEntries(ctx, tx, entries); err != nil {
		return nil, 0, err
	}
	if err := insertTransitionSet(ctx, tx, acc, created, now); err != nil {
		return nil, 0, err
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, 0, fmt.Errorf("commit: %w", err)
	}

	for k, r := range batch {
		switch outcome[k] {
		case creates:
			results[k].t, results[k].created = created[r.n.ID], true
		case repeats:
			results[k].t = created[r.n.ID]
		}
	}
	return results, len(acc), nil
}

// decide applies n to the locked accounts in accts if it is valid against
// them, and leaves them unchanged otherwise.
func decide(accts map[uuid.UUID]*Account, n NewTransfer) error {
	debit, credit := accts[n.DebitAccount], accts[n.CreditAccount]
	// Report a missing account in ascending order, as lockAccounts does.
	first, second := n.DebitAccount, n.CreditAccount
	if bytes.Compare(first[:], second[:]) > 0 {
		first, second = second, first
	}
	for _, id := range []uuid.UUID{first, second} {
		if accts[id] == nil {
			return errNotFound("account %s not found", id)
		}
	}
	if err := checkCurrency(n, *debit, *credit); err != nil {
		return err
	}
	d, c := *debit, *credit
	if _, _, err := applyCreate(&d, &c, n); err != nil {
		return err
	}
	*debit, *credit = d, c
	return nil
}

// provisional is the transfer n will create, for comparing a repeated ID
// within one batch; sameOrConflict reads only its fields.
func provisional(n NewTransfer) Transfer {
	t := Transfer{ID: n.ID, DebitAccount: n.DebitAccount, CreditAccount: n.CreditAccount, Amount: n.Amount, Currency: n.Currency}
	if n.Pending {
		secs := int32(n.TimeoutSeconds) //nolint:gosec // G115: validated ≤ MaxTimeoutSeconds
		t.TimeoutSeconds = &secs
	}
	return t
}

func insertTransferSet(ctx context.Context, tx pgx.Tx, acc []accepted, now time.Time) (map[uuid.UUID]Transfer, error) {
	k := len(acc)
	ids, debits, credits := make([]uuid.UUID, k), make([]uuid.UUID, k), make([]uuid.UUID, k)
	amounts := make([]int64, k)
	currencies, statuses := make([]string, k), make([]string, k)
	timeouts := make([]*int32, k)
	expires := make([]*time.Time, k)
	for i, a := range acc {
		n := a.n
		ids[i], debits[i], credits[i], amounts[i], currencies[i] = n.ID, n.DebitAccount, n.CreditAccount, n.Amount, n.Currency
		statuses[i] = string(StatusPosted)
		if n.Pending {
			statuses[i] = string(StatusPending)
			secs := int32(n.TimeoutSeconds) //nolint:gosec // G115: validated ≤ MaxTimeoutSeconds
			exp := now.Add(time.Duration(n.TimeoutSeconds) * time.Second)
			timeouts[i], expires[i] = &secs, &exp
		}
	}
	rows, err := tx.Query(ctx, sqlInsertTransferSet, ids, debits, credits, amounts, currencies, statuses, timeouts, expires, now)
	if err != nil {
		return nil, fmt.Errorf("insert transfers: %w", err)
	}
	inserted, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (Transfer, error) { return scanTransfer(r) })
	if err != nil {
		return nil, fmt.Errorf("insert transfers: %w", err)
	}
	out := make(map[uuid.UUID]Transfer, len(inserted))
	for _, t := range inserted {
		out[t.ID] = t
	}
	return out, nil
}

// writeCounterSet writes the counters of every account the batch changed;
// version grows by the number of transfers applied to it, as it would
// with one transaction per transfer.
func writeCounterSet(ctx context.Context, tx pgx.Tx, accts map[uuid.UUID]*Account, applied map[uuid.UUID]int64) error {
	var ids []uuid.UUID
	var dp, dpo, cp, cpo, n []int64
	for id, cnt := range applied {
		a := accts[id]
		ids = append(ids, id)
		dp, dpo, cp, cpo = append(dp, a.DebitsPending), append(dpo, a.DebitsPosted), append(cp, a.CreditsPending), append(cpo, a.CreditsPosted)
		n = append(n, cnt)
	}
	tag, err := tx.Exec(ctx, sqlUpdateCounterSet, ids, dp, dpo, cp, cpo, n)
	if err != nil {
		return fmt.Errorf("update accounts: %w", err)
	}
	if tag.RowsAffected() != int64(len(ids)) {
		return fmt.Errorf("update accounts: %d of %d rows affected", tag.RowsAffected(), len(ids))
	}
	return nil
}

func insertTransitionSet(ctx context.Context, tx pgx.Tx, acc []accepted, created map[uuid.UUID]Transfer, now time.Time) error {
	k := len(acc)
	ids := make([]uuid.UUID, k)
	statuses := make([]string, k)
	amounts := make([]int64, k)
	merchants, keys := make([]*string, k), make([]*string, k)
	for i, a := range acc {
		t := created[a.n.ID]
		ids[i], statuses[i], amounts[i] = t.ID, string(t.Status), t.Amount
		merchants[i], keys[i] = a.req.merchant, a.req.key
	}
	tag, err := tx.Exec(ctx, sqlInsertTransitionSet, ids, statuses, amounts, now, merchants, keys)
	if err != nil {
		return fmt.Errorf("insert transitions: %w", err)
	}
	if tag.RowsAffected() != int64(k) {
		return fmt.Errorf("insert transitions: %d of %d inserted", tag.RowsAffected(), k)
	}
	return nil
}
