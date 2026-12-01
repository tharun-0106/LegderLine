package ledger

import (
	"context"

	"github.com/google/uuid"
)

// BatchResult is one request's answer from ApplyBatch.
type BatchResult struct {
	Transfer Transfer
	Created  bool
	Err      error
}

// ApplyBatch runs ns, in order, as one singlewriter batch transaction,
// bypassing the shard queues, so tests can put chosen requests in the same
// batch. ns must be valid (CreateTransfer validates before queueing) and l
// must be in singlewriter mode. ctx's idempotency key is recorded for each.
func ApplyBatch(ctx context.Context, l *Ledger, ns []NewTransfer) []BatchResult {
	merchant, key := idempotencyKeyFrom(ctx)
	batch := make([]*swRequest, len(ns))
	for i, n := range ns {
		batch[i] = &swRequest{ctx: ctx, n: n, merchant: merchant, key: key, reply: make(chan swResult, 1)}
	}
	res := l.sw.apply(ctx, batch)
	out := make([]BatchResult, len(res))
	for i, r := range res {
		out[i] = BatchResult{Transfer: r.t, Created: r.created, Err: r.err}
	}
	return out
}

// WriterStats returns how many batches the single writer committed and how
// many transfers they created.
func WriterStats(l *Ledger) (batches, applied int64) {
	return l.sw.batches.Load(), l.sw.applied.Load()
}

// ShardOf returns the shard of account id.
func ShardOf(l *Ledger, id uuid.UUID) int { return l.sw.shardOf(id) }
