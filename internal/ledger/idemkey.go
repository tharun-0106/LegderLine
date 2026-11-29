package ledger

import "context"

type idemKeyCtx struct{}

type idemKey struct{ merchantID, key string }

// WithIdempotencyKey returns a copy of ctx carrying the idempotency key of
// the request being served. Every transition the ledger writes under that
// ctx records the key, which is how invariant I4 links a key to the
// transfers it touched. The idempotency middleware sets it.
func WithIdempotencyKey(ctx context.Context, merchantID, key string) context.Context {
	return context.WithValue(ctx, idemKeyCtx{}, idemKey{merchantID: merchantID, key: key})
}

// idempotencyKeyFrom returns the key set by WithIdempotencyKey as nullable
// column values, both nil when there is none (e.g. the expiry sweeper).
func idempotencyKeyFrom(ctx context.Context) (merchantID, key *string) {
	k, ok := ctx.Value(idemKeyCtx{}).(idemKey)
	if !ok {
		return nil, nil
	}
	return &k.merchantID, &k.key
}
