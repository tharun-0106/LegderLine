package ledger

import (
	"context"

	"github.com/google/uuid"
)

// ExpireForTest runs the sweeper's expiry transition on one transfer, so
// tests can race it against post and void without a global scan.
func (l *Ledger) ExpireForTest(ctx context.Context, id uuid.UUID) (Transfer, error) {
	return l.expire(ctx, id)
}
