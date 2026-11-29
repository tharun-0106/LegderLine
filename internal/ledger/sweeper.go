package ledger

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// Due pending transfers, oldest deadline first. No locks: each one is
// expired in its own transaction by the conditional update, which is what
// decides races with post and void.
const sqlSelectDue = `
SELECT id FROM transfers
WHERE status = 'pending' AND expires_at <= $1
ORDER BY expires_at, id
LIMIT $2`

// ExpireDue expires up to limit pending transfers whose deadline is at or
// before the clock's current time, and returns how many it expired.
// Transfers that a concurrent post or void wins are skipped.
func (l *Ledger) ExpireDue(ctx context.Context, limit int) (int, error) {
	expired, _, err := l.expireDue(ctx, limit)
	return expired, err
}

// expireDue is ExpireDue that also reports how many due transfers it
// selected, so a caller can tell whether more may remain.
func (l *Ledger) expireDue(ctx context.Context, limit int) (expired, selected int, err error) {
	if limit < 1 {
		return 0, 0, errValidation("limit must be positive")
	}
	rows, err := l.pool.Query(ctx, sqlSelectDue, l.clock.Now(), limit)
	if err != nil {
		return 0, 0, errInternal(err, "select due transfers")
	}
	ids, err := pgx.CollectRows(rows, pgx.RowTo[uuid.UUID])
	if err != nil {
		return 0, 0, errInternal(err, "select due transfers")
	}
	for _, id := range ids {
		_, err := l.expire(ctx, id)
		switch CodeOf(err) {
		case "":
			expired++
		case CodeInvalidTransition:
			// Posted or voided first: that actor won.
			l.log.DebugContext(ctx, "expiry lost race", "transfer_id", id, "error", err)
		default:
			return expired, len(ids), err
		}
	}
	return expired, len(ids), nil
}

// Sweeper periodically expires due pending transfers (DESIGN §4, "pending
// never captured"). Time comes from the Ledger's clock.
type Sweeper struct {
	l        *Ledger
	interval time.Duration
	batch    int
	log      *slog.Logger
}

// NewSweeper returns a Sweeper that, every interval, expires due transfers
// in batches of up to batch until none are left.
func NewSweeper(l *Ledger, interval time.Duration, batch int, log *slog.Logger) (*Sweeper, error) {
	if interval <= 0 {
		return nil, errors.New("sweeper: interval must be positive")
	}
	if batch < 1 {
		return nil, errors.New("sweeper: batch must be positive")
	}
	return &Sweeper{l: l, interval: interval, batch: batch, log: log}, nil
}

// Run sweeps on every tick until ctx is cancelled. It does not sweep at
// start-up. A failed sweep is logged and retried on the next tick.
func (s *Sweeper) Run(ctx context.Context) {
	t := s.l.clock.NewTicker(s.interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C():
			s.sweep(ctx)
		}
	}
}

func (s *Sweeper) sweep(ctx context.Context) {
	for ctx.Err() == nil {
		expired, selected, err := s.l.expireDue(ctx, s.batch)
		if expired > 0 {
			s.log.InfoContext(ctx, "expired pending transfers", "count", expired)
		}
		if err != nil {
			if ctx.Err() == nil {
				s.log.ErrorContext(ctx, "sweep failed", "error", err)
			}
			return
		}
		if selected < s.batch {
			return
		}
	}
}
