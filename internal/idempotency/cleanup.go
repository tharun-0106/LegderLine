package idempotency

import (
	"context"
	"errors"
	"log/slog"
	"time"
)

// Retention is how long a key is kept (DESIGN §8 step 6). After that a
// request with the same key runs as new.
const Retention = 7 * 24 * time.Hour

// Keys created before $1 whose lease, if any, has expired by $2. SKIP
// LOCKED leaves rows that a Begin is working on for the next run.
const sqlDeleteExpired = `
DELETE FROM idempotency_keys
WHERE (merchant_id, key) IN (
    SELECT merchant_id, key FROM idempotency_keys
    WHERE created_at < $1 AND (locked_until IS NULL OR locked_until <= $2)
    ORDER BY created_at
    LIMIT $3
    FOR UPDATE SKIP LOCKED)`

// DeleteExpired deletes up to limit keys older than Retention and returns
// how many it deleted. A key whose lease is still held is kept.
func (s *Store) DeleteExpired(ctx context.Context, limit int) (int, error) {
	if limit < 1 {
		return 0, errors.New("idempotency: limit must be positive")
	}
	now := s.clock.Now()
	tag, err := s.pool.Exec(ctx, sqlDeleteExpired, now.Add(-Retention), now, limit)
	if err != nil {
		return 0, internal(err, "delete expired keys")
	}
	return int(tag.RowsAffected()), nil
}

// Cleaner periodically deletes keys older than Retention. Time comes from
// the Store's clock.
type Cleaner struct {
	s        *Store
	interval time.Duration
	batch    int
	log      *slog.Logger
}

// NewCleaner returns a Cleaner that, every interval, deletes expired keys
// in batches of up to batch until none are left.
func NewCleaner(s *Store, interval time.Duration, batch int, log *slog.Logger) (*Cleaner, error) {
	if interval <= 0 {
		return nil, errors.New("idempotency cleaner: interval must be positive")
	}
	if batch < 1 {
		return nil, errors.New("idempotency cleaner: batch must be positive")
	}
	return &Cleaner{s: s, interval: interval, batch: batch, log: log}, nil
}

// Run cleans on every tick until ctx is cancelled. It does not clean at
// start-up. A failed run is logged and retried on the next tick.
func (c *Cleaner) Run(ctx context.Context) {
	t := c.s.clock.NewTicker(c.interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C():
			c.clean(ctx)
		}
	}
}

func (c *Cleaner) clean(ctx context.Context) {
	total := 0
	for ctx.Err() == nil {
		n, err := c.s.DeleteExpired(ctx, c.batch)
		total += n
		if err != nil {
			if ctx.Err() == nil {
				c.log.ErrorContext(ctx, "idempotency cleanup failed", "error", err)
			}
			break
		}
		if n < c.batch {
			break
		}
	}
	if total > 0 {
		c.log.InfoContext(ctx, "deleted expired idempotency keys", "count", total)
	}
}
