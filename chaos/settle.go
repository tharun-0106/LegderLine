package chaos

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/tharun-0106/LegderLine/internal/idempotency"
	"github.com/tharun-0106/LegderLine/internal/invariants"
	"github.com/tharun-0106/LegderLine/internal/ledger"
)

const (
	// settleRound is the real time between checks while settling.
	settleRound = 100 * time.Millisecond
	// quiesceAfter is how long, in real time, faults keep firing once the
	// workload stopped.
	quiesceAfter = time.Second
)

// settle lets the running workers finish what the workload left, in
// three phases, each by a deadline: every payment final (recovery and
// webhooks; leases are expired by moving the clock), every due pending
// transfer expired (the sweeper; the clock jumps past every deadline), and
// every event published and applied (the relay and the consumer). Faults
// stop after quiesceAfter, so this checks that the system converges from
// the state they left. A phase that misses its deadline is not an error
// here: check reports what is left as violations (DESIGN I5's and I7's
// caller-side checks, and sweeper liveness).
func (e *env) settle(ctx context.Context) error {
	start := time.Now()
	deadline := start.Add(e.cfg.SettleTimeout)
	wait := func(phase string, advance time.Duration, done func() (bool, error)) error {
		for {
			if time.Since(start) > quiesceAfter {
				e.inj.quiesce()
			}
			ok, err := done()
			if err != nil || ok {
				return err
			}
			if time.Now().After(deadline) {
				return fmt.Errorf("%s: %w", phase, errSettle)
			}
			if advance > 0 {
				e.clock.Advance(advance)
			}
			sleep(ctx, settleRound)
			if ctx.Err() != nil {
				return ctx.Err()
			}
		}
	}

	// 1. Payments: crashed requests' leases run out, then recovery or a
	// webhook settles each.
	err := wait("payments", idempotency.LeaseDuration, func() (bool, error) {
		n, err := e.count(ctx, `SELECT count(*) FROM payments WHERE status = 'pending'`)
		return n == 0, err
	})
	if err != nil && !errors.Is(err, errSettle) {
		return err
	}

	// 2. Holds: jump past every pending transfer's deadline; the sweeper
	// must expire them all.
	var latest *time.Time
	if err := e.pool.QueryRow(ctx, `SELECT max(expires_at) FROM transfers WHERE status = 'pending'`).Scan(&latest); err != nil {
		return fmt.Errorf("chaos: latest deadline: %w", err)
	}
	if latest != nil && latest.After(e.clock.Now()) {
		e.clock.Set(latest.Add(time.Second))
	}
	err2 := wait("transfers", 0, func() (bool, error) {
		n, err := e.count(ctx, `SELECT count(*) FROM transfers WHERE status = 'pending' AND expires_at <= $1`, e.clock.Now())
		return n == 0, err
	})
	if err2 != nil && !errors.Is(err2, errSettle) {
		return err2
	}

	// 3. Events: crashed relays' claims run out; everything is published
	// and applied once.
	err3 := wait("events", claimTimeout, func() (bool, error) {
		n, err := e.count(ctx, `
			SELECT (SELECT count(*) FROM outbox WHERE published_at IS NULL)
			     + abs((SELECT count(*) FROM outbox)
			         - (SELECT count(*) FROM consumer_dedup WHERE consumer = 'notifications'))`)
		return n == 0, err
	})
	if err3 != nil && !errors.Is(err3, errSettle) {
		return err3
	}
	return nil
}

// leftovers lists what the settle phase should have resolved and did not.
func (e *env) leftovers(ctx context.Context) ([]string, error) {
	var out []string
	add := func(rows []string, err error) error {
		out = append(out, rows...)
		return err
	}
	if err := add(e.list(ctx, `
		SELECT 'I5 (caller): payment ' || id || ' still pending after recovery'
		FROM payments WHERE status = 'pending' ORDER BY id LIMIT 20`)); err != nil {
		return nil, err
	}
	if err := add(e.list(ctx, `
		SELECT 'sweeper: transfer ' || id || ' still pending ' || ($1::timestamptz - expires_at) || ' after its deadline'
		FROM transfers WHERE status = 'pending' AND expires_at <= $1 ORDER BY id LIMIT 20`, e.clock.Now())); err != nil {
		return nil, err
	}
	if err := add(e.list(ctx, `
		SELECT 'I7 (caller): event ' || id || ' (' || type || ') never published'
		FROM outbox WHERE published_at IS NULL ORDER BY id LIMIT 20`)); err != nil {
		return nil, err
	}
	if err := add(e.list(ctx, `
		SELECT 'I7 (caller): event ' || o.id || ' (' || o.type || ') published but never applied by notifications'
		FROM outbox o
		WHERE o.published_at IS NOT NULL
		  AND NOT EXISTS (SELECT 1 FROM consumer_dedup d WHERE d.consumer = 'notifications' AND d.event_id = o.id)
		ORDER BY o.id LIMIT 20`)); err != nil {
		return nil, err
	}
	return out, nil
}

// check runs every invariant (I1–I8, and I8 once more in Go) on the
// seed's database, I5 against the mock PSP's charge log, plus the
// leftovers.
func (e *env) check(ctx context.Context) ([]string, error) {
	out, err := e.leftovers(ctx)
	if err != nil {
		return nil, err
	}
	err = invariants.Check(ctx, e.pool, invariants.WithPSPCharges(e.psp.Charges()))
	var vs invariants.Violations
	switch {
	case errors.As(err, &vs):
		for _, v := range vs {
			out = append(out, v.Invariant+": "+v.Detail)
		}
	case err != nil:
		return nil, err
	}
	// I8 again, with the Go implementation behind `ledgerctl verify`
	// (Check's I8 is SQL), so the two encodings of the hash chain check
	// each other on every seed.
	r, err := ledger.VerifyDB(ctx, e.pool)
	if err != nil {
		return nil, err
	}
	for _, p := range r.Problems {
		out = append(out, "I8 (verify): "+p.String())
	}
	return out, nil
}

func (e *env) count(ctx context.Context, sql string, args ...any) (int64, error) {
	var n int64
	if err := e.pool.QueryRow(ctx, sql, args...).Scan(&n); err != nil {
		return 0, fmt.Errorf("chaos: count: %w", err)
	}
	return n, nil
}

func (e *env) list(ctx context.Context, sql string, args ...any) ([]string, error) {
	rows, err := e.pool.Query(ctx, sql, args...)
	if err != nil {
		return nil, fmt.Errorf("chaos: query: %w", err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var s string
		if err := rows.Scan(&s); err != nil {
			return nil, fmt.Errorf("chaos: scan: %w", err)
		}
		out = append(out, s)
	}
	return out, rows.Err()
}
