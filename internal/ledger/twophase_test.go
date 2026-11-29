package ledger_test

import (
	"context"
	"errors"
	"math/rand/v2"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/require"

	"github.com/tharun-0106/LegderLine/internal/ledger"
)

func TestCreatePendingReserves(t *testing.T) {
	t.Parallel()
	l, pool := newLedger(t)
	ctx := context.Background()
	w, dst := funded(t, l, 1000), wallet(t, l)

	n := pending(w, dst, 300, 60)
	tr := mustTransfer(t, l, n)
	timeout, expires := int32(60), epoch.Add(60*time.Second)
	require.Equal(t, ledger.Transfer{
		ID: n.ID, DebitAccount: w.ID, CreditAccount: dst.ID, Amount: 300, Currency: "INR",
		Status: ledger.StatusPending, TimeoutSeconds: &timeout, ExpiresAt: &expires, CreatedAt: epoch,
	}, tr)
	require.True(t, tr.TwoPhase())

	gotW := account(t, l, w.ID)
	require.Equal(t, int64(300), gotW.DebitsPending)
	require.Equal(t, int64(0), gotW.DebitsPosted)
	require.Equal(t, ledger.Balances{Posted: 1000, Pending: -300, Available: 700}, gotW.Balances())
	gotDst := account(t, l, dst.ID)
	require.Equal(t, int64(300), gotDst.CreditsPending)
	require.Equal(t, ledger.Balances{Posted: 0, Pending: 300, Available: 0}, gotDst.Balances(),
		"incoming pending funds are not available")

	require.Equal(t, []string{"D pending_debit:300", "C pending_credit:300"}, entriesOf(t, pool, tr))
	require.Equal(t, []string{"->pending:300"}, transitionsOf(t, pool, tr.ID))

	// The reservation counts against available, for pending and posted
	// transfers alike.
	_, _, err := l.CreateTransfer(ctx, pending(w, dst, 701, 60))
	requireCode(t, err, ledger.CodeInsufficientFunds)
	_, _, err = l.CreateTransfer(ctx, transfer(w, dst, 701))
	requireCode(t, err, ledger.CodeInsufficientFunds)
	mustTransfer(t, l, pending(w, dst, 700, 60))
	require.Equal(t, int64(0), available(t, l, w.ID))
	requireInvariants(t, pool)
}

func TestPendingIdempotentID(t *testing.T) {
	t.Parallel()
	l, pool := newLedger(t)
	ctx := context.Background()
	w, dst := funded(t, l, 1000), wallet(t, l)

	n := pending(w, dst, 200, 60)
	first := mustTransfer(t, l, n)
	again, created, err := l.CreateTransfer(ctx, n)
	require.NoError(t, err)
	require.False(t, created)
	require.Equal(t, first, again)

	tests := []struct {
		name   string
		change func(*ledger.NewTransfer)
		want   string
	}{
		{"timeout", func(x *ledger.NewTransfer) { x.TimeoutSeconds = 61 }, "different timeout_seconds"},
		{"single-phase", func(x *ledger.NewTransfer) { x.Pending, x.TimeoutSeconds = false, 0 }, "different pending, timeout_seconds"},
	}
	for _, tc := range tests {
		m := n
		tc.change(&m)
		_, _, err := l.CreateTransfer(ctx, m)
		requireCode(t, err, ledger.CodeExistsWithDifferentFields)
		require.ErrorContains(t, err, tc.want, tc.name)
	}

	// A single-phase ID re-sent as pending conflicts too.
	single := transfer(w, dst, 10)
	mustTransfer(t, l, single)
	asPending := single
	asPending.Pending, asPending.TimeoutSeconds = true, 60
	_, _, err = l.CreateTransfer(ctx, asPending)
	requireCode(t, err, ledger.CodeExistsWithDifferentFields)

	// After a post, a replay of the create returns the transfer as it is now.
	_, err = l.PostPending(ctx, n.ID, 150)
	require.NoError(t, err)
	replay, created, err := l.CreateTransfer(ctx, n)
	require.NoError(t, err)
	require.False(t, created)
	require.Equal(t, ledger.StatusPosted, replay.Status)
	require.Equal(t, int64(150), replay.PostedAmount)
	require.Equal(t, int64(1000-150-10), available(t, l, w.ID), "replays must not move money twice")
	requireInvariants(t, pool)
}

func TestPostPendingFull(t *testing.T) {
	t.Parallel()
	l, pool := newLedger(t)
	ctx := context.Background()
	w, dst := funded(t, l, 1000), wallet(t, l)
	tr := mustTransfer(t, l, pending(w, dst, 500, 60))

	got, err := l.PostPending(ctx, tr.ID, 0)
	require.NoError(t, err)
	require.Equal(t, ledger.StatusPosted, got.Status)
	require.Equal(t, int64(500), got.PostedAmount)

	gotW, gotDst := account(t, l, w.ID), account(t, l, dst.ID)
	require.Equal(t, ledger.Balances{Posted: 500, Available: 500}, gotW.Balances())
	require.Equal(t, ledger.Balances{Posted: 500, Available: 500}, gotDst.Balances())
	require.Equal(t, int64(0), gotW.DebitsPending)
	require.Equal(t, int64(0), gotDst.CreditsPending)
	require.Equal(t, []string{
		"D pending_debit:500", "C pending_credit:500",
		"D release_debit:500", "C release_credit:500",
		"D post_debit:500", "C post_credit:500",
	}, entriesOf(t, pool, tr))
	require.Equal(t, []string{"->pending:500", "pending->posted:500"}, transitionsOf(t, pool, tr.ID))
	requireInvariants(t, pool)
}

// TestPostPendingPartial posts 600 of a 1,000 reservation: the remaining
// 400 goes back to the payer, and both pending counters return to zero.
func TestPostPendingPartial(t *testing.T) {
	t.Parallel()
	l, pool := newLedger(t)
	ctx := context.Background()
	w, dst := funded(t, l, 1000), wallet(t, l)
	tr := mustTransfer(t, l, pending(w, dst, 1000, 60))
	require.Equal(t, int64(0), available(t, l, w.ID))

	got, err := l.PostPending(ctx, tr.ID, 600)
	require.NoError(t, err)
	require.Equal(t, ledger.StatusPosted, got.Status)
	require.Equal(t, int64(1000), got.Amount, "amount stays the reserved amount")
	require.Equal(t, int64(600), got.PostedAmount)

	gotW, gotDst := account(t, l, w.ID), account(t, l, dst.ID)
	require.Equal(t, int64(0), gotW.DebitsPending)
	require.Equal(t, int64(600), gotW.DebitsPosted)
	require.Equal(t, int64(1000), gotW.CreditsPosted)
	require.Equal(t, int64(0), gotW.CreditsPending)
	require.Equal(t, ledger.Balances{Posted: 400, Pending: 0, Available: 400}, gotW.Balances())
	require.Equal(t, int64(0), gotDst.CreditsPending)
	require.Equal(t, int64(600), gotDst.CreditsPosted)
	require.Equal(t, int64(0), gotDst.DebitsPosted+gotDst.DebitsPending)
	require.Equal(t, ledger.Balances{Posted: 600, Pending: 0, Available: 600}, gotDst.Balances())

	require.Equal(t, []string{
		"D pending_debit:1000", "C pending_credit:1000",
		"D release_debit:1000", "C release_credit:1000",
		"D post_debit:600", "C post_credit:600",
	}, entriesOf(t, pool, tr))
	require.Equal(t, []string{"->pending:1000", "pending->posted:600"}, transitionsOf(t, pool, tr.ID))
	requireInvariants(t, pool)
}

func TestVoidPending(t *testing.T) {
	t.Parallel()
	l, pool := newLedger(t)
	ctx := context.Background()
	w, dst := funded(t, l, 1000), wallet(t, l)
	tr := mustTransfer(t, l, pending(w, dst, 400, 60))

	got, err := l.VoidPending(ctx, tr.ID)
	require.NoError(t, err)
	require.Equal(t, ledger.StatusVoided, got.Status)
	require.Equal(t, int64(0), got.PostedAmount)

	require.Equal(t, ledger.Balances{Posted: 1000, Available: 1000}, account(t, l, w.ID).Balances())
	require.Equal(t, ledger.Balances{}, account(t, l, dst.ID).Balances())
	require.Equal(t, []string{
		"D pending_debit:400", "C pending_credit:400",
		"D release_debit:400", "C release_credit:400",
	}, entriesOf(t, pool, tr))
	require.Equal(t, []string{"->pending:400", "pending->voided:400"}, transitionsOf(t, pool, tr.ID))
	requireInvariants(t, pool)
}

func TestExpirePending(t *testing.T) {
	t.Parallel()
	l, pool, clk := newLedgerAt(t, epoch)
	ctx := context.Background()
	w, dst := funded(t, l, 1000), wallet(t, l)
	tr := mustTransfer(t, l, pending(w, dst, 250, 30))

	clk.Advance(30*time.Second - time.Nanosecond)
	_, err := l.ExpireForTest(ctx, tr.ID)
	requireCode(t, err, ledger.CodeInvalidTransition)
	require.ErrorContains(t, err, "not due until")

	clk.Advance(time.Nanosecond) // exactly expires_at
	got, err := l.ExpireForTest(ctx, tr.ID)
	require.NoError(t, err)
	require.Equal(t, ledger.StatusExpired, got.Status)
	require.Equal(t, int64(1000), available(t, l, w.ID))
	require.Equal(t, []string{"->pending:250", "pending->expired:250"}, transitionsOf(t, pool, tr.ID))
	requireInvariants(t, pool)
}

func TestTransitionErrors(t *testing.T) {
	t.Parallel()
	l, pool, clk := newLedgerAt(t, epoch)
	ctx := context.Background()
	w, dst := funded(t, l, 10_000), wallet(t, l)

	single := mustTransfer(t, l, transfer(w, dst, 10))
	posted := mustTransfer(t, l, pending(w, dst, 10, 60))
	_, err := l.PostPending(ctx, posted.ID, 0)
	require.NoError(t, err)
	voided := mustTransfer(t, l, pending(w, dst, 10, 60))
	_, err = l.VoidPending(ctx, voided.ID)
	require.NoError(t, err)
	expired := mustTransfer(t, l, pending(w, dst, 10, 1))
	late := mustTransfer(t, l, pending(w, dst, 10, 5))
	open := mustTransfer(t, l, pending(w, dst, 100, 3600))
	clk.Advance(5 * time.Second) // expired and late are due; open is not
	_, err = l.ExpireForTest(ctx, expired.ID)
	require.NoError(t, err)

	type op struct {
		name string
		run  func(uuid.UUID) error
	}
	post := op{"post", func(id uuid.UUID) error { _, err := l.PostPending(ctx, id, 0); return err }}
	void := op{"void", func(id uuid.UUID) error { _, err := l.VoidPending(ctx, id); return err }}
	exp := op{"expire", func(id uuid.UUID) error { _, err := l.ExpireForTest(ctx, id); return err }}

	tests := []struct {
		name string
		id   uuid.UUID
		ops  []op
		code ledger.Code
		msg  string
	}{
		{"single-phase", single.ID, []op{post, void, exp}, ledger.CodeInvalidTransition, "is posted"},
		{"posted", posted.ID, []op{post, void, exp}, ledger.CodeInvalidTransition, "is posted"},
		{"voided", voided.ID, []op{post, void, exp}, ledger.CodeInvalidTransition, "is voided"},
		{"expired", expired.ID, []op{post, void, exp}, ledger.CodeInvalidTransition, "is expired"},
		{"deadline passed", late.ID, []op{post, void}, ledger.CodeInvalidTransition, "expired at"},
		{"not due", open.ID, []op{exp}, ledger.CodeInvalidTransition, "not due until"},
		{"unknown", uuid.New(), []op{post, void, exp}, ledger.CodeNotFound, "not found"},
	}
	for _, tc := range tests {
		for _, o := range tc.ops {
			err := o.run(tc.id)
			requireCode(t, err, tc.code)
			require.ErrorContains(t, err, tc.msg, "%s %s", o.name, tc.name)
			require.Equal(t, ledger.OutcomeDefinite, tc.code.Outcome())
		}
	}

	for _, amount := range []int64{-1, 101} {
		_, err := l.PostPending(ctx, open.ID, amount)
		requireCode(t, err, ledger.CodeValidationFailed)
	}
	// Nothing above changed the open or late transfers.
	require.Equal(t, ledger.StatusPending, statusOf(t, pool, open.ID))
	require.Equal(t, ledger.StatusPending, statusOf(t, pool, late.ID))
	got, err := l.PostPending(ctx, open.ID, 100)
	require.NoError(t, err)
	require.Equal(t, int64(100), got.PostedAmount)
	requireInvariants(t, pool)
}

// TestRaceTwoPhaseTransitions races post, void and the sweeper's expiry on
// the same pending transfer while the clock crosses the deadline at a random
// moment (0–6 ms of real time after the start). Exactly one actor wins; every other gets invalid_transition.
//
// The sweeper tries once at the start and, if it did not win, once more
// after the clock has moved, as its next tick would; otherwise a post and
// void that both arrive after the deadline would leave no winner.
func TestRaceTwoPhaseTransitions(t *testing.T) {
	t.Parallel()
	l, pool, clk := newLedgerAt(t, epoch)
	ctx := context.Background()
	const iterations, reserve, timeout = 50, 100, 10
	w, dst := funded(t, l, iterations*reserve), wallet(t, l)

	seed := uint64(time.Now().UnixNano())
	t.Logf("seed %d", seed)
	rng := rand.New(rand.NewPCG(seed, seed))
	wins := map[ledger.Status]int{}

	for i := range iterations {
		tr := mustTransfer(t, l, pending(w, dst, reserve, timeout))
		postAmount := rng.Int64N(reserve + 1) // 0 = full
		yields := [3]int{rng.IntN(4), rng.IntN(4), rng.IntN(4)}
		// Post and void read the clock only after a few database round
		// trips, so the deadline must cross on that time scale for every
		// actor to get a chance to win.
		advanceDelay := time.Duration(rng.IntN(6000)) * time.Microsecond

		type result struct {
			actor ledger.Status
			t     ledger.Transfer
			err   error
		}
		results := make(chan result, 3)
		advanced := make(chan struct{})
		start := make(chan struct{})
		var wg sync.WaitGroup
		yield := func(n int) {
			for range n {
				runtime.Gosched()
			}
		}
		wg.Go(func() {
			<-start
			yield(yields[0])
			got, err := l.PostPending(ctx, tr.ID, postAmount)
			results <- result{ledger.StatusPosted, got, err}
		})
		wg.Go(func() {
			<-start
			yield(yields[1])
			got, err := l.VoidPending(ctx, tr.ID)
			results <- result{ledger.StatusVoided, got, err}
		})
		wg.Go(func() {
			<-start
			yield(yields[2])
			got, err := l.ExpireForTest(ctx, tr.ID)
			if err != nil {
				<-advanced
				got, err = l.ExpireForTest(ctx, tr.ID)
			}
			results <- result{ledger.StatusExpired, got, err}
		})
		wg.Go(func() {
			<-start
			time.Sleep(advanceDelay)
			clk.Advance(timeout * time.Second) // lands exactly on expires_at
			close(advanced)
		})
		close(start)
		wg.Wait()
		close(results)

		var winner *result
		for r := range results {
			if r.err == nil {
				require.Nil(t, winner, "iteration %d: %s won as well", i, r.actor)
				winner = &r
				continue
			}
			requireCode(t, r.err, ledger.CodeInvalidTransition)
		}
		require.NotNil(t, winner, "iteration %d: no actor won", i)
		require.Equal(t, winner.actor, winner.t.Status)
		require.Equal(t, winner.actor, statusOf(t, pool, tr.ID))
		require.Len(t, transitionsOf(t, pool, tr.ID), 2, "iteration %d", i)
		if winner.actor == ledger.StatusPosted {
			want := postAmount
			if want == 0 {
				want = reserve
			}
			require.Equal(t, want, winner.t.PostedAmount)
		}
		wins[winner.actor]++
	}
	t.Logf("winners over %d iterations: %v", iterations, wins)
	require.Equal(t, int64(0), account(t, l, w.ID).DebitsPending)
	require.Equal(t, int64(0), account(t, l, dst.ID).CreditsPending)
	requireInvariants(t, pool)
}

// TestRaceConcurrentPostsAndVoids sends many posts and voids at once for
// one pending transfer: exactly one succeeds and the reservation moves once.
func TestRaceConcurrentPostsAndVoids(t *testing.T) {
	t.Parallel()
	l, pool := newLedger(t)
	ctx := context.Background()
	w, dst := funded(t, l, 1000), wallet(t, l)
	tr := mustTransfer(t, l, pending(w, dst, 1000, 60))

	const workers = 20
	errs := make(chan error, workers)
	won := make(chan ledger.Transfer, workers)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := range workers {
		wg.Go(func() {
			<-start
			var got ledger.Transfer
			var err error
			if i%2 == 0 {
				got, err = l.PostPending(ctx, tr.ID, int64(100+i))
			} else {
				got, err = l.VoidPending(ctx, tr.ID)
			}
			if err != nil {
				errs <- err
				return
			}
			won <- got
		})
	}
	close(start)
	wg.Wait()
	close(errs)
	close(won)
	require.Len(t, won, 1)
	for err := range errs {
		requireCode(t, err, ledger.CodeInvalidTransition)
	}
	winner := <-won
	gotW := account(t, l, w.ID)
	require.Equal(t, int64(0), gotW.DebitsPending)
	require.Equal(t, winner.PostedAmount, gotW.DebitsPosted)
	require.Equal(t, 1000-winner.PostedAmount, available(t, l, w.ID))
	require.Len(t, transitionsOf(t, pool, tr.ID), 2)
	requireInvariants(t, pool)
}

// TestTransfersGuard checks the trigger that backs I6 at the database level:
// only status may change, only from pending to a final state, and rows are
// never deleted. Each statement runs in a rolled-back transaction.
func TestTransfersGuard(t *testing.T) {
	t.Parallel()
	l, pool := newLedger(t)
	ctx := context.Background()
	w, dst := funded(t, l, 1000), wallet(t, l)
	single := mustTransfer(t, l, transfer(w, dst, 10))
	open := mustTransfer(t, l, pending(w, dst, 10, 60))

	tests := []struct {
		name    string
		stmt    string
		id      uuid.UUID
		wantErr string // "" = allowed
	}{
		{"posted to voided", `UPDATE transfers SET status = 'voided' WHERE id = $1`, single.ID, "invalid transition posted -> voided"},
		{"pending to pending", `UPDATE transfers SET status = 'pending' WHERE id = $1`, open.ID, "invalid transition pending -> pending"},
		{"amount", `UPDATE transfers SET amount = amount + 1 WHERE id = $1`, open.ID, "invalid transition pending -> pending"},
		{"amount with status", `UPDATE transfers SET status = 'posted', amount = 1 WHERE id = $1`, open.ID, "only status may change"},
		{"deadline with status", `UPDATE transfers SET status = 'voided', expires_at = expires_at + interval '1 day' WHERE id = $1`, open.ID, "only status may change"},
		{"delete", `DELETE FROM transfers WHERE id = $1`, single.ID, "DELETE is not allowed"},
		{"pending to posted", `UPDATE transfers SET status = 'posted' WHERE id = $1`, open.ID, ""},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			tx, err := pool.Begin(ctx)
			require.NoError(t, err)
			defer func() { _ = tx.Rollback(ctx) }()
			_, err = tx.Exec(ctx, tc.stmt, tc.id)
			if tc.wantErr == "" {
				require.NoError(t, err)
				return
			}
			var pgErr *pgconn.PgError
			require.True(t, errors.As(err, &pgErr), "expected the trigger to reject %q, got %v", tc.stmt, err)
			require.Equal(t, "42501", pgErr.Code)
			require.Contains(t, pgErr.Message, tc.wantErr)
		})
	}
	require.Equal(t, ledger.StatusPending, statusOf(t, pool, open.ID))
	requireInvariants(t, pool)
}
