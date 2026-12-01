package chaos_test

import (
	"context"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/tharun-0106/LegderLine/chaos"
	"github.com/tharun-0106/LegderLine/internal/clock"
	"github.com/tharun-0106/LegderLine/internal/ledger"
	"github.com/tharun-0106/LegderLine/internal/testdb"
)

// tamperSegment is small enough that the test journal has several sealed
// segments and an unsealed tail.
const tamperSegment = 16

// journalDB returns a fresh database whose journal holds single-phase,
// posted, partially posted and voided transfers (110 entries), with full
// segments sealed.
func journalDB(t *testing.T) *pgxpool.Pool {
	t.Helper()
	ctx := context.Background()
	pool := testdb.Fresh(t)
	l := testdb.Ledger(t, pool, clock.NewFake(time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)), slog.New(slog.DiscardHandler))
	src, err := l.CreateAccount(ctx, ledger.NewAccount{Currency: "INR", NormalBalance: ledger.NormalCredit, AllowNegative: true})
	require.NoError(t, err)
	dst, err := l.CreateAccount(ctx, ledger.NewAccount{Currency: "INR", NormalBalance: ledger.NormalCredit})
	require.NoError(t, err)
	for i := range 30 {
		_, _, err := l.CreateTransfer(ctx, ledger.NewTransfer{ID: uuid.New(), DebitAccount: src.ID, CreditAccount: dst.ID,
			Amount: int64(100 + i), Currency: "INR"})
		require.NoError(t, err)
	}
	for i := range 10 {
		tr, _, err := l.CreateTransfer(ctx, ledger.NewTransfer{ID: uuid.New(), DebitAccount: dst.ID, CreditAccount: src.ID,
			Amount: 50, Currency: "INR", Pending: true, TimeoutSeconds: 600})
		require.NoError(t, err)
		switch {
		case i < 3:
			_, err = l.PostPending(ctx, tr.ID, 0)
		case i < 5:
			_, err = l.PostPending(ctx, tr.ID, 20)
		default:
			_, err = l.VoidPending(ctx, tr.ID)
		}
		require.NoError(t, err)
	}
	sealed, err := l.SealAvailable(ctx, tamperSegment)
	require.NoError(t, err)
	require.Equal(t, 110/tamperSegment, sealed)
	return pool
}

// TestTamperDetected applies every tamper kind, at entries chosen by
// several seeds, and requires both verifiers to catch it: ledger.Verify at
// the expected first broken seq, and invariant I8. Each case runs on its
// own database (tampering is permanent) and ends with invariants.Check
// inside DetectTamper, which must report the tamper.
func TestTamperDetected(t *testing.T) {
	t.Parallel()
	clean := journalDB(t)
	d, err := chaos.DetectTamper(context.Background(), clean)
	require.NoError(t, err)
	require.True(t, d.Verify.OK(), "clean journal: %v", d.Verify.Problems)
	require.Empty(t, d.I8, "clean journal")
	require.Empty(t, d.SQL, "clean journal")
	require.EqualValues(t, 110, d.Verify.Entries)
	require.EqualValues(t, 110/tamperSegment, d.Verify.Segments)

	// Every case damages its own copy of the clean journal.
	for _, kind := range chaos.TamperKinds {
		for seed := range uint64(3) {
			t.Run(fmt.Sprintf("%s/seed-%d", kind, seed), func(t *testing.T) {
				ctx := context.Background()
				pool := testdb.FreshFrom(t, clean)
				tc, err := chaos.ApplyTamper(ctx, pool, kind, rand.New(rand.NewPCG(seed, 1)))
				require.NoError(t, err)
				d, err := chaos.DetectTamper(ctx, pool)
				require.NoError(t, err)
				require.Empty(t, d.Problems(tc))
				t.Logf("%s → verify: %v; I8: %v", tc, d.Verify.Problems, d.I8)
			})
		}
	}
}
