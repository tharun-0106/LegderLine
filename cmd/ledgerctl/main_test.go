package main

import (
	"bytes"
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/tharun-0106/LegderLine/internal/clock"
	"github.com/tharun-0106/LegderLine/internal/invariants"
	"github.com/tharun-0106/LegderLine/internal/ledger"
	"github.com/tharun-0106/LegderLine/internal/testdb"
)

func runCtl(args []string, env map[string]string) (code int, stdout, stderr string) {
	var out, errOut bytes.Buffer
	code = run(context.Background(), args, func(k string) string { return env[k] }, &out, &errOut)
	return code, out.String(), errOut.String()
}

func TestUsage(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		args []string
		env  map[string]string
		code int
		in   string
	}{
		{"no command", nil, nil, exitError, "usage: ledgerctl verify"},
		{"unknown command", []string{"seal"}, nil, exitError, `unknown command "seal"`},
		{"no database", []string{"verify"}, nil, exitError, "no database"},
		{"bad flag", []string{"verify", "-x"}, nil, exitError, "flag provided but not defined"},
		{"extra args", []string{"verify", "now"}, map[string]string{"DATABASE_URL": "postgres://x"}, exitError, "unexpected arguments"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			code, _, stderr := runCtl(tc.args, tc.env)
			require.Equal(t, tc.code, code)
			require.Contains(t, stderr, tc.in)
		})
	}
	code, stdout, _ := runCtl([]string{"help"}, nil)
	require.Equal(t, exitOK, code)
	require.Contains(t, stdout, "usage: ledgerctl verify")
}

// TestVerify runs `ledgerctl verify` on a fresh database: clean, then
// after a direct edit that bypasses the append-only trigger.
func TestVerify(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	pool := testdb.Fresh(t)
	url := pool.Config().ConnString()
	l := testdb.Ledger(t, pool, clock.NewFake(time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)), slog.New(slog.DiscardHandler))
	src, err := l.CreateAccount(ctx, ledger.NewAccount{Currency: "INR", NormalBalance: ledger.NormalCredit, AllowNegative: true})
	require.NoError(t, err)
	dst, err := l.CreateAccount(ctx, ledger.NewAccount{Currency: "INR", NormalBalance: ledger.NormalCredit})
	require.NoError(t, err)
	for range 10 {
		_, _, err := l.CreateTransfer(ctx, ledger.NewTransfer{ID: uuid.New(), DebitAccount: src.ID, CreditAccount: dst.ID, Amount: 5, Currency: "INR"})
		require.NoError(t, err)
	}
	_, err = l.SealAvailable(ctx, 8)
	require.NoError(t, err)

	// -database wins over DATABASE_URL.
	code, stdout, stderr := runCtl([]string{"verify", "-database", url}, map[string]string{"DATABASE_URL": "postgres://nowhere"})
	require.Equal(t, exitOK, code, stderr)
	require.Contains(t, stdout, "journal:  20 entries, last seq 20, head at seq 20")
	require.Contains(t, stdout, "segments: 2 sealed, through seq 16")
	require.Contains(t, stdout, "OK: hash chain and manifests verify")

	tx, err := pool.Begin(ctx)
	require.NoError(t, err)
	_, err = tx.Exec(ctx, `SET LOCAL session_replication_role = replica`)
	require.NoError(t, err)
	_, err = tx.Exec(ctx, `UPDATE journal_entries SET amount = 6 WHERE seq = 18`)
	require.NoError(t, err)
	require.NoError(t, tx.Commit(ctx))

	code, stdout, stderr = runCtl([]string{"verify"}, map[string]string{"DATABASE_URL": url})
	require.Equal(t, exitBroken, code, stderr)
	require.Contains(t, stdout, "BROKEN at seq 18: 1 problem(s)")
	require.Contains(t, stdout, "seq 18: hash does not match the entry's contents")

	// The end-of-test check reports the same tamper (and the counters
	// it no longer matches).
	require.ErrorContains(t, invariants.Check(ctx, pool), "I8: seq 18: hash does not match")
}
