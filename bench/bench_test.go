package bench

import (
	"context"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/tharun-0106/LegderLine/internal/ledger"
)

func TestPercentile(t *testing.T) {
	t.Parallel()
	ms := func(n int) time.Duration { return time.Duration(n) * time.Millisecond }
	var lat []time.Duration
	for i := 1; i <= 1000; i++ {
		lat = append(lat, ms(i))
	}
	tests := []struct {
		in   []time.Duration
		p    float64
		want time.Duration
	}{
		{nil, 0.5, 0},
		{[]time.Duration{ms(7)}, 0.999, ms(7)},
		{lat, 0.50, ms(500)},
		{lat, 0.99, ms(990)},
		{lat, 0.999, ms(999)},
		{lat, 1, ms(1000)},
		{lat[:10], 0.99, ms(10)},
		{lat[:10], 0.5, ms(5)},
	}
	for _, tc := range tests {
		require.Equal(t, tc.want, Percentile(tc.in, tc.p), "p=%v n=%d", tc.p, len(tc.in))
	}
}

func TestPickSkew(t *testing.T) {
	t.Parallel()
	hot := ledger.Account{ID: uuid.New()}
	wallets := make([]ledger.Account, 10)
	for i := range wallets {
		wallets[i] = ledger.Account{ID: uuid.New()}
	}
	for _, skew := range []int{0, 50, 90, 100} {
		rng := rand.New(rand.NewPCG(1, 2))
		const n = 20_000
		toHot := 0
		for range n {
			tr := pick(rng, hot, wallets, skew)
			require.NotEqual(t, tr.DebitAccount, tr.CreditAccount)
			require.NotEqual(t, hot.ID, tr.DebitAccount, "the hot account only receives")
			require.True(t, tr.Amount >= 1 && tr.Amount <= 100)
			if tr.CreditAccount == hot.ID {
				toHot++
			}
		}
		require.InDelta(t, float64(skew)/100, float64(toHot)/n, 0.01, "skew %d", skew)
	}
}

func TestReplaceSection(t *testing.T) {
	t.Parallel()
	section := BeginMarker + "\nnew\n" + EndMarker + "\n"
	doc := "# R\n\nbefore\n\n" + BeginMarker + "\nold\nold\n" + EndMarker + "\n\nafter\n"
	require.Equal(t, "# R\n\nbefore\n\n"+section+"\nafter\n", ReplaceSection(doc, section))
	require.Equal(t, "# R\n\n"+section, ReplaceSection("# R", section))
	require.Equal(t, ReplaceSection(doc, section), ReplaceSection(ReplaceSection(doc, section), section), "idempotent")
}

func TestMarkdownAndWrite(t *testing.T) {
	t.Parallel()
	cfg := DefaultConfig()
	results := []Result{
		{Mode: ledger.WriteRowLock, Skew: 90, Concurrency: 64, Transfers: 1000, Throughput: 100, P50: time.Millisecond, P99: 5 * time.Millisecond, P999: 9 * time.Millisecond},
		{Mode: ledger.WriteSingleWriter, Skew: 90, Concurrency: 64, Transfers: 3000, Throughput: 300, P50: time.Millisecond, P99: 2 * time.Millisecond, P999: 3 * time.Millisecond},
	}
	md := Markdown(results, Specs{Date: time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC), CPU: "cpu", LogicalCPUs: 8}, cfg)
	require.True(t, strings.HasPrefix(md, BeginMarker))
	require.True(t, strings.HasSuffix(md, EndMarker+"\n"))
	require.Contains(t, md, "| rowlock | 90% | 64 | 100 | 1.00 ms | 5.00 ms | 9.00 ms | 0 |")
	require.Contains(t, md, "| 90% | 100 | 300 | 3.00× | 5.00 ms | 2.00 ms |")

	path := filepath.Join(t.TempDir(), "RESULTS.md")
	require.NoError(t, WriteResults(path, md))
	require.NoError(t, WriteResults(path, md))
	b, err := os.ReadFile(path) //nolint:gosec // G304: test temp file
	require.NoError(t, err)
	require.Equal(t, 1, strings.Count(string(b), BeginMarker))
	require.True(t, strings.HasPrefix(string(b), "# Ledgerline — Results"))
}

// TestRunSmoke runs a short benchmark on both write paths against the
// docker-compose Postgres. Run itself ends every run with
// invariants.Check (CLAUDE.md rule 7) and fails on a violation.
func TestRunSmoke(t *testing.T) {
	t.Parallel()
	dbURL := os.Getenv("DATABASE_URL")
	if dbURL == "" {
		t.Fatal("DATABASE_URL is not set; run tests with `make test` (after `make up && make migrate`)")
	}
	cfg := DefaultConfig()
	cfg.DatabaseURL = dbURL
	cfg.Skews = []int{90}
	cfg.Concurrency, cfg.Accounts = 8, 20
	cfg.Warmup, cfg.Duration = 200*time.Millisecond, time.Second
	cfg.Shards, cfg.BatchSize = 2, 16
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	results, err := Run(ctx, cfg, nil)
	require.NoError(t, err)
	require.Len(t, results, 2)
	for _, r := range results {
		require.Positive(t, r.Transfers, "%s", r.Mode)
		require.Zero(t, r.Errors)
		require.Positive(t, r.Throughput)
		require.LessOrEqual(t, r.P50, r.P99)
		require.LessOrEqual(t, r.P99, r.P999)
	}
	require.Equal(t, []ledger.WriteMode{ledger.WriteRowLock, ledger.WriteSingleWriter}, []ledger.WriteMode{results[0].Mode, results[1].Mode})
}

func TestConfigValidate(t *testing.T) {
	t.Parallel()
	good := DefaultConfig()
	good.DatabaseURL = "postgres://x"
	require.NoError(t, good.validate())
	for name, mut := range map[string]func(*Config){
		"no url":       func(c *Config) { c.DatabaseURL = "" },
		"bad mode":     func(c *Config) { c.Modes = []ledger.WriteMode{"fast"} },
		"empty mode":   func(c *Config) { c.Modes = []ledger.WriteMode{""} },
		"bad skew":     func(c *Config) { c.Skews = []int{101} },
		"no skews":     func(c *Config) { c.Skews = nil },
		"one account":  func(c *Config) { c.Accounts = 1 },
		"no clients":   func(c *Config) { c.Concurrency = 0 },
		"zero time":    func(c *Config) { c.Duration = 0 },
		"zero shards":  func(c *Config) { c.Shards = 0 },
		"zero batches": func(c *Config) { c.BatchSize = 0 },
	} {
		c := good
		mut(&c)
		require.Error(t, c.validate(), name)
	}
}
