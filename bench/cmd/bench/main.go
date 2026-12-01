// Command bench runs the hot-account benchmark (ROADMAP M9): every write
// path at every hot-account skew, each on a fresh database cloned from the
// migrated template. It prints the tables and writes them to -out.
//
//	go run ./bench/cmd/bench -out docs/RESULTS.md     # what `make bench` runs
//	go run ./bench/cmd/bench -duration 5s -skews 90   # a quick look
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/tharun-0106/LegderLine/bench"
	"github.com/tharun-0106/LegderLine/internal/ledger"
)

func main() {
	os.Exit(run())
}

func run() int {
	cfg := bench.DefaultConfig()
	modes := flag.String("modes", "rowlock,singlewriter", "write paths to measure, comma-separated")
	skews := flag.String("skews", "0,50,90", "hot-account skews in percent, comma-separated")
	out := flag.String("out", "", "results file to write the bench section into (empty: print only)")
	flag.IntVar(&cfg.Concurrency, "concurrency", cfg.Concurrency, "closed-loop clients")
	flag.DurationVar(&cfg.Warmup, "warmup", cfg.Warmup, "discarded warmup per run")
	flag.DurationVar(&cfg.Duration, "duration", cfg.Duration, "measured time per run")
	flag.IntVar(&cfg.Accounts, "accounts", cfg.Accounts, "funded wallets besides the hot account")
	flag.IntVar(&cfg.Shards, "shards", cfg.Shards, "singlewriter shards")
	flag.IntVar(&cfg.BatchSize, "batch", cfg.BatchSize, "singlewriter batch size")
	flag.Uint64Var(&cfg.Seed, "seed", cfg.Seed, "client seed")
	flag.Parse()

	cfg.DatabaseURL = os.Getenv("DATABASE_URL")
	cfg.Modes = nil
	for _, m := range strings.Split(*modes, ",") {
		cfg.Modes = append(cfg.Modes, ledger.WriteMode(strings.TrimSpace(m)))
	}
	cfg.Skews = nil
	for _, s := range strings.Split(*skews, ",") {
		n, err := strconv.Atoi(strings.TrimSpace(s))
		if err != nil {
			fmt.Fprintf(os.Stderr, "bench: bad skew %q\n", s)
			return 2
		}
		cfg.Skews = append(cfg.Skews, n)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	runs := len(cfg.Modes) * len(cfg.Skews)
	fmt.Printf("bench: %d runs (%s x skews %s), %d clients, %s warmup + %s measured each\n",
		runs, *modes, *skews, cfg.Concurrency, cfg.Warmup, cfg.Duration)
	began := time.Now()
	results, err := bench.Run(ctx, cfg, func(r bench.Result) {
		fmt.Printf("  %-12s skew %3d%%  %8.0f tx/s  p50 %7.2fms  p99 %7.2fms  p999 %7.2fms  errors %d\n",
			r.Mode, r.Skew, r.Throughput, ms(r.P50), ms(r.P99), ms(r.P999), r.Errors)
	})
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	section := bench.Markdown(results, bench.MachineSpecs(ctx, cfg.DatabaseURL), cfg)
	fmt.Printf("\n%s\n", section)
	if *out != "" {
		if err := bench.WriteResults(*out, section); err != nil {
			fmt.Fprintln(os.Stderr, "bench: write results:", err)
			return 1
		}
		fmt.Printf("bench: wrote %s in %s\n", *out, time.Since(began).Round(time.Second))
	}
	return 0
}

func ms(d time.Duration) float64 { return float64(d) / float64(time.Millisecond) }
