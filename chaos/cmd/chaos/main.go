// Command chaos runs the Ledgerline chaos harness (DESIGN §4): for each
// seed, a fresh database and in-process deployment, a concurrent client
// workload under a seeded fault schedule, a settle phase, then every
// invariant. It prints a report, records failing seeds in
// chaos/failing_seeds.txt and exits 1 on any violation.
//
//	go run ./chaos/cmd/chaos -seeds 500            # seeds 1..500
//	go run ./chaos/cmd/chaos -seeds 500 -out docs/RESULTS.md  # what `make chaos` runs
//	go run ./chaos/cmd/chaos -seed 42              # one seed
//	go run ./chaos/cmd/chaos -create-template      # used by `make migrate`
package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/tharun-0106/LegderLine/chaos"
)

func main() {
	os.Exit(run())
}

func run() int {
	cfg := chaos.DefaultConfig()
	seeds := flag.Int("seeds", 50, "number of seeds to run, starting at -start")
	start := flag.Uint64("start", 1, "first seed")
	one := flag.Uint64("seed", 0, "run only this seed (overrides -seeds and -start)")
	parallel := flag.Int("parallel", 4, "seeds run at once")
	createTemplate := flag.Bool("create-template", false, "create the template database if missing, then exit")
	record := flag.Bool("record", true, "append failing seeds to "+chaos.FailingSeedsFile)
	verbose := flag.Bool("v", false, "log the deployments' warnings to stderr")
	out := flag.String("out", "", "results file to write the chaos section into, e.g. docs/RESULTS.md (empty: print only)")
	flag.IntVar(&cfg.Clients, "clients", cfg.Clients, "concurrent clients per seed")
	flag.IntVar(&cfg.OpsPerClient, "ops", cfg.OpsPerClient, "operations per client")
	flag.IntVar(&cfg.Dilation, "dilation", cfg.Dilation, "fake-clock speed-up over real time")
	flag.BoolVar(&cfg.KeepFailedDB, "keep-failed-db", cfg.KeepFailedDB, "keep a failing seed's database")
	flag.IntVar(&cfg.LinClients, "lin-clients", cfg.LinClients, "linearizability clients per seed (0 turns the check off)")
	flag.IntVar(&cfg.LinOpsPerClient, "lin-ops", cfg.LinOpsPerClient, "operations per linearizability client")
	flag.StringVar(&cfg.WriteMode, "write-mode", cfg.WriteMode,
		"ledger write path: rowlock, singlewriter, or alternate (odd seeds rowlock, even seeds singlewriter)")
	flag.BoolVar(&cfg.Tamper, "tamper", cfg.Tamper, "tamper with each seed's journal after its checks; fail unless detected")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	cfg.DatabaseURL, cfg.NATSURL = os.Getenv("DATABASE_URL"), os.Getenv("NATS_URL")
	if *createTemplate {
		if err := chaos.CreateTemplate(ctx, cfg.DatabaseURL); err != nil {
			fmt.Fprintln(os.Stderr, err)
			return 2
		}
		return 0
	}
	root, err := chaos.RepoRoot()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 2
	}
	cfg.MigrationsDir = filepath.Join(root, "migrations")
	cfg.LinFailureDir = filepath.Join(root, "chaos", "lin-failures")
	if *verbose {
		cfg.Log = slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelWarn}))
	}

	list := make([]uint64, 0, *seeds)
	if *one != 0 {
		list = append(list, *one)
	} else {
		for i := range *seeds {
			list = append(list, *start+uint64(i)) //nolint:gosec // G115: i is a non-negative flag value
		}
	}
	fmt.Printf("chaos: %d seeds, %d at a time, %d clients x %d ops, %d linearizability clients x %d ops, dilation %dx, write mode %s\n",
		len(list), *parallel, cfg.Clients, cfg.OpsPerClient, cfg.LinClients, cfg.LinOpsPerClient, cfg.Dilation, cfg.WriteMode)

	began := time.Now()
	results, err := chaos.RunMany(ctx, cfg, list, *parallel, func(r chaos.Result) { chaos.WriteSeedLine(os.Stdout, r) })
	if err != nil && results == nil {
		fmt.Fprintln(os.Stderr, err)
		return 2
	}
	elapsed := time.Since(began)
	chaos.WriteSummary(os.Stdout, results, elapsed)
	// Failing runs are written too: the published numbers are whatever
	// the last run found.
	var writeErr error
	if *out != "" && len(results) > 0 {
		section := chaos.Markdown(chaos.Summarize(results, elapsed), cfg, *parallel, time.Now())
		if writeErr = chaos.WriteResults(*out, section); writeErr != nil {
			fmt.Fprintln(os.Stderr, "writing results:", writeErr)
		} else {
			fmt.Printf("chaos section written to %s\n", *out)
		}
	}

	var failing []uint64
	for _, r := range results {
		if r.Failed() {
			failing = append(failing, r.Seed)
		}
	}
	if len(failing) > 0 && *record {
		path := filepath.Join(root, chaos.FailingSeedsFile)
		if err := chaos.RecordFailingSeeds(path, failing); err != nil {
			fmt.Fprintln(os.Stderr, "recording failing seeds:", err)
		} else {
			fmt.Printf("failing seeds recorded in %s\n", chaos.FailingSeedsFile)
		}
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 2
	}
	if len(failing) > 0 {
		return 1
	}
	if writeErr != nil {
		return 2
	}
	return 0
}
