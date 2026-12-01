// Command ledgerctl is the operator CLI. `ledgerctl verify` recomputes the
// journal's hash chain and every sealed segment manifest (DESIGN §3 I8) and
// reports the first broken seq.
package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/tharun-0106/LegderLine/internal/ledger"
)

// Exit codes.
const (
	exitOK     = 0
	exitBroken = 1
	exitError  = 2
)

// maxPrinted bounds the problems verify prints.
const maxPrinted = 20

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	code := run(ctx, os.Args[1:], os.Getenv, os.Stdout, os.Stderr)
	stop()
	os.Exit(code)
}

func usage(w io.Writer) {
	_, _ = fmt.Fprintln(w, "usage: ledgerctl verify [-database URL]")
	_, _ = fmt.Fprintln(w, "  verify  recompute the journal hash chain and segment manifests;")
	_, _ = fmt.Fprintln(w, "          exit 0 if intact, 1 if broken, 2 on error")
}

func run(ctx context.Context, args []string, getenv func(string) string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		usage(stderr)
		return exitError
	}
	switch args[0] {
	case "verify":
		return verify(ctx, args[1:], getenv, stdout, stderr)
	case "-h", "-help", "--help", "help":
		usage(stdout)
		return exitOK
	default:
		_, _ = fmt.Fprintf(stderr, "unknown command %q\n", args[0])
		usage(stderr)
		return exitError
	}
}

func verify(ctx context.Context, args []string, getenv func(string) string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("verify", flag.ContinueOnError)
	fs.SetOutput(stderr)
	dbURL := fs.String("database", getenv("DATABASE_URL"), "Postgres URL (default $DATABASE_URL)")
	if err := fs.Parse(args); err != nil {
		return exitError
	}
	if fs.NArg() > 0 {
		_, _ = fmt.Fprintf(stderr, "verify: unexpected arguments %q\n", fs.Args())
		return exitError
	}
	if *dbURL == "" {
		_, _ = fmt.Fprintln(stderr, "verify: no database: set DATABASE_URL or pass -database")
		return exitError
	}
	pool, err := pgxpool.New(ctx, *dbURL)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "verify: %v\n", err)
		return exitError
	}
	defer pool.Close()

	r, err := ledger.VerifyDB(ctx, pool)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "verify: %v\n", err)
		return exitError
	}
	_, _ = fmt.Fprintf(stdout, "journal:  %d entries, last seq %d, head at seq %d\n", r.Entries, r.LastSeq, r.Head)
	_, _ = fmt.Fprintf(stdout, "segments: %d sealed, through seq %d\n", r.Segments, r.SealedThrough)
	if r.OK() {
		_, _ = fmt.Fprintln(stdout, "OK: hash chain and manifests verify")
		return exitOK
	}
	_, _ = fmt.Fprintf(stdout, "BROKEN at seq %d: %d problem(s)\n", r.FirstBroken, r.ProblemCount)
	for i, p := range r.Problems {
		if i == maxPrinted {
			_, _ = fmt.Fprintf(stdout, "  … %d more\n", r.ProblemCount-maxPrinted)
			break
		}
		_, _ = fmt.Fprintf(stdout, "  %s\n", p)
	}
	return exitBroken
}
