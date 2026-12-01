package chaos

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/tharun-0106/LegderLine/internal/faults"
)

// FailingSeedsFile is where failing seeds are recorded, relative to the
// repository root. `make test` re-runs them (TestFailingSeeds).
const FailingSeedsFile = "chaos/failing_seeds.txt"

// WriteSeedLine writes one line for r.
func WriteSeedLine(w io.Writer, r Result) {
	status := "ok"
	switch {
	case r.Err != nil:
		status = "ERROR"
	case len(r.Violations) > 0:
		status = fmt.Sprintf("FAIL (%d violations)", len(r.Violations))
	}
	fired := 0
	for _, n := range r.Faults {
		fired += n
	}
	tamper := "-"
	if r.Tamper != nil {
		tamper = fmt.Sprintf("%s@%d", r.Tamper.Kind, r.Tamper.Seq)
		if !r.TamperDetected {
			tamper += "(MISSED)"
		}
	}
	_, _ = fmt.Fprintf(w, "seed %-6d %-22s %-12s %6.1fs (load %.1fs, settle %.1fs)  ops=%d reqs=%d payments=%s faults=%d restarts=%d/%d lin=%d/%d tamper=%s\n",
		r.Seed, status, r.WriteMode, r.Duration.Seconds(), r.Workload.Seconds(), r.Settle.Seconds(), r.Ops, r.Requests,
		formatCounts(r.Payments), fired, r.WorkerRestarts, r.RelayRestarts, r.LinOps, r.LinHistories, tamper)
	if r.Err != nil {
		_, _ = fmt.Fprintf(w, "    error: %v\n", r.Err)
	}
	for _, v := range r.Violations {
		_, _ = fmt.Fprintf(w, "    violation: %s\n", v)
	}
	if r.KeptDB != "" {
		_, _ = fmt.Fprintf(w, "    database kept: %s\n", r.KeptDB)
	}
}

// WriteSummary writes the totals over results: seeds, violations, payments
// by status, and faults injected by type, flagging any point that never
// fired.
func WriteSummary(w io.Writer, results []Result, elapsed time.Duration) {
	var failing []string
	violations, errs := 0, 0
	var ops, reqs, unresolved, restarts, relays int64
	linOps, linHistories, linViolations := 0, 0, 0
	payments := map[string]int{}
	fired := map[faults.Point]int{}
	outcomes := map[string]int{}
	tampered, detected := map[TamperKind]int{}, map[TamperKind]int{}
	modes := map[string]int{}
	for _, r := range results {
		modes[string(r.WriteMode)]++
		if r.Tamper != nil {
			tampered[r.Tamper.Kind]++
			if r.TamperDetected {
				detected[r.Tamper.Kind]++
			}
		}
		if r.Failed() {
			failing = append(failing, strconv.FormatUint(r.Seed, 10))
		}
		violations += len(r.Violations)
		if r.Err != nil {
			errs++
		}
		ops, reqs, unresolved = ops+r.Ops, reqs+r.Requests, unresolved+r.Unresolved
		restarts, relays = restarts+r.WorkerRestarts, relays+r.RelayRestarts
		linOps, linHistories = linOps+r.LinOps, linHistories+r.LinHistories
		for _, v := range r.Violations {
			if strings.HasPrefix(v, linViolationPrefix) {
				linViolations++
			}
		}
		for k, v := range r.Payments {
			payments[k] += v
		}
		for k, v := range r.Faults {
			fired[k] += v
		}
		for k, v := range r.Outcomes {
			outcomes[k] += v
		}
	}
	p := func(format string, args ...any) { _, _ = fmt.Fprintf(w, format, args...) }
	p("\n=== chaos summary ===\n")
	p("seeds: %d   violations: %d   harness errors: %d   failing seeds: %d   elapsed: %s\n",
		len(results), violations, errs, len(failing), elapsed.Round(time.Second))
	if len(failing) > 0 {
		p("failing: %s\n", strings.Join(failing, " "))
	}
	p("write paths: %s\n", formatCounts(modes))
	p("ops: %d   requests: %d   unresolved by clients (settled later): %d\n", ops, reqs, unresolved)
	p("payments: %s   (settled vs left pending)\n", formatCounts(payments))
	p("worker restarts after api crashes: %d   relay restarts after relay crashes: %d\n", restarts, relays)
	p("definite answers: %s\n", formatCounts(outcomes))
	p("linearizability: histories checked %d (%d ops), violations %d\n", linHistories, linOps, linViolations)
	var tamperTotal, detectedTotal int
	byKind := make([]string, 0, len(TamperKinds))
	for _, k := range TamperKinds {
		tamperTotal, detectedTotal = tamperTotal+tampered[k], detectedTotal+detected[k]
		byKind = append(byKind, fmt.Sprintf("%s %d/%d", k, detected[k], tampered[k]))
	}
	p("journal.tamper: detected %d/%d   (%s)\n", detectedTotal, tamperTotal, strings.Join(byKind, ", "))
	p("\nfaults injected by type:\n")
	for _, pr := range Points {
		mark := ""
		if fired[pr.p] == 0 {
			mark = "   <- never fired"
		}
		p("  %-28s %6d%s\n", pr.p, fired[pr.p], mark)
	}
	p("  %-28s %6d   (once per seed, after the checks)\n", faults.JournalTamper, fired[faults.JournalTamper])
}

func formatCounts[K ~string](m map[K]int) string {
	if len(m) == 0 {
		return "{}"
	}
	keys := slices.Sorted(maps.Keys(m))
	parts := make([]string, len(keys))
	for i, k := range keys {
		parts[i] = fmt.Sprintf("%s=%d", k, m[k])
	}
	return "{" + strings.Join(parts, " ") + "}"
}

// ReadFailingSeeds returns the seeds listed in path, one per line; blank
// lines and lines starting with # are skipped. A missing file has none.
func ReadFailingSeeds(path string) ([]uint64, error) {
	f, err := os.Open(path) //nolint:gosec // G304: the path is the harness's own seed file
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	var seeds []uint64
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		s, err := strconv.ParseUint(line, 10, 64)
		if err != nil {
			return nil, fmt.Errorf("chaos: %s: bad seed %q", path, line)
		}
		seeds = append(seeds, s)
	}
	return seeds, sc.Err()
}

// RecordFailingSeeds appends to path the seeds not listed there yet.
func RecordFailingSeeds(path string, seeds []uint64) error {
	have, err := ReadFailingSeeds(path)
	if err != nil {
		return err
	}
	var add []string
	for _, s := range seeds {
		if !slices.Contains(have, s) {
			have = append(have, s)
			add = append(add, strconv.FormatUint(s, 10))
		}
	}
	if len(add) == 0 {
		return nil
	}
	f, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644) //nolint:gosec // G302/G304: a source file of the repo
	if err != nil {
		return err
	}
	_, err = f.WriteString(strings.Join(add, "\n") + "\n")
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	return err
}
