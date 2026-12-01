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
	"github.com/tharun-0106/LegderLine/internal/resultsdoc"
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

// The chaos section of docs/RESULTS.md lies between these markers; `make
// chaos` rewrites it after every run (DESIGN §12).
const (
	BeginMarker = "<!-- chaos:begin -->"
	EndMarker   = "<!-- chaos:end -->"
)

// Summary is the totals over a run's results, rendered by WriteSummary
// (text) and Markdown (RESULTS.md).
type Summary struct {
	Seeds                          int
	Elapsed                        time.Duration
	Violations, HarnessErrors      int
	Failing                        []uint64
	WriteModes                     map[string]int
	Ops, Requests, Unresolved      int64
	WorkerRestarts, RelayRestarts  int64
	Payments, Outcomes             map[string]int
	LinOps, LinHistories, LinViols int
	Tampered, Detected             map[TamperKind]int
	Faults                         map[faults.Point]int
}

// Summarize totals results.
func Summarize(results []Result, elapsed time.Duration) Summary {
	s := Summary{
		Seeds: len(results), Elapsed: elapsed, WriteModes: map[string]int{},
		Payments: map[string]int{}, Outcomes: map[string]int{},
		Tampered: map[TamperKind]int{}, Detected: map[TamperKind]int{}, Faults: map[faults.Point]int{},
	}
	for _, r := range results {
		s.WriteModes[string(r.WriteMode)]++
		if r.Tamper != nil {
			s.Tampered[r.Tamper.Kind]++
			if r.TamperDetected {
				s.Detected[r.Tamper.Kind]++
			}
		}
		if r.Failed() {
			s.Failing = append(s.Failing, r.Seed)
		}
		s.Violations += len(r.Violations)
		if r.Err != nil {
			s.HarnessErrors++
		}
		s.Ops, s.Requests, s.Unresolved = s.Ops+r.Ops, s.Requests+r.Requests, s.Unresolved+r.Unresolved
		s.WorkerRestarts, s.RelayRestarts = s.WorkerRestarts+r.WorkerRestarts, s.RelayRestarts+r.RelayRestarts
		s.LinOps, s.LinHistories = s.LinOps+r.LinOps, s.LinHistories+r.LinHistories
		for _, v := range r.Violations {
			if strings.HasPrefix(v, linViolationPrefix) {
				s.LinViols++
			}
		}
		for k, v := range r.Payments {
			s.Payments[k] += v
		}
		for k, v := range r.Faults {
			s.Faults[k] += v
		}
		for k, v := range r.Outcomes {
			s.Outcomes[k] += v
		}
	}
	return s
}

// tamperTotals returns how many tampers were applied and detected.
func (s Summary) tamperTotals() (tampered, detected int) {
	for _, k := range TamperKinds {
		tampered, detected = tampered+s.Tampered[k], detected+s.Detected[k]
	}
	return tampered, detected
}

func (s Summary) failingList() string {
	parts := make([]string, len(s.Failing))
	for i, seed := range s.Failing {
		parts[i] = strconv.FormatUint(seed, 10)
	}
	return strings.Join(parts, " ")
}

// WriteSummary writes the totals over results: seeds, violations, payments
// by status, and faults injected by type, flagging any point that never
// fired.
func WriteSummary(w io.Writer, results []Result, elapsed time.Duration) {
	s := Summarize(results, elapsed)
	p := func(format string, args ...any) { _, _ = fmt.Fprintf(w, format, args...) }
	p("\n=== chaos summary ===\n")
	p("seeds: %d   violations: %d   harness errors: %d   failing seeds: %d   elapsed: %s\n",
		s.Seeds, s.Violations, s.HarnessErrors, len(s.Failing), s.Elapsed.Round(time.Second))
	if len(s.Failing) > 0 {
		p("failing: %s\n", s.failingList())
	}
	p("write paths: %s\n", formatCounts(s.WriteModes))
	p("ops: %d   requests: %d   unresolved by clients (settled later): %d\n", s.Ops, s.Requests, s.Unresolved)
	p("payments: %s   (settled vs left pending)\n", formatCounts(s.Payments))
	p("worker restarts after api crashes: %d   relay restarts after relay crashes: %d\n", s.WorkerRestarts, s.RelayRestarts)
	p("definite answers: %s\n", formatCounts(s.Outcomes))
	p("linearizability: histories checked %d (%d ops), violations %d\n", s.LinHistories, s.LinOps, s.LinViols)
	byKind := make([]string, 0, len(TamperKinds))
	for _, k := range TamperKinds {
		byKind = append(byKind, fmt.Sprintf("%s %d/%d", k, s.Detected[k], s.Tampered[k]))
	}
	tampered, detected := s.tamperTotals()
	p("journal.tamper: detected %d/%d   (%s)\n", detected, tampered, strings.Join(byKind, ", "))
	p("\nfaults injected by type:\n")
	for _, pr := range Points {
		mark := ""
		if s.Faults[pr.p] == 0 {
			mark = "   <- never fired"
		}
		p("  %-28s %6d%s\n", pr.p, s.Faults[pr.p], mark)
	}
	p("  %-28s %6d   (once per seed, after the checks)\n", faults.JournalTamper, s.Faults[faults.JournalTamper])
}

// Markdown renders s as the chaos section of RESULTS.md, markers included.
// date is when the run finished; parallel is how many seeds ran at once.
func Markdown(s Summary, cfg Config, parallel int, date time.Time) string {
	var b strings.Builder
	p := func(format string, args ...any) { _, _ = fmt.Fprintf(&b, format, args...) }
	p("%s\n## Chaos: invariants under injected faults\n\n", BeginMarker)
	p("Produced by `make chaos SEEDS=%d` on %s, in %s. Each seed runs on its own fresh database (DESIGN §4).\n\n",
		s.Seeds, date.UTC().Format("2006-01-02 15:04 MST"), s.Elapsed.Round(time.Second))

	tampered, detected := s.tamperTotals()
	failing := "none"
	if len(s.Failing) > 0 {
		failing = s.failingList()
	}
	p("| Metric | Result |\n| --- | ---: |\n")
	p("| Seeds run | %d (%s) |\n", s.Seeds, mdCounts(s.WriteModes))
	p("| Invariant and contract violations (I1–I8, client checks) | **%d** |\n", s.Violations)
	p("| Harness errors | %d |\n", s.HarnessErrors)
	p("| Failing seeds | %s |\n", failing)
	p("| Client operations / HTTP requests | %d / %d |\n", s.Ops, s.Requests)
	p("| Operations left indeterminate by clients, settled later | %d |\n", s.Unresolved)
	settled := maps.Clone(s.Payments)
	delete(settled, "pending")
	p("| Payments settled / left pending | %s / **%d** |\n", mdCounts(settled), s.Payments["pending"])
	p("| Linearizability: histories checked (ops), violations | %d (%d), **%d** |\n", s.LinHistories, s.LinOps, s.LinViols)
	p("| Journal tampering detected | **%d / %d** |\n", detected, tampered)
	p("| Worker restarts after API crashes / relay restarts | %d / %d |\n", s.WorkerRestarts, s.RelayRestarts)

	p("\n| Fault injected | Count |\n| --- | ---: |\n")
	for _, pr := range Points {
		mark := ""
		if s.Faults[pr.p] == 0 {
			mark = " (never fired)"
		}
		p("| `%s` | %d%s |\n", pr.p, s.Faults[pr.p], mark)
	}
	p("| `%s` | %d |\n", faults.JournalTamper, s.Faults[faults.JournalTamper])

	byKind := make([]string, 0, len(TamperKinds))
	for _, k := range TamperKinds {
		byKind = append(byKind, fmt.Sprintf("%s %d/%d", k, s.Detected[k], s.Tampered[k]))
	}
	p("\nTamper kinds, detected/applied: %s.\n\n", strings.Join(byKind, ", "))
	p("**Workload per seed:** %d clients × %d operations (payments, single- and two-phase transfers, with retries, "+
		"concurrent duplicates and key mismatches), plus %d linearizability clients × %d operations on %d accounts of their own. "+
		"Fake clock at %d× real time; %d seeds at a time; write path %s. "+
		"After the workload, faults stop, the system settles, and `invariants.Check` (I1–I8) plus the client-side checks run; "+
		"then the journal is tampered with once and both verifiers must catch it.\n",
		cfg.Clients, cfg.OpsPerClient, cfg.LinClients, cfg.LinOpsPerClient, cfg.LinAccounts,
		cfg.Dilation, parallel, describeWriteMode(cfg.WriteMode))
	p("%s\n", EndMarker)
	return b.String()
}

func describeWriteMode(mode string) string {
	if mode == WriteAlternate {
		return "alternating by seed (odd seeds rowlock, even seeds singlewriter)"
	}
	return mode
}

// WriteResults puts section (from Markdown) into the file at path,
// replacing an earlier chaos section and keeping everything else.
func WriteResults(path, section string) error {
	return resultsdoc.Write(path, BeginMarker, EndMarker, section)
}

// mdCounts is formatCounts for prose: "a 3, b 4".
func mdCounts[K ~string](m map[K]int) string {
	if len(m) == 0 {
		return "none"
	}
	keys := slices.Sorted(maps.Keys(m))
	parts := make([]string, len(keys))
	for i, k := range keys {
		parts[i] = fmt.Sprintf("%s %d", k, m[k])
	}
	return strings.Join(parts, ", ")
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
