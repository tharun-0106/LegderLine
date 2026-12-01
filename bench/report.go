package bench

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"runtime"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/tharun-0106/LegderLine/internal/ledger"
)

// The bench section of docs/RESULTS.md lies between these markers; the
// rest of the file is left alone.
const (
	BeginMarker = "<!-- bench:begin -->"
	EndMarker   = "<!-- bench:end -->"
)

// Specs describe the machine and database a benchmark ran on.
type Specs struct {
	Date              time.Time
	OS, Arch          string
	CPU               string
	LogicalCPUs       int
	Memory            string
	Go                string
	Postgres          string
	SynchronousCommit string
}

// MachineSpecs collects Specs; anything it cannot find is "unknown".
func MachineSpecs(ctx context.Context, databaseURL string) Specs {
	s := Specs{
		Date: time.Now().UTC(), OS: runtime.GOOS, Arch: runtime.GOARCH,
		CPU: cpuModel(ctx), LogicalCPUs: runtime.NumCPU(), Memory: memory(ctx), Go: runtime.Version(),
		Postgres: "unknown", SynchronousCommit: "unknown",
	}
	if conn, err := pgx.Connect(ctx, databaseURL); err == nil {
		_ = conn.QueryRow(ctx, `SHOW server_version`).Scan(&s.Postgres)
		_ = conn.QueryRow(ctx, `SHOW synchronous_commit`).Scan(&s.SynchronousCommit)
		_ = conn.Close(ctx)
	}
	return s
}

func cpuModel(ctx context.Context) string {
	switch runtime.GOOS {
	case "linux":
		if v := procField("/proc/cpuinfo", "model name"); v != "" {
			return v
		}
	case "windows":
		if v := command(ctx, "powershell", "-NoProfile", "-Command", "(Get-CimInstance Win32_Processor | Select-Object -First 1).Name"); v != "" {
			return v
		}
		if v := os.Getenv("PROCESSOR_IDENTIFIER"); v != "" {
			return v
		}
	case "darwin":
		if v := command(ctx, "sysctl", "-n", "machdep.cpu.brand_string"); v != "" {
			return v
		}
	}
	return "unknown"
}

func memory(ctx context.Context) string {
	var bytes uint64
	switch runtime.GOOS {
	case "linux":
		if f := strings.Fields(procField("/proc/meminfo", "MemTotal")); len(f) > 0 {
			kb, _ := strconv.ParseUint(f[0], 10, 64)
			bytes = kb * 1024
		}
	case "windows":
		bytes, _ = strconv.ParseUint(command(ctx, "powershell", "-NoProfile", "-Command",
			"(Get-CimInstance Win32_ComputerSystem).TotalPhysicalMemory"), 10, 64)
	case "darwin":
		bytes, _ = strconv.ParseUint(command(ctx, "sysctl", "-n", "hw.memsize"), 10, 64)
	}
	if bytes == 0 {
		return "unknown"
	}
	return fmt.Sprintf("%.0f GiB", float64(bytes)/(1<<30))
}

// procField returns the value of the first "key: value" line of a /proc file.
func procField(path, key string) string {
	f, err := os.Open(path) //nolint:gosec // G304: fixed /proc paths
	if err != nil {
		return ""
	}
	defer func() { _ = f.Close() }()
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		if k, v, ok := strings.Cut(sc.Text(), ":"); ok && strings.TrimSpace(k) == key {
			return strings.TrimSpace(v)
		}
	}
	return ""
}

func command(ctx context.Context, name string, args ...string) string {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	out, err := exec.CommandContext(ctx, name, args...).Output() //nolint:gosec // G204: fixed commands
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(out))
}

// Markdown renders the bench section of RESULTS.md, markers included.
func Markdown(results []Result, specs Specs, cfg Config) string {
	var b strings.Builder
	p := func(format string, args ...any) { fmt.Fprintf(&b, format, args...) }
	p("%s\n## Write paths: rowlock vs singlewriter\n\n", BeginMarker)
	p("Produced by `make bench` on %s. Each row is one run on a fresh database.\n\n", specs.Date.Format("2006-01-02 15:04 MST"))

	p("| Write path | Hot-account skew | Clients | Transfers/s | p50 | p99 | p999 | Errors |\n")
	p("| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |\n")
	for _, r := range results {
		p("| %s | %d%% | %d | %.0f | %s | %s | %s | %d |\n", r.Mode, r.Skew, r.Concurrency, r.Throughput,
			ms(r.P50), ms(r.P99), ms(r.P999), r.Errors)
	}

	// Side by side per skew, when both paths ran.
	byKey := map[string]Result{}
	for _, r := range results {
		byKey[fmt.Sprintf("%s/%d", r.Mode, r.Skew)] = r
	}
	var rows []string
	for _, skew := range cfg.Skews {
		rl, ok1 := byKey[fmt.Sprintf("%s/%d", ledger.WriteRowLock, skew)]
		sw, ok2 := byKey[fmt.Sprintf("%s/%d", ledger.WriteSingleWriter, skew)]
		if !ok1 || !ok2 || rl.Throughput == 0 {
			continue
		}
		rows = append(rows, fmt.Sprintf("| %d%% | %.0f | %.0f | %.2f× | %s | %s |\n", skew,
			rl.Throughput, sw.Throughput, sw.Throughput/rl.Throughput, ms(rl.P99), ms(sw.P99)))
	}
	if len(rows) > 0 {
		p("\n| Hot-account skew | rowlock tx/s | singlewriter tx/s | singlewriter / rowlock | rowlock p99 | singlewriter p99 |\n")
		p("| ---: | ---: | ---: | ---: | ---: | ---: |\n")
		for _, r := range rows {
			p("%s", r)
		}
	}

	p("\n**Machine:** %s, %d logical CPUs, %s RAM, %s/%s, %s. Postgres %s (synchronous_commit=%s) on the same machine, as `make up` runs it.\n\n",
		specs.CPU, specs.LogicalCPUs, specs.Memory, specs.OS, specs.Arch, specs.Go, specs.Postgres, specs.SynchronousCommit)
	p("**Workload:** %d closed-loop clients call `ledger.CreateTransfer` in-process, without HTTP or the idempotency layer, "+
		"so the numbers isolate the write path. Each sends single-phase transfers back to back. "+
		"Each run clones a fresh database from the migrated template, with %d funded wallets and one hot merchant account. "+
		"With probability = skew a transfer pays the hot account from a random wallet; otherwise it moves 1–100 paise between two random wallets. "+
		"The first %s of each run is warmup and is discarded; the next %s is measured. "+
		"Latency is from call to return, for transfers started in the measured window. "+
		"singlewriter runs %d shards with batches of up to %d. "+
		"Every run ends with `invariants.Check` (I1–I8) passing. Client seed %d.\n",
		cfg.Concurrency, cfg.Accounts, cfg.Warmup, cfg.Duration, cfg.Shards, cfg.BatchSize, cfg.Seed)
	p("%s\n", EndMarker)
	return b.String()
}

func ms(d time.Duration) string {
	return fmt.Sprintf("%.2f ms", float64(d)/float64(time.Millisecond))
}

// WriteResults puts section (from Markdown) into the file at path,
// replacing an earlier bench section between the markers and keeping
// everything else. A missing file is created.
func WriteResults(path, section string) error {
	old, err := os.ReadFile(path) //nolint:gosec // G304: the caller's output path
	if errors.Is(err, fs.ErrNotExist) {
		old = []byte("# Ledgerline — Results\n\nMeasured evidence for the claims in DESIGN.md (§12).\n")
	} else if err != nil {
		return err
	}
	return os.WriteFile(path, []byte(ReplaceSection(string(old), section)), 0o644) //nolint:gosec // G306: a docs file
}

// ReplaceSection returns doc with its bench section replaced by section,
// or with section appended if doc has none.
func ReplaceSection(doc, section string) string {
	i := strings.Index(doc, BeginMarker)
	j := strings.Index(doc, EndMarker)
	if i >= 0 && j > i {
		rest := doc[j+len(EndMarker):]
		rest = strings.TrimPrefix(rest, "\n")
		return doc[:i] + section + rest
	}
	if !strings.HasSuffix(doc, "\n") {
		doc += "\n"
	}
	return doc + "\n" + section
}
