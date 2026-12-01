// Package bench is the hot-account benchmark (ROADMAP M9, DESIGN §12). It
// drives the ledger in-process with closed-loop clients sending
// single-phase transfers, on each write path (rowlock, singlewriter) at
// several hot-account skews, and reports transfers/s and p50/p99/p999
// latency. Each run gets a fresh database cloned from the migrated
// template and ends with invariants.Check. `make bench` runs it and writes
// the tables to docs/RESULTS.md.
package bench
