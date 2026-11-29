# Ledgerline — Roadmap

Build in order. Each milestone is one Claude Code session (`/milestone M<n>`), one PR, one commit series. Don't start a milestone until the previous one's checkboxes are all ticked and `make test` is green.

---

## M0 — Scaffold

- [x] `go mod init github.com/<you>/ledgerline`, layout from CLAUDE.md (empty packages with `doc.go`)
- [x] `docker-compose.yml` with Postgres 16 and NATS (JetStream enabled), healthchecks
- [x] `Makefile`: `up`, `down`, `migrate`, `test`, `lint`, `run`
- [x] goose migration runner wired into `make migrate`
- [x] `cmd/ledgerd` with config from env, `slog`, graceful shutdown, `GET /healthz`
- [x] `internal/clock` with `Clock` interface, `Real` and `Fake` (settable, advanceable)
- [x] GitHub Actions: lint + test with Postgres and NATS service containers
- [x] `.golangci.yml` with sensible linters (govet, staticcheck, errcheck, gosec, revive)

**Done when:** `make up && make migrate && make test` passes locally and CI is green.

## M1 — Ledger core (single-phase)

- [x] Migrations: `accounts`, `transfers`, `transfer_transitions`, `journal_entries` (hash columns nullable for now), append-only trigger
- [x] `ledger.CreateAccount`, `ledger.GetAccount` (posted, pending, available)
- [x] `ledger.CreateTransfer` single-phase, rowlock write path: lock both accounts in ascending ID order, check I3, write counters + journal in one tx
- [x] Client-chosen transfer IDs: same ID + same fields → return existing; same ID + different fields → `exists_with_different_fields` error
- [x] Domain errors with `outcome` (DESIGN §10)
- [x] `internal/invariants.Check` for I1, I2, I3
- [x] HTTP: `POST /v1/accounts`, `GET /v1/accounts/{id}`, `POST /v1/transfers`, `GET /v1/accounts/{id}/entries` (no idempotency middleware yet)
- [x] Test: 1,000 concurrent random transfers across 10 accounts with `-race`; invariants hold; no deadlocks
- [x] Test: overdraft attempts under concurrency never succeed

**Done when:** concurrency tests pass 20 runs in a row (`go test -count=20`).

## M2 — Two-phase transfers

- [x] `pending: true` + `timeout_seconds` on create; reserves via pending counters
- [x] `PostPending(id, amount?)` with partial post releasing the remainder; `VoidPending(id)`
- [x] Expiry sweeper goroutine using `clock.Clock`; expires due pending transfers in batches
- [x] Conditional transitions + `transfer_transitions` rows
- [x] Invariant I6
- [x] HTTP: `POST /v1/transfers/{id}/post`, `POST /v1/transfers/{id}/void`
- [x] Test: post vs void vs sweeper racing on the same transfer → exactly one wins, others get `invalid_transition`
- [x] Test: partial post leaves correct pending/posted counters

**Done when:** race tests pass with `-count=20`, invariants I1–I3, I6 hold.

## M3 — Idempotency layer

- [ ] Migration: `idempotency_keys`
- [ ] `internal/idempotency` store: fingerprint, insert-or-lock, lease, recovery points, stored response
- [ ] chi middleware applied to every mutating route; `Idempotency-Key` required (400 if missing)
- [ ] Responses: replay, `409 in_progress`, `422 key_reused`
- [ ] Cleanup job for keys older than 7 days (uses Clock)
- [ ] Invariant I4 (ledger side)
- [ ] Test: 50 concurrent identical requests → exactly one transfer, all others replay or 409
- [ ] Test: same key, different body → 422; replay returns identical status + body bytes

**Done when:** I4 holds under the concurrent-duplicate test with `-count=20`.

## M4 — Payments + mock PSP

- [ ] `internal/psp`: `Client` interface; `mock` server with charge log and fault hooks (DESIGN §11)
- [ ] `internal/faults`: `Injector` interface with named injection points; `Noop` and `Seeded(seed, config)` implementations
- [ ] Migrations: `payments`, `psp_events`
- [ ] Payment service: Pre-RPC → RPC → Post-RPC exactly as DESIGN §6/§8; PSP call outside any tx
- [ ] Error classification: decline → definite (void), timeout/5xx → indeterminate (leave pending)
- [ ] Recovery worker: resumes expired leases; queries PSP `GET /charges/{key}`; settles payment
- [ ] Webhook handler with `psp_events` dedup; forward-only state changes
- [ ] HTTP: `POST /v1/payments`, `GET /v1/payments/{id}`, `POST /v1/webhooks/psp`
- [ ] Invariant I5 (diff mock PSP charge log vs posted transfers)
- [ ] Tests for each PSP fault: timeout, 500-after-success, duplicate webhook, late webhook, webhook before Post-RPC

**Done when:** every PSP fault test ends with I1–I6 passing and no payment stuck pending after recovery runs.

## M5 — Outbox + events

- [ ] Migrations: `outbox`, `consumer_dedup`
- [ ] Outbox writes inside the same tx as payment state changes
- [ ] Relay: polls unpublished rows (`FOR UPDATE SKIP LOCKED`), publishes to JetStream, marks `published_at`
- [ ] Consumer helper: apply-once using `consumer_dedup` in the consumer's own tx
- [ ] One example consumer (`notifications`) that writes to its own table
- [ ] Invariant I7
- [ ] Test: relay crash between publish and mark → duplicate publish → consumer applies once

**Done when:** I7 holds with relay crash and broker outage faults.

## M6 — Chaos harness

- [ ] `chaos/` runner: for each seed, start fresh DB schema, ledgerd in-process, mock PSP, workers
- [ ] Workload generator: concurrent clients doing payments, retries (same key), double-clicks, key mismatches, two-phase transfers
- [ ] Fault scheduler from seed covering every fault in DESIGN §4, including process "crash" = cancel the context + drop in-memory state at an injection point, then restart components
- [ ] After workload: let workers settle, then run `invariants.Check` (I1–I7)
- [ ] Report: per seed and total — faults injected by type, payments, violations; failing seeds written to `chaos/failing_seeds.txt` and re-run by `make test`
- [ ] `make chaos SEEDS=N`

**Done when:** `make chaos SEEDS=500` reports 0 violations, and a deliberately broken build (e.g. remove the lease) is caught by some seed. Record that in CHANGELOG — it proves the harness has teeth.

## M7 — Linearizability check

- [ ] Record client-side histories (call, return, timestamps) for single-account operations: transfer in/out and balance reads
- [ ] Porcupine model for an account balance with non-negative constraint
- [ ] Run inside chaos runs on a subset of accounts; fail on non-linearizable history
- [ ] Optional: write HTML visualisation for a failing history

**Done when:** histories from 100 chaos seeds check clean.

## M8 — Hash chain + sealing

- [ ] Fill `prev_hash`/`hash` on insert (serialise journal appends per ledger, e.g. advisory lock or the single writer)
- [ ] Migration: `journal_segments`; sealer worker seals every N entries with a manifest hash
- [ ] `ledgerctl verify`: recompute chain + manifests, report first broken seq
- [ ] Chaos fault `journal.tamper` (direct SQL edit bypassing trigger as superuser) → verify detects it
- [ ] Invariant I8

**Done when:** 100% of injected tamper cases are detected.

## M9 — Hot account + benchmarks

- [ ] `singlewriter` write path (DESIGN §6) behind `LEDGER_WRITE_MODE`
- [ ] Both write paths pass the same test suite and chaos runs
- [ ] `bench/`: load generator with configurable concurrency and hot-account skew (0%, 50%, 90%)
- [ ] Measure transfers/s and p50/p99/p999; write tables to `docs/RESULTS.md` along with machine specs
- [ ] `make bench`

**Done when:** RESULTS.md has a comparison table produced by one command.

## M10 — Ship it

- [ ] README: one-paragraph pitch → failure model → invariants → results table → architecture diagram → how to reproduce (`make up && make chaos SEEDS=500 && make bench`) → honest limitations
- [ ] Architecture + state machine diagrams (Mermaid from DESIGN.md)
- [ ] Blog post draft in `docs/blog.md`: "I crashed my payments ledger N times. Here's what broke first."
- [ ] Clean CI badge, tagged `v1.0.0`

**Done when:** a stranger can clone, run three commands and reproduce your numbers.
