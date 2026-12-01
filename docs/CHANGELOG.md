# Changelog

## M0 — Scaffold (2026-11-29)

- Added module `github.com/tharun-0106/LegderLine` (go 1.24), the CLAUDE.md package layout, docker-compose (Postgres 16 on host port 55432, NATS 2.10 with JetStream), Makefile (`up/down/migrate/test/lint/run`), `.golangci.yml`, and GitHub Actions (lint + migrate + race tests).
- `cmd/ledgerd`: env config (`LEDGERD_ADDR`, `LOG_LEVEL`, `SHUTDOWN_TIMEOUT`), JSON slog, `GET /healthz` (liveness only, no DB), graceful shutdown on SIGINT/SIGTERM. `internal/clock`: `Clock{Now, After, NewTicker}` with `Real` and a settable/advanceable `Fake`.
- Decisions: goose and golangci-lint run via pinned `go run …@version` (goose with `no_*` driver tags) so go.mod stays free of tool deps; a no-op `00001_baseline.sql` lets `make migrate` run before any schema exists; ledgerd opens no DB pool until M1.
- Rule 6 is enforced by lint: forbidigo bans `time.Now`/`Since`/`Sleep`/… and global `math/rand` functions in `internal/` (except `internal/clock`); gosec G404 is excluded because seeded `*rand.Rand` is required.
- CI starts NATS with `docker run … -js` instead of a service container, since GitHub service containers can't pass server args. CI has not run yet (no remote).

## M1 — Ledger core, single-phase (2026-11-29)

- Added migration `00002_ledger_core` (accounts with four counters + `accounts_no_overdraft` CHECK backing I3, transfers, transfer_transitions, append-only journal_entries with UPDATE/DELETE/TRUNCATE trigger); `internal/ledger` (CreateAccount, GetAccount, ListEntries, rowlock CreateTransfer, typed errors whose outcome comes from one code→outcome table); `internal/invariants.Check` for I1–I3 in a REPEATABLE READ snapshot; HTTP `POST /v1/accounts`, `GET /v1/accounts/{id}`, `GET /v1/accounts/{id}/entries`, `POST /v1/transfers`; ledgerd now requires `DATABASE_URL`.
- Rowlock path: locks both accounts `FOR UPDATE` in ascending UUID order, inserts the transfer `ON CONFLICT DO NOTHING` *before* the balance check (an existing ID wins over insufficient_funds; racing same-ID creates resolve to one row), checks I3 and int64 overflow, then writes counters, `post_debit`/`post_credit` entries and a `NULL → posted` transition in one tx. Commit/DB failures are `internal`, indeterminate.
- Decisions: account IDs are server-generated; `exists_with_different_fields` is 409 definite (added to DESIGN §10), same-ID replay is 200 vs 201 on create; rejected transfers store nothing so the ID stays free; I2 formula is `posted = Σpost_*`, `pending = Σpending_* − Σrelease_*` so M2 posting writes `release_* + post_*`; available excludes incoming pending; entries pagination is `?after=<seq>&limit=` (≤1000) with `next_cursor`; unknown routes/methods return the JSON error body.
- Tests share the migrated DB via `internal/testdb` (one 16-conn pool per test binary); checker-detection tests corrupt data inside rolled-back RR transactions. Deps: pgx v5.13 (bumps `go` directive to 1.25), google/uuid. Fixed a pre-existing flake in `TestServeGracefulShutdown` (spare keep-alive dial left a StateNew conn that delays Shutdown 5s) by using a no-keep-alive test client.

## M2 — Two-phase transfers (2026-11-29)

- Added migration `00003_two_phase`: a timeout must come with a deadline, a partial index on the expiry of pending transfers, and a `transfers_guard` trigger that allows only a pending → posted/voided/expired status change and blocks deletes.
- `internal/ledger`: `pending: true` + `timeout_seconds` reserve funds in the pending counters. `PostPending(id, amount)` (0 = full; a partial post releases the rest) and `VoidPending(id)` share one path with expiry: lock accounts in ascending order, run a conditional `UPDATE … WHERE status = 'pending'` with a rows-affected check, write `release_*` (+ `post_*`) entries and one transition row. `ExpireDue` and `Sweeper` (clock-driven, one transaction per transfer) run in ledgerd (`SWEEPER_INTERVAL`, `SWEEPER_BATCH`). HTTP: `POST /v1/transfers/{id}/post|void`.
- Decisions (added to DESIGN §5/§7/§9): the deadline is hard (post and void need now < expires_at, expiry needs now ≥ expires_at, so a late sweeper never changes an outcome); `timeout_seconds` is required with pending, from 1 second to 30 days; post and void act in place (`pending_id` is unused, and the posted amount lives on the transition row); a repeated post or void gets `invalid_transition` (409, definite).
- I6 checks that each transfer has one creating transition, leaves pending at most once and only to a final state, and has a status that matches the end of its history; that amounts stay within the reservation and the deadline was respected; and that the journal matches the history. `invariants.Check` turns off parallel query, because concurrent checks filled the container's 64 MB `/dev/shm`. Race tests (post vs void vs sweeper with the clock crossing the deadline mid-race; 20 concurrent posts and voids) pass with `-race -count=20`.

## M3 — Idempotency layer (2026-11-29)

- Added migration `00004_idempotency`: an `idempotency_keys` table keyed on (merchant_id, key), and nullable `idem_merchant_id`/`idem_key` columns on `transfer_transitions`. Added `internal/idempotency`:
  - `Fingerprint`: canonical JSON, decoded with `UseNumber` so numbers never pass through float64.
  - `Store.Begin`: insert-or-lock in one committed transaction, which returns a replay, a `Lease`, `key_reused` or `in_progress`.
  - `Lease`: `SetRecoveryPoint`, `Complete` and `Release`, all fenced on the holder's own `locked_until`.
  - chi middleware on all four POST routes, and a clock-driven `Cleaner` (7-day retention, `IDEMPOTENCY_CLEANUP_INTERVAL`/`_BATCH`) that ledgerd runs next to the sweeper.
- Decisions (added to DESIGN §3/§7/§8):
  - `response_body` is `bytea` instead of jsonb, so replay is byte-identical.
  - Only definite responses (<500) are stored. A 5xx releases the lease, so a same-key retry runs again.
  - An empty body equals `{}`. Until auth exists, every request belongs to the merchant `default`.
  - The middleware buffers the response and stores it before the client sees it.
- I4 (ledger side): the ledger records the key from the request context on each transition. The checker reports a key that touched more than one transfer, or an error-response key whose transfer ended posted or pending. Transitions from before the key's `created_at` are ignored, which allows a key to be reused after cleanup.
- Tests:
  - 50 concurrent identical `POST /v1/transfers` give one 201 and 49 `in_progress` (passes 20/20 with `-race -count=20`), then a byte-identical replay, one transfer and one transition.
  - Also covered: key reuse → 422, a stored `insufficient_funds` is replayed rather than re-run, post/void retries replay their 200, a 500 is not stored, and a stalled lease holder is fenced off after takeover.

## M4 — Payments + mock PSP (2026-11-29)

- Added `internal/faults` (named points, `Noop`, `Seeded` deciding per seed/point/request/occurrence), `internal/psp` (client interface, HTTP client, mock PSP with charge log, idempotent charges and every §11 fault), migration `00005_payments` (`payments` with a forward-only guard trigger, `psp_events`), `internal/payments` (Pre-RPC/RPC/Post-RPC, webhook handler, recovery worker), invariant I5 via `invariants.Check(..., WithPSPCharges(log))`, and `POST /v1/payments`, `GET /v1/payments/{id}`, `POST /v1/webhooks/psp`. ledgerd starts the mock PSP in-process when `PSP_URL` is empty.
- Decisions (added to DESIGN §3/§6/§7/§8/§9/§11): the client passes both accounts; the payment ID is the PSP key; Pre-RPC sets `recovery_point = pending_created` in its own transaction; every settle path locks the payment row before account locks; decline → 402 definite, anything else unknown → 504 indeterminate with the payment left pending.
- Webhooks go through the idempotency middleware (key = PSP event ID, merchant `psp`) and are deduped on `psp_events` in the settle transaction. The recovery worker takes over free leases, re-sends the idempotent charge when the PSP has none, settles, and releases the lease without storing a response, so a same-key retry renders the result.
- Ledger gained `CreateTransferTx`/`PostPendingTx`/`VoidPendingTx` (caller's transaction) and an exported single-transfer `Expire` (replacing the test-only hook); idempotency gained `SetRecoveryPointTx`, `TakeOver` and the lease in the request context. `Recovery.ScopeToMerchant` keeps parallel tests (each with its own mock PSP) from settling each other's payments.
- Tests: one end-to-end test per PSP fault (timeout before/after charging, 500-after-success, duplicate, late and out-of-order webhooks, webhook before Post-RPC), plus decline, 20 concurrent same-key payments and crash-after-Pre-RPC recovery. Each ends with recovery, an assertion that nothing is left pending, and I1–I6.

## M5 — Outbox + events (2026-11-29)

- Added migration `00006_outbox`: `outbox` (guard trigger: only `claimed_until`/`published_at` change; unique `(aggregate_id, type)`), `consumer_dedup`, `notifications`, and a backfill of one event per already-final payment. Added `internal/outbox`: `Write` in the caller's tx, a `Relay`, `Apply` (dedup + effect in one consumer tx) and a JetStream `Consume` loop. Added `internal/notifications` (the example consumer), invariant I7, the `relay.crash`/`broker.partition` fault points, and ledgerd wiring behind `NATS_URL` (`OUTBOX_*` settings).
- Decisions (added to DESIGN §3/§6/§7):
  - The relay claims rows with `FOR UPDATE SKIP LOCKED` → `claimed_until` in a short tx, publishes with no tx open (rule 2), then marks each event right after its PubAck. A failed publish releases its claims; a crash keeps them until they run out.
  - Only final payment states emit events (`payment.succeeded`/`failed`), written in `markSettled`, the one place every settle path goes through.
  - No `Nats-Msg-Id`: delivery stays at-least-once, and consumer dedup alone makes effects exactly-once. ledgerd needs NATS reachable at start; it skips the relay when `NATS_URL` is empty.
- I7 always checks the source side (exactly one matching event per final payment, none for pending), dedup rows ⊆ outbox, and one notification per dedup row. "Everything published and applied" is checked by the caller after draining, as with I5. Tests: a relay crash between publish and mark (the stream really holds 2 copies, 1 notification), broker outage (by fault and by publisher error), concurrent relays, 20 concurrent `Apply`s, ack/nak/term in `Consume`, one event per settle path, and 10 I7 corruption cases.
- Fixed an intermittent `make test` timeout (`TestPaymentDeclined`: its HTTP client gave up after 10s). Lock sampling showed a Postgres lock-queue convoy from two M1 tests. `TRUNCATE journal_entries` (append-only test) waited up to 9s for ACCESS EXCLUSIVE behind running invariant checks, which stalled every journal read and write in every package; `ALTER TABLE accounts DROP CONSTRAINT` (I3 detection) did the same to `accounts` and then held the lock through a full check. The truncate test now checks the catalog plus the trigger function on a temp table; the I3 case shadows `accounts` with an unconstrained copy in a private schema. The I5/I7 detection subtests now run one after another, since they share rows. Lock waits over 1s fell from 163 samples (max 23s) to at most 10 (max 1.6s).

## M6 — Chaos harness (2026-12-01)

- Added `chaos/`. Each seed clones `ledgerline_chaos_template` (which `make migrate` now creates and migrates), gets its own JetStream stream, and runs ledgerd's API in-process with the mock PSP and every worker on a fake clock at 10× real time. 8 clients run 20 ops each: payments, two-phase and single-phase transfers. Client faults are retries, concurrent duplicates and key mismatches, with retries and backoff on indeterminate answers. Then the system settles, faults stop, and the harness runs I1–I7 plus the caller-side checks: nothing pending, nothing past its deadline, every event published and applied once. Reports go per seed and in total, failing seeds go to `chaos/failing_seeds.txt` and `make test` re-runs them, and `make chaos SEEDS=N` drives it all.
- Decisions (added to DESIGN §4):
  - New fault points `api.crash.pre_rpc`/`post_rpc` (in `payments.Service`) and `sweeper.delay` (`Sweeper.WithFaults`).
  - A crash returns `payments.ErrCrashed`, which the handler turns into `panic(http.ErrAbortHandler)`. The connection drops with no answer, the lease stays held until it runs out, and the workers restart.
  - `payments.Options.NewPaymentID` lets the harness derive payment IDs from (seed, merchant, key, nth), so the PSP's per-charge faults follow the seed.
  - The HTTP layer moved from `cmd/ledgerd` to `internal/httpapi`, unchanged, so the harness can run it.
- Done when: `make chaos SEEDS=500` gave 0 violations and 0 harness errors in 33m14s, with 80,000 ops, 48,002 payments (43,922 succeeded, 4,080 failed, none left pending) and all 17 fault points firing (from 1,593 relay crashes to 7,686 client retries).
- Teeth: `git apply chaos/testdata/broken-no-lease.patch` lets a live lease be taken again. `go run ./chaos/cmd/chaos -seeds 10 -record=false` then failed 8 of 10 seeds, with 48 I4 violations ("key 'default'/'c2-o2': touched 3 transfers") and 151 client-side replay/duplicate mismatches. Revert with `git apply -R`.

## M7 — Linearizability check (2026-12-01)

- Added `chaos/model.go` (a porcupine model of one account's balance with the no-overdraft rule, partitioned by account) and `chaos/history.go` (the history recorder, the linearizability clients, resolution of unanswered operations, and the check plus visualisation). The dependency is `github.com/anishathalye/porcupine` v1.3.1. Each seed now runs 4 extra clients × 40 ops (deposits, withdrawals, balance reads) on 2 accounts of their own, alongside the workload and under the same client faults. A non-linearizable history fails the seed and writes `chaos/lin-failures/seed-<n>-<account>.html` (gitignored). New `Config.Lin*` fields, `-lin-clients`/`-lin-ops` flags, `lin=<ops>/<histories>` in the seed line and a linearizability line in the summary.
- Decisions (added to DESIGN §4):
  - The check uses dedicated accounts, because recovery, webhooks and the sweeper move payment money with no client operation to record.
  - An operation spans from its first send to its definite answer. Client-fault re-sends after the answer are excluded.
  - An unanswered transfer is resolved after shutdown by its client-chosen ID: if it exists, it took effect with return = +∞; if not, it is dropped.
  - A porcupine timeout is a harness error, not a violation.
  - `call` was split into `callAt` to expose the answer time.
- Done when: `make chaos SEEDS=100` gave 0 violations and 0 harness errors in 6m23s, with 200 histories (16,000 ops) checked clean and all 17 fault points firing.
- Teeth: `git apply chaos/testdata/broken-stale-read.patch` makes every other `GET /v1/accounts/{id}` answer from a cache. `go run ./chaos/cmd/chaos -seeds 10 -record=false` then failed all 10 seeds, flagging all 20 histories as non-linearizable, with no I1–I7 or contract violation. Only this check catches stale reads. Revert with `git apply -R`.

## M8 — Hash chain + sealing (2026-12-01)

- Added migration `00007_hash_chain`. It backfills `prev_hash`/`hash` over existing entries (17s for 226k on the dev DB), makes both NOT NULL, and drops the seq sequence. It also adds a one-row `journal_head` (only moves forward) and an append-only `journal_segments`. New `ledger` code: `hashchain.go` (chained appends), `sealer.go` (`Sealer` worker, `SEAL_INTERVAL`/`SEAL_SEGMENT_SIZE`) and `verify.go` (`Verify`, behind `ledgerctl verify` and `make verify`; exit 0 intact, 1 broken, 2 error). I8 joined `invariants.Check`. Chaos gained `journal.tamper` (`chaos/tamper.go`, 10 kinds, once per seed after the clean checks; `-tamper` flag).
- Decisions (added to DESIGN §3/§4/§7, "Hash chain"):
  - Canonical entry = `int8send(seq) ‖ uuid_send(transfer_id) ‖ uuid_send(account_id) ‖ int8send(amount) ‖ kind`, and `hash = SHA-256(prev_hash ‖ entry)`. Manifests chain the previous manifest, the segment's range and its entries' hashes.
  - Appends are serialised by the `journal_head` row lock, taken last in each write transaction, so seqs are gap-free and commit in order. The head also exposes deleted or forged tail entries.
  - I8 is two independent implementations: SQL in `invariants.Check`, Go in `ledger.Verify`. Every chaos seed and every tamper case requires both to agree on the first broken seq.
  - Limit: someone who recomputes every later hash, the head and the manifests in the DB goes undetected; that needs manifests anchored outside (out of scope).
- Outside M8, to make `make test` green (with approval): `testdb.Pool` now gives each test binary a fresh clone of the migrated template. The shared DB's ever-growing journal (233k entries) had made every Check take seconds, and the suite doubled to 8 min. Stale test DBs are dropped by advisory-lock ownership. `make test` now takes about 2 min. Also, `outbox.Consume` pulls with `FetchMaxWait` instead of a client-side context deadline. That deadline could strand a just-delivered message until the 30s AckWait, which was the M7 "consumer did not drain" flake (2/8 under load before, 18/18 after).
- Done when: `make chaos SEEDS=100` gave `journal.tamper: detected 100/100` (amount 7, account 21, kind 10, hash 10, rehash 11, delete 4, delete_tail 12, reorder 11, append 10, manifest 4), with 0 violations and 0 harness errors in 5m53s. `TestTamperDetected` covers all 10 kinds × 3 seeds in sealed and unsealed regions.
- Teeth: `git apply chaos/testdata/broken-no-rehash.patch` stops both verifiers re-hashing entry contents. `go run ./chaos/cmd/chaos -seeds 10 -record=false` then failed 3 of 10 seeds: every content tamper (amount, account, kind) was missed by verify, SQL and I8, while append/delete_tail/reorder were still caught through the head and links. Revert with `git apply -R`.
