# Ledgerline

[![ci](https://github.com/tharun-0106/LegderLine/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/tharun-0106/LegderLine/actions/workflows/ci.yml?query=branch%3Amain)

Ledgerline is a double-entry ledger and payment core in Go and Postgres. It has one job: never create, lose or double-charge money, and prove it. Every balance change is a debit and a credit written in one transaction, and authorize/capture is a two-phase transfer. Payments go through idempotency keys and a mock PSP that times out, charges and then answers 500, and sends duplicate, late and out-of-order webhooks. Events leave through a transactional outbox, and the journal is hash-chained. A seeded chaos harness throws all of these faults at it at once, crashes the API and the event relay mid-request, and tampers with the journal. After every seed it checks eight invariants, plus linearizability on a set of accounts. **The last run, from a fresh clone, covered 500 seeds and 77,054 injected faults, including 3,783 API crashes and 1,670 relay crashes. It found 0 invariant violations and 0 non-linearizable histories (1,000 checked), left 0 payments pending, and detected 500 of 500 journal tampers.** On a hot account, batching writes per shard moved 8–11× more transfers per second than row locking.

> Nothing here handles real money. The PSP is a mock that misbehaves on purpose. See [Limitations](#honest-limitations).

## Failure model

Any process can crash at any line. Any network message can be lost, delayed or duplicated. The PSP can lie about timing. Postgres is trusted to keep committed transactions durable. Each row below is a fault the chaos harness injects.

| Failure | Without protection | Ledgerline's handling | Chaos fault |
| --- | --- | --- | --- |
| Client retries after a timeout | Double charge | Same idempotency key replays the stored response byte for byte | `client.retry` |
| Two identical requests at once | Both run | Lease on the key row; the second gets `409 in_progress` | `client.concurrent_dup` |
| Key reused with different params | Wrong amount | Fingerprint mismatch → `422 key_reused` | `client.key_mismatch` |
| Crash after reserving, before the PSP call | Payment stuck | Recovery worker resumes from the recovery point | `api.crash.pre_rpc` |
| Crash after the PSP charged, before recording it | Money taken, ledger unaware | Recovery re-queries the PSP with the same key; the webhook also settles | `api.crash.post_rpc` |
| PSP timeout | Unknown outcome | `indeterminate`; resolved by status query or webhook, never treated as a decline | `psp.timeout`, `psp.timeout_after_charge` |
| PSP 500 after charging | Retry double-charges | PSP is idempotent on our key; the retry gets the original charge | `psp.500_after_success` |
| Duplicate webhook | Applied twice | Dedup on the PSP event ID | `psp.webhook_dup` |
| Late / out-of-order webhook | Wrong final state | State machine only moves forward; stale events ignored | `psp.webhook_late`, `psp.webhook_out_of_order`, `psp.webhook_before_response` |
| Relay crash after publish, before marking it sent | Event sent twice | Consumer dedup on the event ID (exactly-once *effects*) | `relay.crash` |
| Broker unavailable | Events lost | Events stay in the outbox until the relay succeeds | `broker.partition` |
| Pending transfer never captured | Funds reserved forever | Expiry sweeper; deadlines are hard, so a late sweeper changes nothing | `sweeper.delay` |
| Hot account contention | Lock queue, latency spikes | Batched single writer per account shard | benchmark |
| Journal edited by hand | Silent history rewrite | Hash chain + sealed segment manifests | `journal.tamper` |

Every error carries `outcome: definite | indeterminate`. **Definite:** nothing happened; fix the input and retry with a new key. **Indeterminate:** the effect is unknown; retry with the same key. A timeout is never definite.

## Invariants

These must hold after every committed transaction and after every chaos seed. `invariants.Check` verifies all eight at the end of every integration test and every seed.

| # | Invariant |
| --- | --- |
| I1 | **Conservation:** per currency, Σ debits = Σ credits, posted and pending |
| I2 | **Balance = history:** each account's four counters equal the sum of its journal entries |
| I3 | **No overdraft** for accounts without `allow_negative` (also a DB `CHECK`) |
| I4 | **One key, one effect:** an idempotency key yields at most one transfer and one PSP charge |
| I5 | **PSP ↔ ledger 1:1:** every captured charge maps to exactly one posted transfer, and back |
| I6 | **Valid transitions only:** transfers follow the state machine; final states never change |
| I7 | **Exactly-once event effects:** each outbox event is applied once per consumer |
| I8 | **Tamper evidence:** the journal hash chain and sealed manifests verify, in SQL and in Go independently |

Full definitions are in [DESIGN §3](docs/DESIGN.md#3-invariants).

## Results

Measured on 2026-12-01 by `make up && make chaos SEEDS=500 && make bench` on a fresh clone. The machine was a laptop with an i5-11320H (8 logical CPUs) and 16 GiB RAM, on Windows, with Postgres 16 in Docker Desktop.

**Chaos** (`make chaos SEEDS=500`, 41 min; odd seeds on rowlock, even seeds on singlewriter)

| Metric | Result |
| --- | ---: |
| Seeds | 500 (250 rowlock, 250 singlewriter) |
| Invariant and contract violations (I1–I8, client checks) | **0** |
| Faults injected (17 points, every one fired) | 77,054 |
| … of which API crashes (pre-/post-PSP) / relay crashes | 1,871 / 1,912 / 1,670 |
| Client operations / HTTP requests | 80,000 / 255,019 |
| Payments succeeded / failed / left pending | 43,920 / 4,080 / **0** |
| Linearizability: histories (ops) checked, violations | 1,000 (80,000), **0** |
| Journal tampering detected (10 kinds) | **500 / 500** |

**Write paths** (`make bench`; 64 clients, 15 s measured per run, singlewriter with 2 shards)

| Hot-account skew | rowlock tx/s | singlewriter tx/s | singlewriter / rowlock | rowlock p99 | singlewriter p99 |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 0% | 120 | 934 | 7.81× | 2381.50 ms | 177.43 ms |
| 50% | 140 | 1131 | 8.06× | 4153.04 ms | 129.57 ms |
| 90% | 104 | 1153 | 11.04× | 3197.18 ms | 132.58 ms |

Every bench run ends with `invariants.Check` passing, with 0 errors. The rowlock path is slow in absolute terms, because every write transaction holds the single journal-head lock from append to commit (see [Limitations](#honest-limitations)).

Full tables, with every fault count and machine spec, are in [docs/RESULTS.md](docs/RESULTS.md). Both sections there are written by the commands below.

## Architecture

```mermaid
flowchart TB
    client["Merchant client<br/>retries with same key"]
    subgraph ledgerd["ledgerd (Go service)"]
        mw["Idempotency middleware<br/>lookup, fingerprint, lease, replay"]
        core["Ledger core<br/>double-entry, two-phase<br/>rowlock or singlewriter"]
        pay["Payment service<br/>Pre-RPC → RPC → Post-RPC"]
        workers["Background workers<br/>recovery, expiry sweeper,<br/>outbox relay, sealer"]
        wh["Webhook handler<br/>dedup on PSP event ID"]
    end
    psp["Mock PSP<br/>timeouts, 500-after-charge,<br/>duplicate/late webhooks"]
    pg[("Postgres 16<br/>accounts, transfers, journal,<br/>idempotency_keys, payments,<br/>outbox, dedup tables")]
    nats["NATS JetStream"]
    consumers["Consumers<br/>dedup per consumer"]
    subgraph verify["Verification"]
        chaos["Chaos harness<br/>seeded faults"]
        inv["Invariant checker I1–I8"]
        hist["Porcupine + ledgerctl verify"]
    end

    client -->|HTTPS + Idempotency-Key| mw
    mw --> core
    mw --> pay
    pay --> core
    pay -->|charge, same key| psp
    psp -->|webhooks| wh
    wh --> pay
    workers --> core
    ledgerd -->|one transaction per phase| pg
    pg -->|outbox relay| nats
    nats --> consumers
    verify -->|reads state| pg
```

A payment takes two database transactions with the PSP call between them, never inside one:
1. **Pre-RPC** creates the payment and a pending transfer that reserves the funds.
2. **RPC** charges the PSP with the payment's ID as its idempotency key.
3. **Post-RPC** posts the transfer on success, voids it on a decline, and leaves it pending if the outcome is unknown.

The recovery worker and the webhook settle anything left pending, through the same forward-only path, and that settling transaction writes the payment's outbox event.

### Transfer state machine

```mermaid
stateDiagram-v2
    [*] --> Posted: single-phase transfer
    [*] --> Pending: two-phase (reserve funds)
    Pending --> Posted: post (amount ≤ reserved; rest released)
    Pending --> Voided: void (funds released)
    Pending --> Expired: timeout_seconds elapsed (sweeper)
    Posted --> [*]
    Voided --> [*]
    Expired --> [*]
```

Every transition is a conditional `UPDATE … WHERE status = 'pending'`. When a post, a void and the sweeper race, exactly one wins. Both diagrams come from [docs/DESIGN.md](docs/DESIGN.md), the source of truth for the failure model, data model, API and error semantics.

## How to reproduce

Prerequisites:
- Go 1.26+ and Docker (with Compose v2).
- GNU make. On Windows, run it from Git Bash.
- Ports 55432 (Postgres), 4222 and 8222 (NATS) free.

```sh
git clone https://github.com/tharun-0106/LegderLine.git && cd LegderLine
make up && make chaos SEEDS=500 && make bench
```

- `make up` starts Postgres 16 and NATS JetStream and waits until both are healthy.
- `make chaos SEEDS=500` first applies the migrations, then runs 500 seeds, 4 at a time. Each seed gets its own fresh database and the whole fault mix.
  - It prints one line per seed and a summary, and rewrites the chaos section of `docs/RESULTS.md`.
  - It exits non-zero on any violation, and records failing seeds in `chaos/failing_seeds.txt`, which `make test` re-runs.
  - It took 41 min on the machine above. `SEEDS=20` takes about 2 min.
- `make bench` runs rowlock and singlewriter at 0/50/90% hot-account skew, 18 s each, about 3 min in all. It rewrites the bench section of `docs/RESULTS.md`.

The chaos numbers should match in kind: 0 violations, every fault point firing, every tamper detected. The exact counts differ, because a seed fixes the fault *schedule*, not goroutine and Postgres timing. The bench numbers depend on the machine, so compare the singlewriter/rowlock ratio, not absolute rates.

Other targets:

```sh
make test      # unit + integration tests with -race, run in both write modes
make lint      # golangci-lint
make run       # ledgerd on :8080 with the in-process mock PSP
make verify    # ledgerctl verify: recompute the hash chain and manifests of the local DB
make down      # stop the containers (volumes kept)
```

To run one seed: `go run ./chaos/cmd/chaos -seed 42`. To try the harness's teeth, apply one of the deliberately broken patches in `chaos/testdata/` (`git apply chaos/testdata/broken-no-lease.patch`), run `go run ./chaos/cmd/chaos -seeds 10 -record=false`, and revert the patch with `git apply -R`.

## Honest limitations

- **Mock PSP, no real money.** No PCI scope, no refunds. A capture that arrives after its hold expired is logged and flagged by I5, not refunded.
- **One merchant, no auth.** Every request belongs to the merchant `default`.
- **Determinism is partial.** A seed fixes which fault fires, where and on which request. It does not fix goroutine scheduling or Postgres timing, so a seed reproduces the same faults, not a bit-identical execution.
- **Crashes are approximated.** Go cannot kill a goroutine. An "API crash" aborts that request at the injection point, drops the connection and restarts the workers, while other in-flight requests still finish. Postgres itself is never crashed: committed transactions are trusted to be durable.
- **The hash chain is tamper-evident, not tamper-proof.** Someone with write access who recomputes every later hash, the head and the manifests goes undetected. Catching that needs the manifests anchored outside the database.
- **The journal head serialises commits.** Every write transaction appends under the single `journal_head` row lock until it commits. Commits are serialised ledger-wide, so the row-locking path is capped at 104–140 tx/s in the run above, whatever the account contention. It is also why more singlewriter shards don't help.
- **The benchmarks are narrow.** The bench calls `ledger.CreateTransfer` in-process, without HTTP or idempotency, against Postgres in Docker Desktop on a laptop. It isolates the write path. It is not an end-to-end capacity number.
- **Linearizability covers dedicated accounts only.** Payment accounts are moved by recovery, webhooks and the sweeper with no client operation to record, so the porcupine check runs on separate accounts.
- **Out of scope:** multi-region, a UI, and exactly-once *delivery*. Delivery is at-least-once; dedup makes the effects exactly-once.

## API

Amounts are integers in minor units (paise); decimals, exponents and strings are rejected.

```sh
# Money enters through an account allowed to go negative.
curl -X POST localhost:8080/v1/accounts -H 'Idempotency-Key: acct-source-1' \
  -d '{"currency":"INR","normal_balance":"credit","allow_negative":true}'
curl -X POST localhost:8080/v1/accounts -H 'Idempotency-Key: acct-wallet-1' \
  -d '{"currency":"INR","normal_balance":"credit"}'

# Transfer 500.00 INR. The client chooses the ID; retrying it is safe.
curl -X POST localhost:8080/v1/transfers -H 'Idempotency-Key: transfer-1' -d '{
  "id": "6f1c9a52-3e0b-4d8e-9a57-0d2c1f3b8e11",
  "debit_account": "<source id>", "credit_account": "<wallet id>",
  "amount": 50000, "currency": "INR"}'

curl localhost:8080/v1/accounts/<wallet id>
# {"id":"…","balances":{"posted":50000,"pending":0,"available":50000},"credits_posted":50000,…}

# Pay 120.00 INR from the wallet to a merchant account. 201 = succeeded,
# 402 = declined (hold released), 504 = outcome unknown (retry with the same key).
curl -X POST localhost:8080/v1/payments -H 'Idempotency-Key: order-42' -d '{
  "amount": 12000, "currency": "INR",
  "debit_account": "<wallet id>", "credit_account": "<merchant id>"}'
```

| Method and path | Does |
| --- | --- |
| `POST /v1/accounts` | Create an account (ID generated by the server) |
| `GET /v1/accounts/{id}` | Counters and posted / pending / available balances |
| `POST /v1/transfers` | Create a transfer, posted or pending (`pending: true`, `timeout_seconds`); `201`, or `200` for a repeated ID |
| `POST /v1/transfers/{id}/post` | Capture a pending transfer, optionally `{"amount": n}` for a partial post |
| `POST /v1/transfers/{id}/void` | Release a pending transfer |
| `GET /v1/accounts/{id}/entries` | Journal entries, paginated with `?after=<next_cursor>&limit=` (max 1000) |
| `POST /v1/payments` | Reserve, charge the PSP, then post or void |
| `GET /v1/payments/{id}` | Payment status (`pending`, `succeeded`, `failed`) |
| `POST /v1/webhooks/psp` | PSP webhook receiver (deduped on the PSP event ID) |
| `GET /healthz` | Liveness |

Every `POST` requires an `Idempotency-Key` header of 1–255 visible ASCII characters; without one, the request gets `400`.
- A retry with the same key and request gets the stored response byte for byte.
- A retry while the first is still running gets `409 in_progress`, which is indeterminate.
- The same key with a different request gets `422 key_reused`.
- `5xx` results are not stored, so a retry runs again.

Keys are kept for 7 days. The full error table is in [DESIGN §10](docs/DESIGN.md#10-error-semantics).

## Configuration

`ledgerd` reads its configuration from the environment. The Makefile sets `DATABASE_URL` and `NATS_URL` for the compose services.

| Variable | Default | Purpose |
| --- | --- | --- |
| `DATABASE_URL` | required | Postgres connection string |
| `LEDGERD_ADDR`, `LOG_LEVEL`, `SHUTDOWN_TIMEOUT` | `:8080`, `info`, `10s` | HTTP server |
| `LEDGER_WRITE_MODE` | `rowlock` | `rowlock` or `singlewriter` (batched per account shard) |
| `LEDGER_SHARDS`, `LEDGER_BATCH_SIZE` | `2`, `100` | singlewriter shards and the most transfers per batch |
| `PSP_URL`, `PSP_TIMEOUT` | empty (start the mock), `5s` | PSP endpoint and per-call timeout |
| `PAYMENT_HOLD_TIMEOUT` | `24h` | How long a payment's hold reserves funds |
| `SEAL_INTERVAL`, `SEAL_SEGMENT_SIZE` | `10s`, `1000` | Sealer pacing and entries per sealed segment |
| `SWEEPER_*`, `IDEMPOTENCY_CLEANUP_*`, `RECOVERY_*` | see `cmd/ledgerd/config.go` | Background worker intervals and batch sizes |
| `NATS_URL` | empty (no relay or consumer) | NATS with JetStream; without it, events wait in the outbox |
| `OUTBOX_STREAM`, `OUTBOX_SUBJECT_PREFIX` | `LEDGERLINE_EVENTS`, `ledgerline.events` | Where events are published |
| `OUTBOX_RELAY_INTERVAL`, `OUTBOX_RELAY_BATCH`, `OUTBOX_CLAIM_TIMEOUT` | `1s`, `100`, `30s` | Relay pacing; a crashed relay's events are republished after the claim timeout |

## Layout

```
cmd/ledgerd/            HTTP service
cmd/ledgerctl/          operator CLI: `ledgerctl verify` (hash chain + sealed segments)
internal/ledger/        accounts, transfers, journal + hash chain, sealer, verify, rowlock and singlewriter write paths
internal/idempotency/   key store, lease, middleware, cleanup
internal/httpapi/       router, handlers, error → HTTP mapping
internal/payments/      payment service, webhook handler, recovery worker
internal/psp/           PSP client interface, HTTP client, mock PSP with faults
internal/outbox/        outbox writer, JetStream relay, consumer dedup helper
internal/notifications/ example outbox consumer
internal/invariants/    Check(ctx, db): I1–I8
internal/faults/        named injection points; Noop and seeded injectors
internal/clock/         Clock interface, real and fake
chaos/                  chaos harness: seeded faults, crashes, porcupine linearizability, journal tampering
bench/                  write-path benchmark (rowlock vs singlewriter, hot-account skew)
migrations/             goose SQL migrations
docs/                   DESIGN.md (source of truth), ROADMAP.md, RESULTS.md, CHANGELOG.md, blog.md
```

The story of building and breaking it is in [docs/blog.md](docs/blog.md).
