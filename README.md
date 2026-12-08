# Ledgerline

[![ci](https://github.com/tharun-0106/LegderLine/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/tharun-0106/LegderLine/actions/workflows/ci.yml?query=branch%3Amain)

A double-entry ledger and payment core in Go and Postgres that never creates, loses or double-charges money, and proves it with seeded fault injection and automatic invariant checks.

**Last run, from a fresh clone:** 500 chaos seeds, 77,054 injected faults (including 3,783 API crashes and 1,670 relay crashes), **0 invariant violations**, 0 non-linearizable histories out of 1,000, 0 payments left pending, and 500 of 500 journal tampers detected. On a hot account, batched writes moved **7.8–11× more transfers per second** than row locking.

> Nothing here handles real money. The PSP is a mock that misbehaves on purpose.

**Stack:** Go, Postgres 16 (pgx, no ORM), chi, NATS JetStream, goose migrations, porcupine for linearizability, GitHub Actions CI.

## How it stays correct

- **Double-entry, two-phase.** Every balance change is a debit and a credit in one transaction. Authorize/capture is a pending transfer that is then posted, voided or expired.
- **Idempotency keys** on every `POST`. A retry replays the stored response byte for byte, a concurrent duplicate gets `409`, and a reused key with a different body gets `422`.
- **No transaction across a network call.** A payment reserves funds (tx 1), calls the PSP, then settles (tx 2). A recovery worker and PSP webhooks settle anything left pending.
- **Definite vs indeterminate errors.** Every error says whether its outcome is known. A timeout is never definite.
- **Transactional outbox.** Events go out at least once; consumer dedup makes their effects exactly-once.
- **Hash-chained journal.** It is append-only and sealed into segments, and two independent verifiers (SQL and Go) check it.

After every integration test and every chaos seed, `invariants.Check` verifies eight invariants:

| # | Invariant |
| --- | --- |
| I1 | Conservation: per currency, Σ debits = Σ credits |
| I2 | Each account's balance equals the sum of its journal entries |
| I3 | No overdraft unless an account allows it |
| I4 | One idempotency key yields at most one transfer and one PSP charge |
| I5 | PSP charges and posted transfers match 1:1 |
| I6 | Transfers only follow the state machine; final states never change |
| I7 | Each event is applied exactly once per consumer |
| I8 | The journal hash chain and sealed manifests verify |

The full failure model, data model and error table are in [docs/DESIGN.md](docs/DESIGN.md).

## What it survives

Each row is a fault the chaos harness injects.

| Failure | Without protection | Ledgerline's handling |
| --- | --- | --- |
| Client retries after a timeout | Double charge | Same key replays the stored response |
| Two identical requests at once | Both run | Lease on the key row; the second gets `409 in_progress` |
| Crash after the PSP charged, before recording it | Money taken, ledger unaware | Recovery worker re-queries the PSP with the same key; the webhook also settles |
| PSP timeout | Unknown outcome | `indeterminate`; settled later, never treated as a decline |
| PSP answers 500 after charging | Retry charges twice | PSP is idempotent on the payment ID; the retry gets the original charge |
| Duplicate, late or out-of-order webhook | Applied twice, or wrong final state | Dedup on the PSP event ID; states only move forward |
| Relay crash after publishing an event | Event applied twice | Consumer dedup on the event ID |
| Pending transfer never captured | Funds reserved forever | Expiry sweeper with hard deadlines |
| Journal edited by hand | History silently rewritten | Hash chain + sealed segment manifests |

## A payment, end to end

1. The idempotency middleware fingerprints the request and leases the key, or replays a stored response.
2. **Pre-RPC (tx 1):** create the payment and a pending transfer that reserves the funds, and save a recovery point.
3. **RPC (no transaction open):** charge the PSP, using the payment ID as its idempotency key.
4. **Post-RPC (tx 2):** captured → post the transfer (`201`); declined → void it (`402`); unknown → leave it pending (`504`, retry with the same key).
5. The webhook, the recovery worker or a same-key retry settles anything left pending, through the same conditional `UPDATE … WHERE status = 'pending'`, and that transaction writes the payment's outbox event.

## Chaos harness

- Each seed gets a fresh database and JetStream stream, and runs the API, workers and mock PSP in-process on a fake clock 10× faster than real time.
- The seed fixes the fault schedule across 17 fault points: client retries and duplicates, API crashes before and after the PSP call, PSP timeouts and bad webhooks, relay crashes, broker outages and sweeper delays.
- After the workload, faults stop and the system settles. Then the harness checks I1–I8, that nothing is left pending, and porcupine linearizability on client histories.
- Finally it tampers with the journal in one of 10 ways, and both verifiers must report the exact first broken entry.
- Odd seeds run the rowlock write path and even seeds singlewriter. Failing seeds are saved and re-run by `make test`.

The checks have teeth. Each deliberately broken patch in `chaos/testdata/` makes chaos fail:

| Patch | Result on 10 seeds |
| --- | --- |
| `broken-no-lease.patch` (idempotency lease ignored) | 8 failed; 48 I4 violations |
| `broken-stale-read.patch` (balance reads from a cache) | 10 failed; caught only by linearizability |
| `broken-no-rehash.patch` (verifier skips entry contents) | 3 failed; content edits missed, other tampers still caught |

## Architecture

```mermaid
flowchart TB
    client["Merchant client<br/>retries with same key"]
    subgraph ledgerd["ledgerd (Go service)"]
        mw["Idempotency middleware"]
        core["Ledger core<br/>rowlock or singlewriter"]
        pay["Payment service<br/>Pre-RPC → RPC → Post-RPC"]
        workers["Workers: recovery, sweeper,<br/>outbox relay, sealer"]
        wh["Webhook handler"]
    end
    psp["Mock PSP<br/>faulty on purpose"]
    pg[("Postgres 16")]
    nats["NATS JetStream"]
    consumers["Consumers<br/>dedup per consumer"]

    client -->|Idempotency-Key| mw
    mw --> core
    mw --> pay
    pay --> core
    pay -->|charge, same key| psp
    psp -->|webhooks| wh
    wh --> pay
    workers --> core
    ledgerd --> pg
    pg -->|outbox relay| nats
    nats --> consumers
```

## Results

Measured on 2026-12-01 on a laptop (i5-11320H, 16 GiB, Postgres 16 in Docker Desktop).

| Hot-account skew | rowlock tx/s | singlewriter tx/s | Ratio | rowlock p99 | singlewriter p99 |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 0% | 120 | 934 | 7.81× | 2381.50 ms | 177.43 ms |
| 50% | 140 | 1131 | 8.06× | 4153.04 ms | 129.57 ms |
| 90% | 104 | 1153 | 11.04× | 3197.18 ms | 132.58 ms |

Full chaos and benchmark tables are in [docs/RESULTS.md](docs/RESULTS.md).

## Run it

You need Go 1.26+, Docker with Compose v2, and GNU make (on Windows, run it from Git Bash). Ports 55432, 4222 and 8222 must be free.

```sh
git clone https://github.com/tharun-0106/LegderLine.git && cd LegderLine
make up && make chaos SEEDS=500 && make bench
```

`SEEDS=20` takes about 2 minutes. Other targets: `make test`, `make lint`, `make run` (ledgerd on :8080), `make verify`, `make down`.

## API

Amounts are integers in minor units (paise). Every `POST` requires an `Idempotency-Key` header.

| Method and path | Does |
| --- | --- |
| `POST /v1/accounts` | Create an account |
| `GET /v1/accounts/{id}` | Balances: posted, pending, available |
| `GET /v1/accounts/{id}/entries` | Journal entries, paginated |
| `POST /v1/transfers` | Create a transfer, posted or pending |
| `POST /v1/transfers/{id}/post` | Capture a pending transfer (fully or partly) |
| `POST /v1/transfers/{id}/void` | Release a pending transfer |
| `POST /v1/payments` | Reserve, charge the PSP, then post or void |
| `GET /v1/payments/{id}` | Payment status |
| `POST /v1/webhooks/psp` | PSP webhook receiver |
| `GET /healthz` | Liveness |

Errors look like `{"error": "...", "message": "...", "outcome": "definite" | "indeterminate"}`. After a definite error, fix the input and retry with a new key. After an indeterminate one, retry with the same key.

## Layout

```
cmd/ledgerd/          HTTP service
cmd/ledgerctl/        ledgerctl verify: offline hash-chain check
internal/ledger/      accounts, transfers, journal, hash chain, rowlock and singlewriter
internal/idempotency/ key store, lease, middleware
internal/payments/    payment service, webhook handler, recovery worker
internal/outbox/      outbox writer, relay, consumer dedup
internal/invariants/  Check(ctx, db): I1–I8
chaos/                chaos harness
bench/                write-path benchmark
migrations/           goose SQL migrations
```

More detail in [docs/DESIGN.md](docs/DESIGN.md). The story of building and breaking it is in [docs/blog.md](docs/blog.md).
