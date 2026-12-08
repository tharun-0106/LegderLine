# Ledgerline

[![ci](https://github.com/tharun-0106/LegderLine/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/tharun-0106/LegderLine/actions/workflows/ci.yml?query=branch%3Amain)

A double-entry ledger and payment core in Go and Postgres that never creates, loses or double-charges money, and proves it with seeded fault injection and automatic invariant checks.

**Last run, from a fresh clone:** 500 chaos seeds, 77,054 injected faults (including 3,783 API crashes and 1,670 relay crashes), **0 invariant violations**, 0 non-linearizable histories out of 1,000, 0 payments left pending, and 500 of 500 journal tampers detected. On a hot account, batched writes moved **7.8–11× more transfers per second** than row locking.

> Nothing here handles real money. The PSP is a mock that misbehaves on purpose. See [Limitations](#limitations).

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

## Limitations

- The PSP is a mock, there is one merchant and no auth, and there are no refunds.
- A seed fixes the fault schedule, not goroutine or Postgres timing. A crash aborts one request, not the whole process, and Postgres is never crashed.
- The hash chain is tamper-evident, not tamper-proof.
- The single `journal_head` lock serialises commits, which caps the row-locking path.
- The benchmarks run in-process on a laptop: compare the ratios, not the absolute rates.

More detail in [docs/DESIGN.md](docs/DESIGN.md). The story of building and breaking it is in [docs/blog.md](docs/blog.md).
