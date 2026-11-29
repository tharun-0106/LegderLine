# Ledgerline

[![ci](https://github.com/tharun-0106/LegderLine/actions/workflows/ci.yml/badge.svg)](https://github.com/tharun-0106/LegderLine/actions/workflows/ci.yml)

Ledgerline is a double-entry ledger and payment core written in Go on Postgres. Its one job is to never create, lose or double-charge money, and to prove it: every change is checked against explicit invariants, and injected faults (PSP timeouts, 500-after-charge, duplicate and late webhooks, relay crashes, broker outages) show the invariants survive. A seeded chaos harness that combines them comes next.

> **Status: work in progress.** M0–M5 are done: the ledger core, two-phase transfers, idempotency keys, payments against a mock PSP, and the transactional outbox. Next are the chaos harness, linearizability checks, the hash chain and benchmarks; see [docs/ROADMAP.md](docs/ROADMAP.md). Nothing here handles real money.

## What works today

- **Accounts** with four counters (`debits_pending`, `debits_posted`, `credits_pending`, `credits_posted`) and derived posted / pending / available balances, credit- or debit-normal.
- **Single-phase transfers** on a row-locking write path: both accounts are locked `FOR UPDATE` in ascending ID order (no deadlocks), the no-overdraft check and the writes happen in one transaction, and the journal is written in the same transaction as the counters.
- **Client-chosen transfer IDs:** re-sending the same ID with the same fields returns the original transfer (`200`); the same ID with different fields is rejected (`409 exists_with_different_fields`).
- **Two-phase transfers:** `pending: true` with `timeout_seconds` reserves funds. Post (in full or in part) or void it before its deadline; after that, a sweeper expires it. Transitions are conditional updates, so when a post, a void and the sweeper race, exactly one wins.
- **Append-only journal**, enforced by a database trigger. Corrections will be reversing transfers.
- **Idempotency keys** on every `POST`: a lease on the key, a byte-exact replay of the stored response, `409 in_progress` and `422 key_reused`.
- **Payments** follow Pre-RPC → RPC → Post-RPC, with no DB transaction held across the PSP call. A decline voids the hold. A timeout is indeterminate and leaves the payment pending, to be settled by a same-key retry, the PSP webhook (deduped on the event ID) or the recovery worker.
- **Mock PSP** with injectable faults. `ledgerd` starts it in-process when `PSP_URL` is empty.
- **Transactional outbox:** a payment's `payment.succeeded` / `payment.failed` event is written in the same transaction that settles it. A relay publishes it to NATS JetStream without holding a transaction open, and the example `notifications` consumer applies each event once through a dedup table. Delivery is at-least-once; the effects are exactly-once.
- **Errors that say whether it is safe to retry:** every error body carries `outcome: definite | indeterminate`.
- **Invariant checker** (`internal/invariants`) for I1–I7, run at the end of every integration test.

## Invariants

| # | Invariant | Status |
| --- | --- | --- |
| I1 | Conservation: per currency, Σ debits = Σ credits (posted and pending) | ✅ checked |
| I2 | Balance = history: each account's counters equal the sum of its journal entries | ✅ checked |
| I3 | No overdraft for accounts without `allow_negative` (also a DB `CHECK`) | ✅ checked |
| I4 | One idempotency key, at most one transfer and one PSP charge | ✅ checked |
| I5 | PSP charges ↔ posted transfers, 1:1 | ✅ checked |
| I6 | Transfers follow the state machine; final states never change | ✅ checked |
| I7 | Each outbox event applied once per consumer; every final payment emits exactly one event | ✅ checked |
| I8 | Journal hash chain and sealed segments verify | M8 |

Full definitions, the failure model and the state machine are in [docs/DESIGN.md](docs/DESIGN.md).

## Quick start

Prerequisites: Go 1.25+, Docker, GNU make (on Windows, run `make` from Git Bash).

```sh
make up        # Postgres 16 (host port 55432) + NATS JetStream
make migrate   # apply migrations with goose
make test      # unit + integration tests with -race
make lint      # golangci-lint
make run       # start ledgerd on :8080 with the in-process mock PSP
```

`ledgerd` is configured from the environment. The Makefile sets `DATABASE_URL` and `NATS_URL` for the compose services.

| Variable | Default | Purpose |
| --- | --- | --- |
| `DATABASE_URL` | required | Postgres connection string |
| `LEDGERD_ADDR`, `LOG_LEVEL`, `SHUTDOWN_TIMEOUT` | `:8080`, `info`, `10s` | HTTP server |
| `PSP_URL`, `PSP_TIMEOUT` | empty (start mock), `5s` | PSP endpoint and per-call timeout |
| `PAYMENT_HOLD_TIMEOUT` | `24h` | How long a payment's hold reserves funds |
| `SWEEPER_*`, `IDEMPOTENCY_CLEANUP_*`, `RECOVERY_*` | see `cmd/ledgerd/config.go` | Background worker intervals and batch sizes |
| `NATS_URL` | empty (no relay or consumer) | NATS with JetStream; when empty, events wait in the outbox |
| `OUTBOX_STREAM`, `OUTBOX_SUBJECT_PREFIX` | `LEDGERLINE_EVENTS`, `ledgerline.events` | Where events are published (`<prefix>.payment.succeeded`) |
| `OUTBOX_RELAY_INTERVAL`, `OUTBOX_RELAY_BATCH`, `OUTBOX_CLAIM_TIMEOUT` | `1s`, `100`, `30s` | Relay pacing; a crashed relay's events are republished after the claim timeout |

## API

Amounts are integers in minor units (paise); decimals, exponents and strings are rejected.

```sh
# Accounts: money enters through an account allowed to go negative.
# Every POST needs an Idempotency-Key: a retry with the same key replays the
# first response byte for byte.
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

curl 'localhost:8080/v1/accounts/<wallet id>/entries?limit=100'
# {"entries":[{"seq":…,"kind":"post_credit","amount":50000,…}],"next_cursor":null}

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

Errors look like `{"error":"insufficient_funds","message":"…","outcome":"definite"}`. **Definite:** nothing happened; fix the input and retry with a new ID. **Indeterminate** (`500 internal`, timeouts): the effect is unknown; retry with the same ID. The full table is in [DESIGN §10](docs/DESIGN.md#10-error-semantics).

Every `POST` requires an `Idempotency-Key` header: 1–255 visible ASCII characters, and a missing key gets `400`.
- A retry with the same key and request gets the stored response byte for byte.
- A retry while the first request is still running gets `409 in_progress`. That error is indeterminate: retry later with the same key.
- The same key with a different request gets `422 key_reused`.
- Indeterminate failures (`5xx`) are not stored, so the retry runs again.

Keys are kept for 7 days ([DESIGN §8](docs/DESIGN.md#8-idempotency-protocol)).

## Layout

```
cmd/ledgerd/          HTTP service
cmd/ledgerctl/        operator CLI (verify arrives in M8)
internal/ledger/      accounts, transfers (single- and two-phase), journal, sweeper, domain errors
internal/idempotency/ key store, lease, middleware, cleanup
internal/payments/    payment service, webhook handler, recovery worker
internal/psp/         PSP client interface, HTTP client, mock PSP with faults
internal/faults/      named injection points; Noop and seeded injectors
internal/outbox/      outbox writer, JetStream relay, consumer dedup helper
internal/notifications/ example outbox consumer
internal/invariants/  Check(ctx, db): I1–I7
internal/clock/       Clock interface, real and fake
internal/testdb/      shared Postgres pool for integration tests
internal/testnats/    per-test JetStream streams for integration tests
migrations/           goose SQL migrations
docs/                 DESIGN.md (source of truth), ROADMAP.md, CHANGELOG.md
```

`chaos/` and `bench/` are still stubs. The later milestones fill them in.
