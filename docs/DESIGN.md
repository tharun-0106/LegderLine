# Ledgerline — Design

Ledgerline is a double-entry ledger and payment core in Go and Postgres. It guarantees that money is never created, lost or charged twice, and proves it with seeded fault injection and automatic invariant checks.

## 1. Goals and non-goals

**Goals**
- Correct balances under heavy concurrency, including one hot merchant account taking most writes.
- Exactly-once *effects* for payments despite client retries, PSP timeouts and duplicate webhooks.
- Authorize/capture modelled as two-phase transfers: pending → posted | voided | expired.
- A tamper-evident journal that a verifier can check offline.
- Published evidence: chaos runs with zero invariant violations, plus throughput and p99 latency benchmarks.

**Non-goals**
- Real money, real PSPs, PCI compliance. The PSP is a mock that misbehaves on purpose.
- Multi-region replication, a UI, user auth beyond one API key per merchant.
- Exactly-once *delivery*. Delivery is at-least-once; dedup makes effects exactly-once.

## 2. Principles taken from prior art

| Source | Principle used here |
| --- | --- |
| Stripe, idempotency keys | Client key per logical operation; first result (including errors) stored and replayed; retry with backoff + jitter; a 500/timeout means "unknown", not "failed". |
| Brandur Leach, Stripe-like keys in Postgres | Request split into atomic phases separated by recovery points; external calls between phases. |
| Airbnb Orpheus | Pre-RPC / RPC / Post-RPC; never a DB transaction across a network call; row-lock lease for concurrent duplicates; retryable vs non-retryable errors; read from primary. |
| Modern Treasury | Debits = credits per transaction; posted entries immutable, fixes are reversals; posted / pending / available balances; version per account. |
| TigerBeetle | Four counters per account; two-phase pending/post/void with timeout; limits enforced in the write path; client-chosen idempotent IDs; batching beats locking on hot accounts; seeded deterministic fault testing. |
| Jepsen on TigerBeetle | Distinguish definite from indefinite errors. |

## 3. Invariants

Must hold after every committed transaction and after every chaos run. One violation fails the run.

| # | Invariant | Enforced by | Checked by |
| --- | --- | --- | --- |
| I1 | **Conservation:** per currency, Σ debits_posted = Σ credits_posted and Σ debits_pending = Σ credits_pending across all accounts. | Every transfer writes one debit and one credit of the same amount in one transaction. | `invariants.Check` sums counters. |
| I2 | **Balance = history:** each account's four counters equal the sum of its journal entries. | Counters and journal written in the same transaction. | Recompute counters from journal. |
| I3 | **No overdraft:** for accounts without `allow_negative`, credits_posted − debits_posted − debits_pending ≥ 0 (credit-normal accounts; mirrored for debit-normal). | Check and write in the same transaction under lock / in the single writer; DB `CHECK`. | Checker + constraint. |
| I4 | **One key, one effect:** an idempotency key yields at most one transfer and at most one PSP charge. | Unique (merchant_id, key); lease before PSP call. | Join keys, transfer transitions (which record the causing key), PSP mock log. |
| I5 | **PSP ↔ ledger 1:1:** every charge the mock PSP reports captured maps to exactly one posted transfer, and the reverse. | Post-RPC and webhook handler converge idempotently on the same final state. | Diff PSP mock log vs posted transfers. |
| I6 | **Valid transitions only:** transfers follow the state machine; final states never change. | Conditional updates; posted rows immutable. | Scan transition history. |
| I7 | **Exactly-once event effects:** each outbox event is applied once per consumer. | Outbox in same transaction as the change; consumer dedup table. | Compare outbox IDs with dedup tables. |
| I8 | **Tamper evidence:** journal hash chain and sealed segment manifests verify end to end. | hash = SHA-256(prev_hash ‖ canonical entry); sealed manifests. | `ledgerctl verify`. |

All amounts are `int64` minor units. A transfer has one currency; both accounts share it.

## 4. Failure model

Any process can crash at any line. Any network message can be lost, delayed or duplicated. The PSP can lie about timing. Postgres is trusted to keep committed transactions durable. Malicious actors are out of scope, except journal tampering, which the hash chain detects.

| Failure | Without protection | Ledgerline's handling | Chaos fault |
| --- | --- | --- | --- |
| Client retries after timeout | Double charge | Same key replays stored response | `client.retry` |
| Two identical requests at once | Both run | Lease on key row; second gets `409 in_progress` | `client.concurrent_dup` |
| Key reused with different params | Wrong amount | Fingerprint mismatch → `422 key_reused` | `client.key_mismatch` |
| Crash after Pre-RPC, before PSP call | Payment stuck | Recovery worker resumes from recovery point | `api.crash.pre_rpc` |
| Crash after PSP charged, before Post-RPC | Money taken, ledger unaware | Recovery worker re-queries PSP with same key; webhook also settles | `api.crash.post_rpc` |
| PSP timeout | Unknown outcome | `indeterminate`; resolved by status query or webhook | `psp.timeout` |
| PSP 500 after charging | Retry double-charges | PSP idempotent on our key; retry returns original charge | `psp.500_after_success` |
| Duplicate webhook | Applied twice | Dedup on PSP event ID | `psp.webhook_dup` |
| Late / out-of-order webhook | Wrong final state | State machine only moves forward; stale events ignored | `psp.webhook_late` |
| Relay crash after publish, before mark sent | Event sent twice | Consumer dedup on event ID | `relay.crash` |
| Broker unavailable | Events lost | Events stay in outbox until relay succeeds | `broker.partition` |
| Pending never captured | Funds reserved forever | Expiry sweeper after `timeout_seconds` | `sweeper.delay` |
| Hot account contention | Lock queue, latency spikes | Batched single writer per account shard | benchmark |
| Journal edited by hand | Silent history rewrite | Hash chain + sealed manifests | `journal.tamper` |

**Determinism, honestly stated:** a seed fixes the fault *schedule* (which fault, at which injection point, on which request). Goroutine scheduling and Postgres timing are not simulated, so a seed reproduces the same faults, not a bit-identical execution. Any failing seed is saved and re-run as a regression test.

## 5. Transfer state machine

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

- Transitions are `UPDATE transfers SET status = $new WHERE id = $id AND status = 'pending'`; 0 rows affected means another actor won.
- Post/void/expire each create a new journal record of the counter changes (pending → posted, or pending released). Nothing is updated in place in the journal.
- Card mapping: authorize = pending, capture = post, authorization reversal = void.
- **The deadline is hard.** A pending transfer requires `timeout_seconds` in 1..2,592,000 (30 days) and gets `expires_at = created_at + timeout_seconds`. Post and void succeed only while `now < expires_at`. Expiry succeeds only once `now ≥ expires_at`. Both conditions sit in the conditional `UPDATE`. A late post or void gets `invalid_transition`, so a delayed sweeper only holds funds longer and never changes an outcome.
- **Post and void act in place.** They change the pending transfer's `status` and do not create a separate transfer. The new journal entries carry the pending transfer's ID: `release_*` for the reserved amount, plus `post_*` for the posted amount on a post. The posted amount is recorded on the `pending → posted` transition row. A repeated post or void, or one that loses a race, gets `invalid_transition` (409, definite). Retries are made safe by the idempotency layer (§8), not by the ledger.

## 6. Architecture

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

**A payment, end to end**
1. Client sends `POST /v1/payments` with `Idempotency-Key`. Middleware takes a lease or replays the stored response.
2. **Pre-RPC (tx 1):** create payment + pending transfer (reserves funds); `recovery_point = pending_created`.
3. **RPC (no tx):** charge mock PSP with the same key.
4. **Post-RPC (tx 2):** success → post transfer; definite decline → void; indeterminate → leave pending for recovery. Write outbox event, store response, release lease.
5. Timeouts are settled later by webhook or recovery worker; webhook dedup makes both paths safe together.
6. Outbox relay publishes to NATS; each consumer applies an event once via its dedup table.

### Write paths (hot-account experiment)

- **rowlock:** `SELECT ... FOR UPDATE` on both accounts (locked in ascending ID order to avoid deadlocks), check, write, commit.
- **singlewriter:** accounts are hashed into N shards; each shard has one goroutine that drains a channel of transfer requests, applies up to B per DB transaction, and replies to each caller. Cross-shard transfers lock shards in ascending order. Selected via config `LEDGER_WRITE_MODE`.

## 7. Data model (Postgres 16)

| Table | Purpose | Columns |
| --- | --- | --- |
| `accounts` | Account + derived counters | `id uuid pk`, `currency char(3)`, `normal_balance text` (debit/credit), `allow_negative bool`, `debits_pending`, `debits_posted`, `credits_pending`, `credits_posted` (bigint ≥ 0), `version bigint`, `created_at` |
| `transfers` | One row per transfer. Only `status` changes, and only from pending; a `transfers_guard` trigger enforces this. `amount` is the reserved amount for two-phase transfers. | `id uuid pk` (client-chosen), `debit_account`, `credit_account`, `amount bigint > 0`, `currency`, `status`, `pending_id uuid null` (unused: post and void act in place, §5), `timeout_seconds int null`, `expires_at` (both set exactly for two-phase), `created_at` |
| `transfer_transitions` | History of state changes (for I6) | `transfer_id`, `from_status` (NULL when created), `to_status`, `amount` (posted amount for `→ posted`, reserved amount otherwise), `at`, `idem_merchant_id`, `idem_key` (the idempotency key of the request that caused it; NULL for the sweeper; for I4) |
| `journal_entries` | Append-only | `seq bigserial pk`, `transfer_id`, `account_id`, `kind` (pending_debit, pending_credit, post_debit, post_credit, release_debit, release_credit), `amount`, `prev_hash bytea`, `hash bytea` |
| `journal_segments` | Sealed ranges | `segment_no`, `first_seq`, `last_seq`, `manifest_hash`, `sealed_at` |
| `idempotency_keys` | One row per (merchant, key) | `merchant_id`, `key`, `request_hash`, `recovery_point`, `locked_until`, `response_code`, `response_body bytea` (exact bytes; jsonb would reorder keys), `created_at`; unique (merchant_id, key) |
| `payments` | Business object | `id`, `merchant_id`, `amount`, `currency`, `status`, `psp_charge_id`, `pending_transfer_id`, `created_at`, `updated_at` |
| `outbox` | Events in same tx as change | `id uuid pk`, `aggregate_id`, `type`, `payload jsonb`, `created_at`, `published_at null` |
| `consumer_dedup` | Applied events per consumer | `consumer`, `event_id`, `applied_at`; pk (consumer, event_id) |
| `psp_events` | Webhook dedup | `psp_event_id pk`, `payment_id`, `type`, `received_at` |

Guards: `CHECK (amount > 0)`, `CHECK (debit_account <> credit_account)`, unique keys above, a trigger raising on `UPDATE`/`DELETE` of `journal_entries`.

## 8. Idempotency protocol

1. Compute `request_hash` = SHA-256 of canonical JSON body + method + path.
   Canonical: object keys sorted, no whitespace, numbers kept as their literal text (never through float64). An empty body equals `{}`. A body that isn't valid JSON is hashed raw.
2. `INSERT ... ON CONFLICT DO NOTHING`, then `SELECT ... FOR UPDATE` the row (primary DB).
   - different `request_hash` → `422 key_reused` (definite)
   - stored response → replay it byte-for-byte with the original status code
   - `locked_until > now` → `409 in_progress` (indeterminate)
   - else take lease: `locked_until = now + 30s`
   This transaction commits before the handler runs.
3. Run the handler phases, updating `recovery_point` at each phase boundary (`started` → … → `finished`).
4. On a **definite** result (any status below 500), store `response_code` + `response_body` and clear the lease. On an **indeterminate** result (5xx), store nothing and clear the lease, so a retry with the same key runs again (§10 client rule).
   Every update a lease holder makes requires `locked_until` to still equal its own lease expiry. Expiries only grow, so a holder that overran its lease and was taken over cannot store over the new holder.
5. Recovery worker: rows with expired lease and no response → resume from `recovery_point`.
6. Retention: 7 days, deleted by a cleanup job. Keys with a held lease are kept.

The key is the `Idempotency-Key` header, 1–255 visible ASCII characters; a missing or malformed key is `400 validation_failed`. Keys are unique per merchant. Until merchants are authenticated, every request belongs to the merchant `default`.

The middleware puts the key in the request context. Every transfer transition written under that context records it, which is what I4 checks: within a stored key's lifetime, the key touched at most one transfer, and a key whose stored response is an error left no money effect (every transfer it touched ended voided or expired).

## 9. API (v1)

| Method and path | Does |
| --- | --- |
| `POST /v1/accounts` | Create an account |
| `GET /v1/accounts/{id}` | Balances: posted, pending, available |
| `POST /v1/transfers` | Create transfer, posted or pending (`pending: true`, `timeout_seconds`) |
| `POST /v1/transfers/{id}/post` | Capture pending transfer. Body is optional: `{"amount": n}` with 1 ≤ n ≤ reserved. An empty body or `{}` posts the full amount. Returns 200. |
| `POST /v1/transfers/{id}/void` | Release pending transfer. Body is empty or `{}`. Returns 200. |
| `POST /v1/payments` | Reserve, charge PSP, post or void |
| `GET /v1/payments/{id}` | Payment status |
| `POST /v1/webhooks/psp` | PSP webhook receiver |
| `GET /v1/accounts/{id}/entries` | Journal entries, cursor-paginated |
| `GET /healthz` | Liveness |

All mutating endpoints require `Idempotency-Key`. Amounts in JSON are integers.

## 10. Error semantics

Every error body: `{"error": "<code>", "message": "...", "outcome": "definite" | "indeterminate"}`.

| Error | HTTP | Outcome |
| --- | --- | --- |
| `validation_failed` | 400 | definite |
| `not_found` | 404 | definite |
| `insufficient_funds` | 422 | definite |
| `key_reused` | 422 | definite |
| `invalid_transition` | 409 | definite |
| `in_progress` | 409 | indeterminate |
| `psp_declined` | 402 | definite |
| `psp_timeout` | 504 | indeterminate |
| `internal` | 500 | indeterminate |
| `exists_with_different_fields` | 409 | definite |

`exists_with_different_fields`: a client-chosen transfer ID was reused with different fields. Re-sending the same ID with the same fields returns the original transfer with `200` (the first create returns `201`). Rejected transfers are not stored, so their ID stays free.

Client rule: definite → safe to retry with a **new** key after fixing input; indeterminate → retry with the **same** key.

## 11. Mock PSP

In-process HTTP server (`internal/psp/mock`) with:
- `POST /charges` (idempotent on our key), `GET /charges/{key}`, webhook sender to `/v1/webhooks/psp`
- A charge log (source of truth for I4/I5 checks)
- Fault config per request, driven by `faults.Injector`: latency, timeout before/after charging, 500 after success, decline, duplicate webhook, delayed webhook, out-of-order webhook

## 12. Metrics to publish (docs/RESULTS.md)

- Chaos: seeds run, faults injected by type, invariant violations (target 0), payments settled vs left pending.
- Linearizability: histories checked, violations.
- Bench: transfers/s and p50/p99/p999 latency for rowlock vs singlewriter at hot-account write skew 0%, 50%, 90%.
- Tamper detection: injected tampering cases detected / total.
