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
| I5 | **PSP ↔ ledger 1:1:** every charge the mock PSP reports captured maps to exactly one posted transfer, and the reverse. | Post-RPC and webhook handler converge idempotently on the same final state. | Always: payment status agrees with its transfer. With the mock's charge log (`WithPSPCharges`): diff the log vs payments; a captured charge whose payment is still pending is in flight, not a violation. "Nothing stuck pending once recovery ran" is checked by the caller. |
| I6 | **Valid transitions only:** transfers follow the state machine; final states never change. | Conditional updates; posted rows immutable. | Scan transition history. |
| I7 | **Exactly-once event effects:** each outbox event is applied once per consumer. | Outbox in same transaction as the change; consumer dedup table. | Always: every final payment has exactly one event, of the type matching its status, whose payload agrees with it, and a pending payment has none; every dedup row names an outbox event; the notifications consumer has exactly one notification per dedup row, and none without one. "Every event published and applied once the relay and consumers drained" is checked by the caller. |
| I8 | **Tamper evidence:** journal hash chain and sealed segment manifests verify end to end. | hash = SHA-256(prev_hash ‖ canonical entry), appended under the `journal_head` lock; chained segment manifests (§7, "Hash chain"). | `ledgerctl verify` (Go) and `invariants.Check` (SQL): two independent implementations of the same rules. |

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

**Chaos harness (`chaos/`):**
- **Isolation.** Each seed runs on its own database, cloned from the goose-migrated `ledgerline_chaos_template`, with its own JetStream stream. ledgerd's API, its workers and the mock PSP run in-process, on a fake clock that runs about 10× faster than real time.
- **Request ids.** Fault decisions use the request's idempotency key. Payment IDs come from an injected source (`payments.Options.NewPaymentID`). The harness derives them from (seed, merchant, key, nth creation for that key), so the mock PSP's per-charge faults follow the seed too.
- **API crash.** `api.crash.pre_rpc` and `api.crash.post_rpc` abort the request at the injection point. The connection is dropped without a response, nothing more of that request runs, and its idempotency lease stays held until it runs out. The background workers restart with fresh instances. Other requests in flight still run to completion, because Go cannot kill a goroutine, so this only approximates a process crash.
- **Sweeper delay.** `sweeper.delay` skips one sweep pass.
- **Settling and checks.** After the workload, faults stop. The harness then waits for recovery, the sweeper and the relay to settle everything, and runs `invariants.Check` plus the caller-side checks of I5 and I7.
- **Journal tamper.** Once a seed's checks pass, it seals what is left, picks one tamper kind and one entry from the seed, and edits its own database as a superuser (`SET LOCAL session_replication_role = replica` skips the append-only triggers). The kinds are: change an entry's amount, account or kind; overwrite its hash; change an amount and recompute that entry's hash; delete an entry; delete the newest one; swap two entries' seqs; append a correctly chained forged entry without moving the head; edit a sealed manifest. The seed fails unless `ledger.Verify` (Go) and I8 (SQL) both report exactly the expected first broken seq. On the clean database before that, `invariants.Check` (SQL I8) and `ledger.Verify` must both find the chain intact, so the two encodings check each other on every seed. That expected seq is the entry, the next entry for a rehash or delete, the head for tail edits, or the segment's `first_seq` when a sealed entry's stored hash or position changed.
- **Linearizability.** Alongside the workload, a few extra clients run single-account operations on accounts of their own: deposits from an `allow_negative` counterpart, withdrawals to it, and balance reads. Payment accounts are left out, because recovery, webhooks and the sweeper change them with no client operation to record. Transfers go through the same retry logic and client faults as the workload. The history records each logical operation in real monotonic time, from just before its first send to when its definite answer arrives; client-fault re-sends after the answer are not part of it. An operation still unanswered after its retries is resolved once the API has stopped, by its client-chosen transfer ID. If the transfer exists, the operation took effect at some point after its call (return = +∞). If not, it never took effect and is dropped. Unanswered reads are dropped. Porcupine checks each account's history against a sequential model: the state is a balance starting at 0; a deposit always succeeds; a withdrawal succeeds only if the balance covers it and is refused (`insufficient_funds`) only if it does not; a read sees posted = available = the balance and pending = 0. A non-linearizable history is a violation, and `make chaos` writes its HTML visualisation to `chaos/lin-failures/`. A check that times out is a harness error.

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

### Payments

- **States:** `pending → succeeded | failed`, forward-only (a `payments_guard` trigger plus conditional `UPDATE … WHERE status = 'pending'`). `succeeded` ⇔ the transfer is posted for the full amount; `failed` ⇔ it is voided (declined) or expired (the hold ran out with no charge at the PSP).
- **Keys:** the client's `Idempotency-Key` yields one payment; the payment is charged at the PSP under its own ID, which is unique forever. So one key → one payment → one PSP key → one charge.
- **Hold:** the pending transfer reserves the amount for `PAYMENT_HOLD_TIMEOUT` (default 24h), far longer than settling takes. If the hold expires and the PSP later reports a capture, it cannot be posted; this is logged and I5 reports it (refunds are out of scope).
- **Lock order:** every settling path locks the payment row (`FOR UPDATE OF p`) before the ledger takes account locks. The sweeper never touches payments, so no lock cycle exists.
- **PSP errors:** a `declined` answer is definite. A timeout, transport error, 5xx or unexpected response is indeterminate and never treated as a decline.

**A payment, end to end**
1. Client sends `POST /v1/payments` with `Idempotency-Key`. Middleware takes a lease or replays the stored response.
2. **Pre-RPC (tx 1):** create payment + pending transfer (reserves funds); `recovery_point = pending_created`, written by the lease's fenced update in the same transaction. A request whose lease is at `pending_created` resumes the newest payment for its key from step 3.
3. **RPC (no tx):** charge mock PSP with the same key.
4. **Post-RPC (tx 2):** success → post transfer; definite decline → void; indeterminate → leave pending for recovery (`504 psp_timeout`). The transaction that settles the payment writes its outbox event (see Events below). The middleware then stores the response (or releases the lease on 5xx) right after tx 2. A crash in between is safe: a same-key retry resumes, finds the payment final and renders the same result.
5. Timeouts are settled later by webhook or recovery worker; webhook dedup makes both paths safe together.
   - **Recovery worker:** picks pending payments whose key has no live lease and takes the lease over (fenced). It asks `GET /charges/{key}`; if the PSP has no charge, it re-sends the idempotent `POST /charges` (a delayed original is deduped by the PSP on the key). It settles, then releases the lease without storing a response, so the client's next same-key retry renders the final payment. If the hold already expired with no charge, it marks the payment failed without charging.
   - **Webhook:** locks the payment and inserts `psp_events` (`ON CONFLICT DO NOTHING`; a conflict is a duplicate). It then applies `charge.succeeded`/`charge.failed` to a pending payment. `charge.pending`, and any event for a final payment, is recorded and ignored; a contradicting final event is logged.
6. Outbox relay publishes to NATS; each consumer applies an event once via its dedup table.

### Events

- **Types:** one event per payment, written when it reaches a final state: `payment.succeeded` or `payment.failed`. Every settle path (Post-RPC, webhook, recovery, expired hold) writes it in the settling transaction. A unique `(aggregate_id, type)` guards against a second event. The payload is `{payment_id, merchant_id, amount, currency, status, psp_charge_id}`, with `amount` as an integer.
- **Relay:** each pass claims up to N unpublished events whose claim is free or has run out. It claims them with `FOR UPDATE SKIP LOCKED` and sets `claimed_until = now + OUTBOX_CLAIM_TIMEOUT` (30s) in one short transaction. It then publishes each event with **no transaction open** (CLAUDE.md rule 2), oldest first, to `<prefix>.<type>` as an envelope `{id, type, aggregate_id, created_at, payload}`, and waits for the JetStream ack. Right after each ack, it marks the event `published_at`. A failed publish releases the relay's remaining claims, fenced on its own `claimed_until`. A crash between publish and mark leaves the claim in place until it runs out; then the event is published again. Several relays may run at once.
- **No broker dedup:** the relay sets no `Nats-Msg-Id`. Delivery is at-least-once, and only consumer dedup makes effects exactly-once.
- **Consumers:** a consumer applies an event with `outbox.Apply`. `outbox.Consume` pulls in batches whose lifetime the broker bounds (`FetchMaxWait`), so the client never abandons a pull the broker may still deliver into. An abandoned delivery would sit unacked until AckWait. In its own transaction, it inserts `(consumer, event_id)` into `consumer_dedup` (`ON CONFLICT DO NOTHING`; a conflict is a duplicate and is skipped) and writes the effect. It acks after commit, naks on error (redelivery), and terminates a malformed message. The example consumer `notifications` (a JetStream durable on `<prefix>.payment.*`) writes one `notifications` row per event.
- `ledgerd` runs the relay and the consumer when `NATS_URL` is set. Otherwise events wait in the outbox.

### Write paths (hot-account experiment)

- **rowlock:** `SELECT ... FOR UPDATE` on both accounts (locked in ascending ID order to avoid deadlocks), check, write, commit.
- **singlewriter:** accounts are hashed into N shards; each shard has one goroutine that drains a channel of transfer requests, applies up to B per DB transaction, and replies to each caller. Cross-shard transfers lock shards in ascending order. Selected via config `LEDGER_WRITE_MODE`.
  - **Scope.** Only `CreateTransfer` (single-phase and pending) goes through the shards. Post, void, expiry and the payment service's `*Tx` calls write inside a caller's transaction or a transaction of their own, so they stay on the per-transaction code in both modes.
  - **Coexistence.** A batch still locks every account it touches `FOR UPDATE`, in ascending ID order, in one statement, and appends the journal last, under the `journal_head` lock. So shard writers, the per-transaction paths and other ledgerd processes can share accounts, and rule 9 holds in both modes. Batching saves one account lock, one counter update and one journal append per transfer on a hot account; it does not replace the locks.
  - **Routing.** shard(account) = FNV-1a(UUID bytes) mod N. A transfer goes to the lower of its two accounts' shards. That shard's goroutine holds its own shard mutex for each batch and takes the mutexes of any higher shards the batch touches, in ascending order, so no deadlock is possible.
  - **Batch.** The goroutine waits for one request, then takes whatever else is queued, up to B, without a timer. Requests whose caller has already gone are answered `internal` and not applied. In one transaction, it does the following:
    1. Lock the batch's accounts.
    2. Read which transfer IDs already exist.
    3. Decide every request in arrival order against the in-memory counters, with the same rules as rowlock: an existing ID wins, then not_found, then currency, then overflow and I3. A repeated ID within the batch is treated like an existing one. A rejected request writes nothing.
    4. Bulk-insert the accepted transfers. If an ID was inserted meanwhile by a writer outside the shards, re-run the batch (at most 3 times).
    5. Write each account's counters once. `version` grows by the number of transfers applied, as with rowlock.
    6. Make one journal append, then the creating transitions, each with its own request's idempotency key (I4).
    7. Commit.
  - **Errors.** A batch-level failure (a DB error, a failed commit) answers **every** request in the batch `internal` (indeterminate), including requests that would have been rejected. Their rejection was judged against state that may never have committed. A caller whose context ends while it waits also gets `internal`, because the batch may still apply its transfer.
  - **Config.** `LEDGER_SHARDS` (default 2, because every batch appends under the one `journal_head` lock, so more shards only shrink batches) and `LEDGER_BATCH_SIZE` (default 100). Each shard holds one pool connection while it runs a batch. `ledger.Open` starts the shard goroutines and `Close` stops them after their running batch; requests still queued get `internal`.
  - **Testing.** `make test` runs the ledger, invariants, httpapi, payments and cmd suites a second time with `LEDGER_WRITE_MODE=singlewriter`. `make chaos` alternates by seed (`-write-mode alternate`): odd seeds rowlock, even seeds singlewriter.

## 7. Data model (Postgres 16)

| Table | Purpose | Columns |
| --- | --- | --- |
| `accounts` | Account + derived counters | `id uuid pk`, `currency char(3)`, `normal_balance text` (debit/credit), `allow_negative bool`, `debits_pending`, `debits_posted`, `credits_pending`, `credits_posted` (bigint ≥ 0), `version bigint`, `created_at` |
| `transfers` | One row per transfer. Only `status` changes, and only from pending; a `transfers_guard` trigger enforces this. `amount` is the reserved amount for two-phase transfers. | `id uuid pk` (client-chosen), `debit_account`, `credit_account`, `amount bigint > 0`, `currency`, `status`, `pending_id uuid null` (unused: post and void act in place, §5), `timeout_seconds int null`, `expires_at` (both set exactly for two-phase), `created_at` |
| `transfer_transitions` | History of state changes (for I6) | `transfer_id`, `from_status` (NULL when created), `to_status`, `amount` (posted amount for `→ posted`, reserved amount otherwise), `at`, `idem_merchant_id`, `idem_key` (the idempotency key of the request that caused it; NULL for the sweeper; for I4) |
| `journal_entries` | Append-only | `seq bigint pk` (assigned from `journal_head`, no sequence; gap-free since M8, older rows may have gaps), `transfer_id`, `account_id`, `kind` (pending_debit, pending_credit, post_debit, post_credit, release_debit, release_credit), `amount`, `prev_hash bytea`, `hash bytea` (both 32 bytes) |
| `journal_head` | The chain head; one row; only moves forward (`journal_head_guard` trigger) | `last_seq`, `last_hash` (zeros for an empty journal) |
| `journal_segments` | Sealed ranges; append-only (trigger) | `segment_no pk`, `first_seq` (unique), `last_seq` (unique), `manifest_hash`, `sealed_at` |
| `idempotency_keys` | One row per (merchant, key) | `merchant_id`, `key`, `request_hash`, `recovery_point`, `locked_until`, `response_code`, `response_body bytea` (exact bytes; jsonb would reorder keys), `created_at`; unique (merchant_id, key) |
| `payments` | Business object. Only `status` (pending → succeeded/failed), `psp_charge_id` and `updated_at` change; a `payments_guard` trigger enforces this. | `id uuid pk` (server-generated; also the PSP key), `merchant_id`, `idempotency_key` (of the creating request), `amount`, `currency`, `status`, `psp_charge_id`, `pending_transfer_id` (unique), `created_at`, `updated_at` |
| `outbox` | Events in same tx as change. Never deleted; only `claimed_until` and `published_at` change, and `published_at` is set once (`outbox_guard` trigger). | `id uuid pk`, `aggregate_id`, `type`, `payload jsonb`, `created_at`, `claimed_until null` (relay claim), `published_at null`; unique (aggregate_id, type) |
| `consumer_dedup` | Applied events per consumer, written in the consumer's transaction with the effect. No FK to `outbox` (a consumer's store is conceptually separate); I7 checks the link. | `consumer`, `event_id`, `applied_at`; pk (consumer, event_id) |
| `notifications` | The example consumer's effects. `event_id` is deliberately not unique, so I7 is what reports a double apply. | `id bigserial pk`, `event_id`, `payment_id`, `merchant_id`, `kind`, `message`, `created_at` |
| `psp_events` | Webhook dedup | `psp_event_id pk`, `payment_id`, `type`, `received_at` |

Guards: `CHECK (amount > 0)`, `CHECK (debit_account <> credit_account)`, unique keys above, a trigger raising on `UPDATE`/`DELETE` of `journal_entries`.

### Hash chain

- **Entry hash:** `hash = SHA-256(prev_hash ‖ canonical entry)`. `prev_hash` is the stored hash of the entry before it in seq order, or 32 zero bytes for the first entry. The canonical entry is fixed-width: `int8send(seq) ‖ uuid_send(transfer_id) ‖ uuid_send(account_id) ‖ int8send(amount) ‖ convert_to(kind, 'UTF8')`, with big-endian two's-complement integers and `kind` last. seq is included, so moving an entry breaks its hash.
- **Appends:** a transaction appends all of its entries at once, after taking its account (and payment) locks. `UPDATE journal_head SET last_seq = last_seq + n … RETURNING` locks the single head row until commit and hands out seqs `last_seq+1 … last_seq+n`. The writer computes the hashes in Go and inserts the entries and the new `last_hash` in one statement. Appends therefore commit in seq order, and every snapshot sees a gap-free committed prefix. A rolled-back append also rolls back its head move.
- **Segments:** the sealer worker (`SEAL_INTERVAL`, default 10s; `SEAL_SEGMENT_SIZE`, default 1000) seals each full run of N entries after the last segment: `manifest = SHA-256(prev manifest (zeros for segment 1) ‖ int8 segment_no ‖ int8 first_seq ‖ int8 last_seq ‖ the entries' stored hashes in seq order)`. Before sealing, it re-checks the segment's links and hashes, and it refuses to seal over a broken chain. Concurrent sealers compute the same row; `ON CONFLICT DO NOTHING` keeps one.
- **Verify** (`ledgerctl verify`, `ledger.Verify`; exit 0 intact, 1 broken, 2 error) runs in one REPEATABLE READ snapshot. It checks every hash and link, that the head names the last entry's seq and hash, and that segments are numbered 1, 2, …, start at the first entry after the previous segment, end on an entry and have matching manifests. It reports every problem and the first broken seq: an entry problem at its seq, a segment problem at its `first_seq`, a head problem at max(head seq, last seq). I8 runs the same rules in SQL.
- **Limit:** the chain detects edits made without recomputing hashes, or that recompute only part of the chain. Someone with write access who recomputes every later hash, the head and the manifests is not detected. That would need the manifests anchored outside the database, which is out of scope.

## 8. Idempotency protocol

1. Compute `request_hash` = SHA-256 of canonical JSON body + method + path.
   Canonical: object keys sorted, no whitespace, numbers kept as their literal text (never through float64). An empty body equals `{}`. A body that isn't valid JSON is hashed raw.
2. `INSERT ... ON CONFLICT DO NOTHING`, then `SELECT ... FOR UPDATE` the row (primary DB).
   - different `request_hash` → `422 key_reused` (definite)
   - stored response → replay it byte-for-byte with the original status code
   - `locked_until > now` → `409 in_progress` (indeterminate)
   - else take lease: `locked_until = now + 30s`
   This transaction commits before the handler runs.
3. Run the handler phases, updating `recovery_point` at each phase boundary (`started` → … → `finished`). Payments use `started` → `pending_created` (set in Pre-RPC's transaction) → `finished`. The middleware passes the lease to the handler in the request context.
4. On a **definite** result (any status below 500), store `response_code` + `response_body` and clear the lease. On an **indeterminate** result (5xx), store nothing and clear the lease, so a retry with the same key runs again (§10 client rule).
   Every update a lease holder makes requires `locked_until` to still equal its own lease expiry. Expiries only grow, so a holder that overran its lease and was taken over cannot store over the new holder.
5. Recovery worker: rows with expired lease and no response → take the lease over and resume from `recovery_point` (for payments, see §6).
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
| `POST /v1/payments` | Reserve, charge PSP, post or void. Body: `{"amount", "currency", "debit_account", "credit_account"}`. Returns `201` with the succeeded payment, `402 psp_declined` (transfer voided), `504 psp_timeout` (payment pending: retry with the same key, which resumes it) or `422 insufficient_funds` (no payment created). |
| `GET /v1/payments/{id}` | Payment status |
| `POST /v1/webhooks/psp` | PSP webhook receiver. Body: `{"id", "type", "charge": {"id", "key", "amount", "currency", "status"}}`, with type `charge.pending`, `charge.succeeded` or `charge.failed`. The PSP sends its event ID as `Idempotency-Key`; webhook keys belong to the merchant `psp`. Returns `200 {"result": "applied" \| "ignored" \| "duplicate"}`, or `404` for an unknown payment. No signature check (non-goal). |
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
- A charge log (source of truth for I4/I5 checks), passed to `invariants.Check` with `WithPSPCharges`
- Fault config per request, driven by `faults.Injector`: latency, timeout before/after charging, 500 after success, decline, duplicate webhook, delayed webhook, out-of-order webhook (a stale `charge.pending` after the final event), webhook before the charge response
- Charge IDs are `ch_<key>` and event IDs `evt_<charge id>_<type>`, so a redelivered event keeps its ID
- `ledgerd` starts it on a loopback port when `PSP_URL` is empty

`faults.Seeded(seed, config)` decides each fault from (seed, point, request id, nth arrival) with its own seeded `*rand.Rand`. So a seed fixes the schedule per request, whatever the goroutine order.

## 12. Metrics to publish (docs/RESULTS.md)

- Chaos: seeds run, faults injected by type, invariant violations (target 0), payments settled vs left pending. `make chaos` (`-out`) writes these, with the linearizability and tamper-detection totals, between `<!-- chaos:begin -->` and `<!-- chaos:end -->` in RESULTS.md, whether or not the run passed.
- Linearizability: histories checked, violations.
- Bench: transfers/s and p50/p99/p999 latency for rowlock vs singlewriter at hot-account write skew 0%, 50%, 90%. `make bench` (`bench/`) drives `ledger.CreateTransfer` in-process, without HTTP or the idempotency layer, so it isolates the write path. It uses closed-loop clients (64 by default) sending single-phase transfers. Each run gets a fresh database cloned from the migrated template, with 1,000 funded wallets and one hot account. A transfer pays the hot account with probability = skew; otherwise it moves money between two random wallets. Each run has 3s of warmup and 15s measured, and ends with `invariants.Check`. The tables, with machine specs, go between `<!-- bench:begin -->` and `<!-- bench:end -->` in RESULTS.md.
- Tamper detection: injected tampering cases detected / total.
