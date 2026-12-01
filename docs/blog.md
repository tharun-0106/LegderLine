# I crashed my payments ledger 5,453 times. Here's what broke first.

*Draft.*

A payments system has one job it must never get wrong: it must not create money, lose money or charge anyone twice. Most code that moves money says it does this. I wanted to build something small enough to understand in full that could **show** it does. The result is Ledgerline, a double-entry ledger and payment core in Go and Postgres, plus a harness that tries hard to make it lie.

In the final run, the harness crashed the API 3,783 times (1,871 before the PSP call and 1,912 right after the PSP answered, often with the money already taken). It also crashed the event relay 1,670 times between publishing an event and recording that it had. Those crashes are the 5,453 in the title. Around them it timed out the PSP, made it charge and then answer 500, and sent duplicate, late and out-of-order webhooks. Clients retried, double-clicked and reused keys with different bodies. After all that, it edited the journal behind the ledger's back. The final run found 0 invariant violations across 500 seeds.

That isn't the interesting part, though. The interesting part is what *did* break along the way, and how I know the checks would have caught a real bug.

## The rules

Everything rests on eight invariants, checked by one function, `invariants.Check`, at the end of every integration test and every chaos seed:

1. **Conservation:** Σ debits = Σ credits, per currency.
2. **Balance = history:** each account's counters equal the sum of its journal entries.
3. **No overdraft**, unless an account is allowed to go negative.
4. **One idempotency key, one effect:** at most one transfer and one PSP charge.
5. **PSP ↔ ledger 1:1:** every charge the PSP captured is exactly one posted transfer, and back.
6. **Transfers follow the state machine:** pending → posted | voided | expired, and final states never change.
7. **Each event is applied exactly once per consumer.**
8. **The journal's hash chain verifies.** Two independent implementations check it, one in SQL and one in Go.

The design borrows from people who have done this for real:
- From Stripe and Brandur Leach: idempotency keys with recovery points.
- From Airbnb's Orpheus: Pre-RPC / RPC / Post-RPC, and never a database transaction held across a network call.
- From TigerBeetle: four counters per account and two-phase transfers.
- From Jepsen: every error says whether its outcome is *definite* or *indeterminate*. A timeout is never definite. "I don't know" is a valid answer, and treating it as "no" is how you charge someone twice.

## The harness

Each chaos seed gets its own fresh Postgres database and JetStream stream. ledgerd's API, its background workers and the mock PSP run in-process, on a fake clock ten times faster than real time. The seed fixes the fault schedule: which of the 17 fault points fires, on which request, on which attempt. Eight clients run a mixed workload of payments and single- and two-phase transfers. Four more clients run deposits, withdrawals and balance reads on accounts of their own, and record every call and return so that [porcupine](https://github.com/anishathalye/porcupine) can check the history for linearizability.

When the workload ends, the faults stop. The harness waits for the system to settle on its own: crashed requests' leases run out, the recovery worker re-asks the PSP, webhooks arrive, the sweeper expires holds and the relay drains. Then it checks:
- all eight invariants;
- that no payment is left pending;
- that every event was published and applied once;
- that every client history is linearizable.

Finally, it tampers with the journal using one of ten edits, as a database superuser who bypasses the append-only triggers. The seed fails unless both verifiers report exactly the first entry that was changed.

One thing I want to be honest about: a seed reproduces the same *faults*, not a bit-identical run. Goroutine scheduling and Postgres timing are real. A failing seed is still saved and re-run by `make test` forever.

## What broke first

The first thing that broke was not the ledger. It was my tests.

**1. A webhook that was too fast.** The test for "PSP answers 500 after charging" checked that the client's retry reached the PSP a second time and got the original charge back. In CI it saw one request, not two. The mock PSP's `charge.succeeded` webhook arrived and settled the payment before the client's retry, so the retry found the payment already settled and never needed the PSP. The system was right; the test assumed an ordering the system never promised. The fix was to hold the webhook back until after the retry, then check that it was ignored. I took two lessons from this. A test of a concurrent system has to state which interleaving it is testing. And the ledger had already been converging correctly from orderings I hadn't thought of.

**2. A lock queue that took down unrelated packages.** `make test` started timing out now and then in a payments HTTP test, with a 10-second client deadline. Sampling `pg_stat_activity` and `pg_blocking_pids()` during the run showed a Postgres lock-queue convoy. One test ran `TRUNCATE journal_entries` to prove the append-only trigger blocks it. That needed an ACCESS EXCLUSIVE lock, and the lock queued behind long-running invariant checks from other packages. While it waited, every journal read and write in every package queued behind *it*. Under full load it was never granted at all. Another test dropped the no-overdraft constraint inside a rolled-back transaction, and did the same to `accounts`. Lock waits over a second went from 163 samples (max 23 s) to at most 10 (max 1.6 s) once those tests checked the catalog, used temp tables, or shadowed the table in a private schema. The ledger code was fine. A test harness that shares a database is part of the system under test.

**3. A message stranded for 30 seconds.** Once linearizability checks were running, one payments test failed now and then with "notifications consumer did not drain". This one was a real bug in production code, though not a money bug. The JetStream consumer pulled batches under a client-side context deadline. When that deadline fired just as the broker delivered a message, the client gave up on a pull the broker had already filled. The message then sat unacknowledged until its 30-second AckWait before redelivery. Consumer dedup meant it was never applied twice, and I7 never fired. It was just late. Pulling with the broker-side `FetchMaxWait` instead, so the broker bounds the pull, fixed it: under load, the failure rate went from 2 in 8 runs to 0 in 18.

**4. My own tamper evidence capped my throughput.** To make the journal hash-chained, every write transaction appends its entries under a single `journal_head` row lock. It hands out gap-free sequence numbers and the previous hash, and holds the lock until commit. That is what makes the chain verifiable: appends commit in seq order. It also means every write transaction in the ledger is serialised from its append to its commit. When I benchmarked the row-locking write path, it topped out at 104–140 transfers/s on my laptop *whatever the hot-account skew*. Skew changed only the latency tail. The batched single-writer path commits a whole batch under one head lock, and it reached 934–1,153 transfers/s, 7.8–11× faster. The same lock made extra shards counter-productive, so the default is two.

## How I know the checks have teeth

Zero violations is only convincing if the checks fail when something is actually wrong. Each milestone has a deliberately broken patch in `chaos/testdata/`, and the harness has to catch it:

- **`broken-no-lease.patch`** lets a second request take an idempotency key whose lease is still live. 8 of 10 seeds failed, with 48 I4 violations ("key touched 3 transfers") and 151 client-side replay mismatches.
- **`broken-stale-read.patch`** serves every other balance read from a cache. No balance invariant notices, because every counter is still correct. All 10 seeds failed anyway: porcupine flagged all 20 histories as non-linearizable. Only the linearizability check catches this one.
- **`broken-no-rehash.patch`** stops both verifiers from re-hashing entry contents. 3 of 10 seeds failed: every content edit (amount, account, kind) went unnoticed, while appends, tail deletes and reorders were still caught through the head and the links. It shows exactly which part of the verifier each tamper kind depends on.

## The numbers

From one `make chaos SEEDS=500` and one `make bench` on a fresh clone (full tables in [RESULTS.md](RESULTS.md)):

- **500 seeds in 41 minutes**, half on each write path: 80,000 client operations, 255,019 HTTP requests, and 77,054 injected faults across all 17 fault points.
- **0 invariant violations, 0 harness errors.** 43,920 payments succeeded, 4,080 failed and 0 were left pending. The 3,756 operations whose clients gave up on an indeterminate answer were all settled later by recovery, webhooks or the sweeper.
- **Linearizability:** 1,000 per-account histories (80,000 operations) checked, 0 violations.
- **Tampering:** 500 of 500 detected, across all 10 kinds, by both verifiers, at exactly the expected seq.
- **Write paths**, 64 clients:

| Hot-account skew | rowlock tx/s | singlewriter tx/s | ratio | rowlock p99 | singlewriter p99 |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 0% | 120 | 934 | 7.8× | 2.38 s | 177 ms |
| 50% | 140 | 1,131 | 8.1× | 4.15 s | 130 ms |
| 90% | 104 | 1,153 | 11.0× | 3.20 s | 133 ms |

## What this doesn't prove

- The PSP is a mock I wrote. It misbehaves in the ways I thought of.
- A "crash" aborts one request at an injection point and restarts the workers. Go can't kill a goroutine, so other in-flight requests still finish. Postgres is never crashed.
- The hash chain is tamper-*evident*. Someone who recomputes every later hash, the head and the manifests goes undetected, unless the manifests are anchored outside the database.
- The benchmark is in-process, on a laptop, against Postgres in Docker Desktop. The ratios mean something; the absolute rates mostly measure my laptop.

To check any of it yourself:

```sh
git clone https://github.com/tharun-0106/LegderLine.git && cd LegderLine
make up && make chaos SEEDS=500 && make bench
```
