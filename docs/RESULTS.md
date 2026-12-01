# Ledgerline — Results

Measured evidence for the claims in DESIGN.md (§12). `make chaos SEEDS=N` writes the chaos section and `make bench` the write-path section; both rewrite only the text between their markers.

<!-- chaos:begin -->
## Chaos: invariants under injected faults

Produced by `make chaos SEEDS=500` on 2026-12-01 18:11 UTC, in 41m16s. Each seed runs on its own fresh database (DESIGN §4).

| Metric | Result |
| --- | ---: |
| Seeds run | 500 (rowlock 250, singlewriter 250) |
| Invariant and contract violations (I1–I8, client checks) | **0** |
| Harness errors | 0 |
| Failing seeds | none |
| Client operations / HTTP requests | 80000 / 255019 |
| Operations left indeterminate by clients, settled later | 3756 |
| Payments settled / left pending | failed 4080, succeeded 43920 / **0** |
| Linearizability: histories checked (ops), violations | 1000 (80000), **0** |
| Journal tampering detected | **500 / 500** |
| Worker restarts after API crashes / relay restarts | 3783 / 1670 |

| Fault injected | Count |
| --- | ---: |
| `client.retry` | 12309 |
| `client.concurrent_dup` | 11900 |
| `client.key_mismatch` | 6730 |
| `api.crash.pre_rpc` | 1871 |
| `api.crash.post_rpc` | 1912 |
| `psp.latency` | 4755 |
| `psp.timeout` | 2495 |
| `psp.timeout_after_charge` | 1960 |
| `psp.500_after_success` | 2496 |
| `psp.decline` | 4080 |
| `psp.webhook_dup` | 3556 |
| `psp.webhook_late` | 4164 |
| `psp.webhook_out_of_order` | 4678 |
| `psp.webhook_before_response` | 3898 |
| `relay.crash` | 1670 |
| `broker.partition` | 5938 |
| `sweeper.delay` | 2642 |
| `journal.tamper` | 500 |

Tamper kinds, detected/applied: amount 50/50, account 51/51, kind 42/42, hash 45/45, rehash 46/46, delete 54/54, delete_tail 60/60, reorder 53/53, append 57/57, manifest 42/42.

**Workload per seed:** 8 clients × 20 operations (payments, single- and two-phase transfers, with retries, concurrent duplicates and key mismatches), plus 4 linearizability clients × 40 operations on 2 accounts of their own. Fake clock at 10× real time; 4 seeds at a time; write path alternating by seed (odd seeds rowlock, even seeds singlewriter). After the workload, faults stop, the system settles, and `invariants.Check` (I1–I8) plus the client-side checks run; then the journal is tampered with once and both verifiers must catch it.
<!-- chaos:end -->


<!-- bench:begin -->
## Write paths: rowlock vs singlewriter

Produced by `make bench` on 2026-12-01 18:13 UTC. Each row is one run on a fresh database.

| Write path | Hot-account skew | Clients | Transfers/s | p50 | p99 | p999 | Errors |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| rowlock | 0% | 64 | 120 | 395.67 ms | 2381.50 ms | 5345.53 ms | 0 |
| singlewriter | 0% | 64 | 934 | 63.84 ms | 177.43 ms | 187.59 ms | 0 |
| rowlock | 50% | 64 | 140 | 30.78 ms | 4153.04 ms | 6318.14 ms | 0 |
| singlewriter | 50% | 64 | 1131 | 56.65 ms | 129.57 ms | 150.60 ms | 0 |
| rowlock | 90% | 64 | 104 | 372.21 ms | 3197.18 ms | 5296.44 ms | 0 |
| singlewriter | 90% | 64 | 1153 | 53.82 ms | 132.58 ms | 168.15 ms | 0 |

| Hot-account skew | rowlock tx/s | singlewriter tx/s | singlewriter / rowlock | rowlock p99 | singlewriter p99 |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 0% | 120 | 934 | 7.81× | 2381.50 ms | 177.43 ms |
| 50% | 140 | 1131 | 8.06× | 4153.04 ms | 129.57 ms |
| 90% | 104 | 1153 | 11.04× | 3197.18 ms | 132.58 ms |

**Machine:** 11th Gen Intel(R) Core(TM) i5-11320H @ 3.20GHz, 8 logical CPUs, 16 GiB RAM, windows/amd64, go1.27.4. Postgres 16.15 (synchronous_commit=on) on the same machine, as `make up` runs it.

**Workload:** 64 closed-loop clients call `ledger.CreateTransfer` in-process, without HTTP or the idempotency layer, so the numbers isolate the write path. Each sends single-phase transfers back to back. Each run clones a fresh database from the migrated template, with 1000 funded wallets and one hot merchant account. With probability = skew a transfer pays the hot account from a random wallet; otherwise it moves 1–100 paise between two random wallets. The first 3s of each run is warmup and is discarded; the next 15s is measured. Latency is from call to return, for transfers started in the measured window. singlewriter runs 2 shards with batches of up to 100. Every run ends with `invariants.Check` (I1–I8) passing. Client seed 1.
<!-- bench:end -->


### Reading the write-path numbers

- **Why rowlock barely moves with skew.** Since M8, every write transaction holds the single `journal_head` row lock from its journal append until it commits (DESIGN §7, "Hash chain"). Commits are therefore serialized ledger-wide, and the ceiling is one commit per transfer, whatever the account contention. Skew changes the *latency* distribution: requests queued on the hot account's row lock make the p99/p999 tail.
- **Why singlewriter wins.** A shard commits a whole batch under one head lock, one fsync and one counter update per account. On a hot account, batches grow as skew rises, so the advantage grows with skew.
- **Absolute numbers are low on this machine.** Postgres runs in Docker Desktop, and every round trip crosses the host ↔ VM boundary. A rowlock transfer makes about 10 sequential round trips. Compare ratios between rows, not absolute rates with other machines.
- **Shards share the head lock.** More shards mean smaller batches competing for the same serialized append, so the default is 2 shards: on this setup, at 90% skew, 1 and 2 shards reached about 900 tx/s and 4–8 shards 500–670 (8-second probes, 64 clients). Runs vary by tens of percent between repeats on a laptop.
