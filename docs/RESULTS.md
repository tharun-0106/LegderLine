# Ledgerline — Results

Measured evidence for the claims in DESIGN.md (§12).

<!-- bench:begin -->
## Write paths: rowlock vs singlewriter

Produced by `make bench` on 2026-12-01 17:11 UTC. Each row is one run on a fresh database.

| Write path | Hot-account skew | Clients | Transfers/s | p50 | p99 | p999 | Errors |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| rowlock | 0% | 64 | 84 | 489.18 ms | 3833.70 ms | 5145.27 ms | 0 |
| singlewriter | 0% | 64 | 635 | 93.43 ms | 206.01 ms | 239.67 ms | 0 |
| rowlock | 50% | 64 | 113 | 39.58 ms | 6315.57 ms | 9999.55 ms | 0 |
| singlewriter | 50% | 64 | 669 | 87.65 ms | 218.65 ms | 243.36 ms | 0 |
| rowlock | 90% | 64 | 58 | 108.81 ms | 6618.77 ms | 9589.07 ms | 0 |
| singlewriter | 90% | 64 | 593 | 101.19 ms | 216.04 ms | 249.12 ms | 0 |

| Hot-account skew | rowlock tx/s | singlewriter tx/s | singlewriter / rowlock | rowlock p99 | singlewriter p99 |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 0% | 84 | 635 | 7.60× | 3833.70 ms | 206.01 ms |
| 50% | 113 | 669 | 5.90× | 6315.57 ms | 218.65 ms |
| 90% | 58 | 593 | 10.16× | 6618.77 ms | 216.04 ms |

**Machine:** 11th Gen Intel(R) Core(TM) i5-11320H @ 3.20GHz, 8 logical CPUs, 16 GiB RAM, windows/amd64, go1.27.4. Postgres 16.15 (synchronous_commit=on) on the same machine, as `make up` runs it.

**Workload:** 64 closed-loop clients call `ledger.CreateTransfer` in-process, without HTTP or the idempotency layer, so the numbers isolate the write path. Each sends single-phase transfers back to back. Each run clones a fresh database from the migrated template, with 1000 funded wallets and one hot merchant account. With probability = skew a transfer pays the hot account from a random wallet; otherwise it moves 1–100 paise between two random wallets. The first 3s of each run is warmup and is discarded; the next 15s is measured. Latency is from call to return, for transfers started in the measured window. singlewriter runs 2 shards with batches of up to 100. Every run ends with `invariants.Check` (I1–I8) passing. Client seed 1.
<!-- bench:end -->

### Reading the write-path numbers

- **Why rowlock barely moves with skew.** Since M8, every write transaction holds the single `journal_head` row lock from its journal append until it commits (DESIGN §7, "Hash chain"). Commits are therefore serialized ledger-wide, and the ceiling is one commit per transfer, whatever the account contention. Skew changes the *latency* distribution: requests queued on the hot account's row lock make the p99/p999 tail.
- **Why singlewriter wins.** A shard commits a whole batch under one head lock, one fsync and one counter update per account. On a hot account, batches grow as skew rises, so the advantage grows with skew.
- **Absolute numbers are low on this machine.** Postgres runs in Docker Desktop, and every round trip crosses the host ↔ VM boundary. A rowlock transfer makes about 10 sequential round trips. Compare ratios between rows, not absolute rates with other machines.
- **Shards share the head lock.** More shards mean smaller batches competing for the same serialized append, so the default is 2 shards: on this setup, at 90% skew, 1 and 2 shards reached about 900 tx/s and 4–8 shards 500–670 (8-second probes, 64 clients). Runs vary by tens of percent between repeats on a laptop.
