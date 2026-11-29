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
