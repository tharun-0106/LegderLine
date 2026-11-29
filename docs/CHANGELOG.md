# Changelog

## M0 — Scaffold (2026-11-29)

- Added module `github.com/tharun-0106/LegderLine` (go 1.24), the CLAUDE.md package layout, docker-compose (Postgres 16 on host port 55432, NATS 2.10 with JetStream), Makefile (`up/down/migrate/test/lint/run`), `.golangci.yml`, and GitHub Actions (lint + migrate + race tests).
- `cmd/ledgerd`: env config (`LEDGERD_ADDR`, `LOG_LEVEL`, `SHUTDOWN_TIMEOUT`), JSON slog, `GET /healthz` (liveness only, no DB), graceful shutdown on SIGINT/SIGTERM. `internal/clock`: `Clock{Now, After, NewTicker}` with `Real` and a settable/advanceable `Fake`.
- Decisions: goose and golangci-lint run via pinned `go run …@version` (goose with `no_*` driver tags) so go.mod stays free of tool deps; a no-op `00001_baseline.sql` lets `make migrate` run before any schema exists; ledgerd opens no DB pool until M1.
- Rule 6 is enforced by lint: forbidigo bans `time.Now`/`Since`/`Sleep`/… and global `math/rand` functions in `internal/` (except `internal/clock`); gosec G404 is excluded because seeded `*rand.Rand` is required.
- CI starts NATS with `docker run … -js` instead of a service container, since GitHub service containers can't pass server args. CI has not run yet (no remote).
