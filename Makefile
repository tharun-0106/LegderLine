# Ledgerline Makefile. Recipes are POSIX sh: on Windows run from Git Bash or
# with GNU make that can find sh.exe.
SHELL := sh
.DEFAULT_GOAL := help

# Matches docker-compose.yml (host port 55432). CI overrides it.
DATABASE_URL ?= postgres://ledgerline:ledgerline@localhost:55432/ledgerline?sslmode=disable
export DATABASE_URL

# docker-compose NATS with JetStream. CI uses the same port.
NATS_URL ?= nats://localhost:4222
export NATS_URL

# Each chaos seed clones this database (same server as DATABASE_URL).
CHAOS_DB_URL ?= $(subst /ledgerline?,/ledgerline_chaos_template?,$(DATABASE_URL))

# make chaos SEEDS=500 PARALLEL=4
SEEDS    ?= 50
PARALLEL ?= 4

GOOSE_VERSION         := v3.30.2
GOLANGCI_LINT_VERSION := v2.15.0

# Only the Postgres driver is needed; skip goose's other drivers.
GOOSE_TAGS := no_clickhouse no_libsql no_mssql no_mysql no_sqlite3 no_vertica no_ydb
GOOSE      := go run -tags '$(GOOSE_TAGS)' github.com/pressly/goose/v3/cmd/goose@$(GOOSE_VERSION)
GOLANGCI   := go run github.com/golangci/golangci-lint/v2/cmd/golangci-lint@$(GOLANGCI_LINT_VERSION)

.PHONY: help up down migrate test lint run chaos verify bench

help: ## List targets
	@grep -E '^[a-z-]+:.*## ' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  %-10s %s\n", $$1, $$2}'

up: ## Start postgres + nats and wait until healthy
	docker compose up -d --wait

down: ## Stop postgres + nats
	docker compose down

migrate: ## Apply migrations to DATABASE_URL and the chaos template database
	$(GOOSE) -dir migrations postgres "$(DATABASE_URL)" up
	go run ./chaos/cmd/chaos -create-template
	$(GOOSE) -dir migrations postgres "$(CHAOS_DB_URL)" up

# The database-backed suites run a second time on the singlewriter write
# path, so both paths pass the same tests (chaos alternates by seed itself).
SINGLEWRITER_PKGS := ./internal/ledger/... ./internal/invariants/... ./internal/httpapi/... ./internal/payments/... ./cmd/...

test: ## Unit + integration tests with the race detector, in both write modes
	go test -race -count=1 ./...
	LEDGER_WRITE_MODE=singlewriter go test -race -count=1 $(SINGLEWRITER_PKGS)

lint: ## golangci-lint
	$(GOLANGCI) run ./...

run: ## Run ledgerd
	go run ./cmd/ledgerd

verify: ## Verify the journal hash chain and sealed segments of DATABASE_URL
	go run ./cmd/ledgerctl verify

# bench and chaos clone the migrated template database, so they migrate
# first (a no-op when current). From a fresh clone,
# `make up && make chaos SEEDS=500 && make bench` is all it takes.
bench: migrate ## Benchmarks rowlock vs singlewriter at hot-account skew 0/50/90%; writes docs/RESULTS.md
	go run ./bench/cmd/bench -out docs/RESULTS.md

chaos: migrate ## Chaos runs (SEEDS=N PARALLEL=P); writes docs/RESULTS.md; exits non-zero on any violation
	go run ./chaos/cmd/chaos -seeds $(SEEDS) -parallel $(PARALLEL) -out docs/RESULTS.md
