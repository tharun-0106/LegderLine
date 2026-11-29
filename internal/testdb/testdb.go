// Package testdb gives integration tests a connection pool to the
// docker-compose Postgres (DATABASE_URL, set by the Makefile). It is imported
// only from tests.
package testdb

import (
	"context"
	"os"
	"sync"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
)

// maxConns bounds the shared pool. Each test binary has one pool, so
// `go test ./...` running packages in parallel stays well under Postgres's
// default max_connections of 100.
const maxConns = 16

var (
	once    sync.Once
	pool    *pgxpool.Pool
	initErr string
)

// Pool returns the process-wide pool, failing the test if DATABASE_URL is
// unset, Postgres is unreachable or the migrations have not been applied.
// Tests share one migrated database; each test creates its own accounts.
func Pool(t testing.TB) *pgxpool.Pool {
	t.Helper()
	once.Do(connect)
	if initErr != "" {
		t.Fatal(initErr)
	}
	return pool
}

func connect() {
	url := os.Getenv("DATABASE_URL")
	if url == "" {
		initErr = "DATABASE_URL is not set; run tests with `make test` (after `make up && make migrate`)"
		return
	}
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		initErr = "parse DATABASE_URL: " + err.Error()
		return
	}
	cfg.MaxConns = maxConns
	ctx := context.Background()
	p, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		initErr = "connect: " + err.Error()
		return
	}
	var table *string
	if err := p.QueryRow(ctx, `SELECT to_regclass('journal_entries')::text`).Scan(&table); err != nil {
		p.Close()
		initErr = "cannot reach Postgres (run `make up`): " + err.Error()
		return
	}
	if table == nil {
		p.Close()
		initErr = "schema missing; run `make migrate`"
		return
	}
	pool = p
}
