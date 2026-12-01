// Package testdb gives integration tests databases on the docker-compose
// Postgres (DATABASE_URL, set by the Makefile). Every database it hands out
// is a fresh clone of the goose-migrated template, so a test binary never
// sees the data of earlier runs or of other packages. It is imported only
// from tests, and from bench/ for Clone.
package testdb

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

// maxConns bounds the shared pool. Each test binary has one pool, so
// `go test ./...` running packages in parallel stays well under Postgres's
// default max_connections of 100.
const maxConns = 16

// TemplateDB is the goose-migrated database every test database is cloned
// from; `make migrate` keeps it current. It is chaos.TemplateDB.
const TemplateDB = "ledgerline_chaos_template"

// CloneLockKey is the session advisory lock every clone of TemplateDB holds
// (chaos uses the same key), so clones from different test binaries never
// run at once: Postgres refuses CREATE DATABASE … TEMPLATE while another
// session is connected to the template, and a concurrent clone is one.
const CloneLockKey = 0x1ed6e71e

// Test databases are named prefix + a UUID. The process that creates one
// holds the advisory lock (ownerClass, hashtext(name)) on its admin
// connection for as long as it uses it; a database whose lock is free
// belongs to a test binary that has exited, and the next binary to start
// drops it.
const (
	prefix     = "ledgerline_test_"
	ownerClass = 0x1ed6
)

var (
	once    sync.Once
	pool    *pgxpool.Pool
	initErr string

	adminMu sync.Mutex
	admin   *pgx.Conn           // holds the owner locks; guarded by adminMu
	owned   = map[string]bool{} // databases this process created; guarded by adminMu
	swept   bool                // guarded by adminMu
)

// Pool returns the test binary's pool, failing the test if DATABASE_URL is
// unset, Postgres is unreachable or the template is not migrated. The
// binary's tests share this one database, created fresh from the template
// on first use; each test creates its own accounts.
func Pool(t testing.TB) *pgxpool.Pool {
	t.Helper()
	once.Do(func() {
		var err error
		if pool, _, err = newDB(context.Background(), maxConns); err != nil {
			initErr = err.Error()
		}
	})
	if initErr != "" {
		t.Fatal(initErr)
	}
	return pool
}

// Fresh returns a pool to a database of its own, cloned from the template
// and dropped when the test ends. Use it for tests that damage a database
// for good, such as tampering with the append-only journal, or that need
// an exact view of the whole journal.
func Fresh(t testing.TB) *pgxpool.Pool {
	t.Helper()
	p, name, err := newDB(context.Background(), 8)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		p.Close()
		if err := release(context.Background(), name); err != nil {
			t.Errorf("drop %s: %v", name, err)
		}
	})
	return p
}

// FreshFrom is Fresh cloned from src (a database from Fresh) instead of
// the template, for tests that build some state once and then damage a
// copy per case. src's connections are closed first: Postgres clones only
// a database nobody is connected to, so src is unusable afterwards except
// as a source for more FreshFrom calls.
func FreshFrom(t testing.TB, src *pgxpool.Pool) *pgxpool.Pool {
	t.Helper()
	src.Close()
	p, name, err := newDBFrom(context.Background(), 4, src.Config().ConnConfig.Database)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		p.Close()
		if err := release(context.Background(), name); err != nil {
			t.Errorf("drop %s: %v", name, err)
		}
	})
	return p
}

// newDB clones a new test database from the template and connects to it.
func newDB(ctx context.Context, conns int32) (*pgxpool.Pool, string, error) {
	return newDBFrom(ctx, conns, TemplateDB)
}

func newDBFrom(ctx context.Context, conns int32, template string) (*pgxpool.Pool, string, error) {
	base := os.Getenv("DATABASE_URL")
	if base == "" {
		return nil, "", errors.New("DATABASE_URL is not set; run tests with `make test` (after `make up && make migrate`)")
	}
	name := prefix + strings.ReplaceAll(uuid.NewString(), "-", "")
	if err := own(ctx, base, name); err != nil {
		return nil, "", err
	}
	if template == TemplateDB {
		if err := checkTemplate(ctx, base); err != nil {
			return nil, "", err
		}
	}
	if err := cloneFrom(ctx, base, template, name); err != nil {
		return nil, "", err
	}
	u, err := url.Parse(base)
	if err != nil {
		return nil, "", fmt.Errorf("parse DATABASE_URL: %w", err)
	}
	u.Path = "/" + name
	cfg, err := pgxpool.ParseConfig(u.String())
	if err != nil {
		return nil, "", fmt.Errorf("parse %s url: %w", name, err)
	}
	cfg.MaxConns = conns
	p, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, "", fmt.Errorf("connect %s: %w", name, err)
	}
	return p, name, nil
}

// own takes the owner lock on name, opening the admin connection and
// dropping the databases of exited test binaries on first use.
func own(ctx context.Context, base, name string) error {
	adminMu.Lock()
	defer adminMu.Unlock()
	if admin == nil {
		c, err := pgx.Connect(ctx, base)
		if err != nil {
			return errors.New("cannot reach Postgres (run `make up`): " + err.Error())
		}
		admin = c
	}
	if _, err := admin.Exec(ctx, `SELECT pg_advisory_lock($1, hashtext($2))`, ownerClass, name); err != nil {
		return fmt.Errorf("own %s: %w", name, err)
	}
	owned[name] = true
	if !swept {
		swept = true
		if err := sweepLocked(ctx); err != nil {
			return err
		}
	}
	return nil
}

// sweepLocked drops test databases nobody owns. Advisory locks are
// re-entrant within a session, so this process's own databases are
// skipped by name.
func sweepLocked(ctx context.Context) error {
	rows, err := admin.Query(ctx, `SELECT datname FROM pg_database WHERE starts_with(datname, $1)`, prefix)
	if err != nil {
		return fmt.Errorf("list test databases: %w", err)
	}
	names, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return fmt.Errorf("list test databases: %w", err)
	}
	for _, n := range names {
		if owned[n] {
			continue
		}
		var free bool
		if err := admin.QueryRow(ctx, `SELECT pg_try_advisory_lock($1, hashtext($2))`, ownerClass, n).Scan(&free); err != nil {
			return fmt.Errorf("check owner of %s: %w", n, err)
		}
		if !free {
			continue // a running test binary's
		}
		_, dropErr := admin.Exec(ctx, `DROP DATABASE IF EXISTS `+pgx.Identifier{n}.Sanitize()+` WITH (FORCE)`)
		if _, err := admin.Exec(ctx, `SELECT pg_advisory_unlock($1, hashtext($2))`, ownerClass, n); err != nil {
			return fmt.Errorf("release %s: %w", n, err)
		}
		if dropErr != nil {
			return fmt.Errorf("drop stale %s: %w", n, dropErr)
		}
	}
	return nil
}

// release drops a database from Fresh and gives up its owner lock.
func release(ctx context.Context, name string) error {
	adminMu.Lock()
	defer adminMu.Unlock()
	_, err := admin.Exec(ctx, `DROP DATABASE IF EXISTS `+pgx.Identifier{name}.Sanitize()+` WITH (FORCE)`)
	if _, uerr := admin.Exec(ctx, `SELECT pg_advisory_unlock($1, hashtext($2))`, ownerClass, name); err == nil {
		err = uerr
	}
	delete(owned, name)
	return err
}

// checkTemplate fails unless the template is migrated as far as the main
// database, so tests never run on an old schema.
func checkTemplate(ctx context.Context, base string) error {
	version := func(dbURL string) (int64, error) {
		c, err := pgx.Connect(ctx, dbURL)
		if err != nil {
			return 0, err
		}
		defer func() { _ = c.Close(ctx) }()
		var v int64
		err = c.QueryRow(ctx, `SELECT coalesce(max(version_id), 0) FROM goose_db_version WHERE is_applied`).Scan(&v)
		return v, err
	}
	main, err := version(base)
	if err != nil {
		return errors.New("cannot read the schema version (run `make up && make migrate`): " + err.Error())
	}
	u, err := url.Parse(base)
	if err != nil {
		return fmt.Errorf("parse DATABASE_URL: %w", err)
	}
	u.Path = "/" + TemplateDB
	// Hold the clone lock: connecting to the template while another
	// process clones it would make that clone fail.
	tmpl, err := withCloneLock(ctx, base, func() (int64, error) { return version(u.String()) })
	if err != nil {
		return errors.New("cannot read the template's schema version (run `make migrate`): " + err.Error())
	}
	if tmpl != main {
		return fmt.Errorf("%s is at migration %d but the main database at %d; run `make migrate`", TemplateDB, tmpl, main)
	}
	return nil
}

func withCloneLock[T any](ctx context.Context, base string, f func() (T, error)) (T, error) {
	var zero T
	conn, err := pgx.Connect(ctx, base)
	if err != nil {
		return zero, err
	}
	defer func() { _ = conn.Close(ctx) }() // also releases the advisory lock
	if _, err := conn.Exec(ctx, `SELECT pg_advisory_lock($1)`, CloneLockKey); err != nil {
		return zero, err
	}
	return f()
}

// Clone creates database name as a copy of TemplateDB on the server of
// baseURL, holding CloneLockKey, and retrying while some other session
// (a template migration, say) is still connected to the template.
func Clone(ctx context.Context, baseURL, name string) error {
	return cloneFrom(ctx, baseURL, TemplateDB, name)
}

func cloneFrom(ctx context.Context, baseURL, template, name string) error {
	sql := `CREATE DATABASE ` + pgx.Identifier{name}.Sanitize() + ` TEMPLATE ` + pgx.Identifier{template}.Sanitize()
	_, err := withCloneLock(ctx, baseURL, func() (struct{}, error) {
		conn, err := pgx.Connect(ctx, baseURL)
		if err != nil {
			return struct{}{}, err
		}
		defer func() { _ = conn.Close(ctx) }()
		for attempt := 0; ; attempt++ {
			_, err = conn.Exec(ctx, sql)
			var pgErr *pgconn.PgError
			if err == nil || !errors.As(err, &pgErr) || pgErr.Code != "55006" || attempt == 50 { // object_in_use
				return struct{}{}, err
			}
			time.Sleep(100 * time.Millisecond)
		}
	})
	if err != nil {
		return errors.New("clone " + template + " (run `make migrate`): " + err.Error())
	}
	return nil
}
