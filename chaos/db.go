package chaos

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// TemplateDB is the database each seed's database is cloned from. `make
// migrate` creates it (CreateTemplate) and migrates it with goose, like the
// main database.
const TemplateDB = "ledgerline_chaos_template"

// withDB returns base with its database name replaced by name.
func withDB(base, name string) (string, error) {
	u, err := url.Parse(base)
	if err != nil {
		return "", fmt.Errorf("chaos: parse database url: %w", err)
	}
	u.Path = "/" + name
	return u.String(), nil
}

// CreateTemplate creates TemplateDB on the server of baseURL if it does
// not exist yet. Migrating it is left to goose.
func CreateTemplate(ctx context.Context, baseURL string) error {
	conn, err := pgx.Connect(ctx, baseURL)
	if err != nil {
		return fmt.Errorf("chaos: connect: %w", err)
	}
	defer func() { _ = conn.Close(ctx) }()
	_, err = conn.Exec(ctx, `CREATE DATABASE `+pgx.Identifier{TemplateDB}.Sanitize())
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == "42P04" { // duplicate_database
		return nil
	}
	if err != nil {
		return fmt.Errorf("chaos: create %s: %w", TemplateDB, err)
	}
	return nil
}

// checkTemplate fails unless TemplateDB is migrated to the newest file in
// migrationsDir, so a stale template never runs a seed on an old schema.
func checkTemplate(ctx context.Context, baseURL, migrationsDir string) error {
	want, err := newestMigration(migrationsDir)
	if err != nil {
		return err
	}
	u, err := withDB(baseURL, TemplateDB)
	if err != nil {
		return err
	}
	conn, err := pgx.Connect(ctx, u)
	if err != nil {
		return fmt.Errorf("chaos: connect to %s (run `make migrate`): %w", TemplateDB, err)
	}
	// Close before any clone: CREATE DATABASE … TEMPLATE needs the template
	// to have no sessions.
	defer func() { _ = conn.Close(ctx) }()
	var got *int64
	err = conn.QueryRow(ctx, `SELECT max(version_id) FROM goose_db_version WHERE is_applied`).Scan(&got)
	if err != nil {
		return fmt.Errorf("chaos: read %s schema version (run `make migrate`): %w", TemplateDB, err)
	}
	if got == nil || *got != want {
		v := "none"
		if got != nil {
			v = strconv.FormatInt(*got, 10)
		}
		return fmt.Errorf("chaos: %s is at migration %s, want %d: run `make migrate`", TemplateDB, v, want)
	}
	return nil
}

// newestMigration returns the highest version among goose's NNNNN_*.sql
// files in dir.
func newestMigration(dir string) (int64, error) {
	files, err := filepath.Glob(filepath.Join(dir, "*.sql"))
	if err != nil || len(files) == 0 {
		return 0, fmt.Errorf("chaos: no migrations in %s", dir)
	}
	var versions []int64
	for _, f := range files {
		prefix, _, ok := strings.Cut(filepath.Base(f), "_")
		if !ok {
			continue
		}
		v, err := strconv.ParseInt(prefix, 10, 64)
		if err == nil {
			versions = append(versions, v)
		}
	}
	if len(versions) == 0 {
		return 0, fmt.Errorf("chaos: no versioned migrations in %s", dir)
	}
	slices.Sort(versions)
	return versions[len(versions)-1], nil
}

// RepoRoot returns the nearest directory at or above the working directory
// that holds go.mod.
func RepoRoot() (string, error) {
	dir, err := os.Getwd()
	if err != nil {
		return "", err
	}
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir, nil
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return "", errors.New("chaos: go.mod not found above the working directory")
		}
		dir = parent
	}
}

// cloneMu serialises clones: Postgres refuses CREATE DATABASE … TEMPLATE
// while another session uses the template, and a concurrent clone counts.
var cloneMu sync.Mutex

// cloneLockKey is the session advisory lock held around every clone, so
// that clones from other processes (testdb.Fresh in other test binaries,
// key testdb.CloneLockKey) never run at the same time as ours.
const cloneLockKey = 0x1ed6e71e

// cloneDB creates database name as a copy of TemplateDB.
func cloneDB(ctx context.Context, baseURL, name string) error {
	cloneMu.Lock()
	defer cloneMu.Unlock()
	conn, err := pgx.Connect(ctx, baseURL)
	if err != nil {
		return fmt.Errorf("chaos: connect: %w", err)
	}
	defer func() { _ = conn.Close(ctx) }() // also releases the advisory lock
	if _, err := conn.Exec(ctx, `SELECT pg_advisory_lock($1)`, cloneLockKey); err != nil {
		return fmt.Errorf("chaos: clone lock: %w", err)
	}
	if _, err := conn.Exec(ctx, `CREATE DATABASE `+pgx.Identifier{name}.Sanitize()+
		` TEMPLATE `+pgx.Identifier{TemplateDB}.Sanitize()); err != nil {
		return fmt.Errorf("chaos: clone %s: %w", name, err)
	}
	return nil
}

// dropDB drops database name, closing any session left on it.
func dropDB(ctx context.Context, baseURL, name string) error {
	conn, err := pgx.Connect(ctx, baseURL)
	if err != nil {
		return fmt.Errorf("chaos: connect: %w", err)
	}
	defer func() { _ = conn.Close(ctx) }()
	if _, err := conn.Exec(ctx, `DROP DATABASE IF EXISTS `+pgx.Identifier{name}.Sanitize()+` WITH (FORCE)`); err != nil {
		return fmt.Errorf("chaos: drop %s: %w", name, err)
	}
	return nil
}
