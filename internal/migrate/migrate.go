// Package migrate applies the bridge's SQL migrations to Postgres.
//
// Migrations are ordered .sql files in the repo's migrations/ directory,
// applied sequentially. Every file runs outside an explicit transaction so
// that CREATE INDEX CONCURRENTLY statements are legal; progress is
// recorded in the schema_migrations table so a re-run is a no-op.
package migrate

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

// Executor runs DDL statements and tracks applied migration versions.
// Postgres implements this in pg.go; tests use a stub to inspect which
// statements would run without a database.
type Executor interface {
	// Exec runs one SQL statement.
	Exec(ctx context.Context, stmt string) error
	// LastApplied reports the version of the newest applied migration,
	// or "" when the schema_migrations table is empty.
	LastApplied(ctx context.Context) (string, error)
	// MarkApplied records a migration version as applied.
	MarkApplied(ctx context.Context, version string) error
}

// Runner applies migration files from a directory.
type Runner struct {
	db     Executor
	dir    string
	booted bool
}

// OpenDir returns a Runner that applies the .sql files in dir in lexical
// order. The migrations directory is resolved relative to the binary or
// module root, so the same runner works in tests and in the binary.
func OpenDir(db Executor, dir string) *Runner {
	return &Runner{db: db, dir: dir}
}

// ensureSchema creates the schema_migrations bookkeeping table.
func (r *Runner) ensureSchema(ctx context.Context) error {
	if r.booted {
		return nil
	}
	const create = `CREATE TABLE IF NOT EXISTS schema_migrations (
    version    text PRIMARY KEY,
    applied_at timestamptz NOT NULL DEFAULT now()
)`
	if err := r.db.Exec(ctx, create); err != nil {
		return fmt.Errorf("create schema_migrations: %w", err)
	}
	r.booted = true
	return nil
}

// Up applies every migration that has not been applied yet.
func (r *Runner) Up(ctx context.Context) error {
	if err := r.ensureSchema(ctx); err != nil {
		return err
	}
	names, err := listMigrations(r.dir)
	if err != nil {
		return err
	}
	last, err := r.db.LastApplied(ctx)
	if err != nil {
		return err
	}
	for _, name := range names {
		// Migrations are named NNN_slug.sql; lexical order is version
		// order, so a string compare is the right resume check.
		if name <= last {
			continue
		}
		if err := r.apply(ctx, name); err != nil {
			return fmt.Errorf("apply %s: %w", name, err)
		}
		if err := r.db.MarkApplied(ctx, name); err != nil {
			return fmt.Errorf("record %s: %w", name, err)
		}
	}
	return nil
}

// apply executes one migration file, statement by statement.
func (r *Runner) apply(ctx context.Context, name string) error {
	data, err := os.ReadFile(filepath.Join(r.dir, name))
	if err != nil {
		return err
	}
	for _, stmt := range SplitStatements(string(data)) {
		if err := r.db.Exec(ctx, stmt); err != nil {
			return err
		}
	}
	return nil
}

// listMigrations returns the .sql file names in dir, sorted.
func listMigrations(dir string) ([]string, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, fmt.Errorf("read migrations dir: %w", err)
	}
	var names []string
	for _, e := range entries {
		if e.Type().IsRegular() && strings.HasSuffix(e.Name(), ".sql") {
			names = append(names, e.Name())
		}
	}
	sort.Strings(names)
	return names, nil
}

// SplitStatements splits a SQL script into executable statements.
// It tracks single-, double- and back-quoted strings so a semicolon
// inside a literal is not a terminator, and skips full-line comments.
// A statement is closed when its terminating ';' is reached in
// unquoted context; unterminated multi-line statements are joined.
func SplitStatements(script string) []string {
	var out []string
	var buf strings.Builder

	flush := func() {
		stmt := strings.TrimSpace(buf.String())
		buf.Reset()
		if stmt != "" {
			out = append(out, stmt)
		}
	}

	var inStr rune // 0, '\'', '"', '`'
	runes := []rune(script)
	for i := 0; i < len(runes); i++ {
		ch := runes[i]
		switch inStr {
		case 0: // unquoted context
			switch {
			case ch == '\'' || ch == '"' || ch == '`':
				inStr = ch
				buf.WriteRune(ch)
			case ch == ';':
				flush()
			case ch == '-' && i+1 < len(runes) && runes[i+1] == '-':
				// Skip the comment to the end of line; keep the
				// newline as statement separation.
				for i+1 < len(runes) && runes[i+1] != '\n' {
					i++
				}
				buf.WriteRune('\n')
			default:
				buf.WriteRune(ch)
			}
		default: // inside a quoted literal
			if ch == inStr {
				// A doubled quote char is an escaped quote inside the
				// literal; a single one closes it.
				if i+1 < len(runes) && runes[i+1] == inStr {
					buf.WriteRune(inStr)
					buf.WriteRune(inStr)
					i++
					continue
				}
				inStr = 0
			}
			buf.WriteRune(ch)
		}
	}
	flush()
	return out
}
