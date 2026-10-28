package migrate

import (
	"context"
	"database/sql"
	"fmt"

	_ "github.com/lib/pq"
)

// PGExecutor adapts *sql.DB to the Executor interface. Each statement
// runs in its own autocommit transaction so that
// CREATE INDEX CONCURRENTLY is legal; a per-statement session can never
// hold a transaction across a concurrent build.
type PGExecutor struct {
	db *sql.DB
}

// NewPGExecutor wraps an open Postgres handle.
func NewPGExecutor(db *sql.DB) *PGExecutor {
	return &PGExecutor{db: db}
}

// Exec runs one statement, autocommitting it.
func (e *PGExecutor) Exec(ctx context.Context, stmt string) error {
	if _, err := e.db.ExecContext(ctx, stmt); err != nil {
		return fmt.Errorf("exec %s...: %w", prefix(stmt), err)
	}
	return nil
}

// LastApplied returns the newest version in schema_migrations.
func (e *PGExecutor) LastApplied(ctx context.Context) (string, error) {
	row := e.db.QueryRowContext(ctx,
		"SELECT version FROM schema_migrations ORDER BY version DESC LIMIT 1")
	var version string
	if err := row.Scan(&version); err != nil {
		if err == sql.ErrNoRows {
			return "", nil
		}
		return "", err
	}
	return version, nil
}

// MarkApplied records a version, upserting so a crash-retry is safe.
func (e *PGExecutor) MarkApplied(ctx context.Context, version string) error {
	_, err := e.db.ExecContext(ctx, `
		INSERT INTO schema_migrations (version)
		VALUES ($1)
		ON CONFLICT (version) DO NOTHING
	`, version)
	return err
}

// prefix keeps error messages short and scannable.
func prefix(stmt string) string {
	s := stmt
	if len(s) > 40 {
		s = s[:40]
	}
	return s
}
