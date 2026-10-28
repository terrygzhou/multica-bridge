// Command migrate applies the bridge's Postgres migrations.
//
// Usage:
//
//	migrate up
//
// The target database is read from BRIDGE_DSN (or DATABASE_URL as a
// fallback), matching the bridge service's configuration.
package main

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"

	"github.com/multica-ai/bridge/internal/migrate"
)

func main() {
	if len(os.Args) != 2 || os.Args[1] != "up" {
		fmt.Fprintln(os.Stderr, "usage: migrate up")
		os.Exit(2)
	}
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "migrate:", err)
		os.Exit(1)
	}
}

func run() error {
	dsn := os.Getenv("BRIDGE_DSN")
	if dsn == "" {
		dsn = os.Getenv("DATABASE_URL")
	}
	if dsn == "" {
		return fmt.Errorf("BRIDGE_DSN or DATABASE_URL must be set")
	}

	db, err := sql.Open("postgres", dsn)
	if err != nil {
		return fmt.Errorf("open postgres: %w", err)
	}
	defer db.Close()
	if err := db.Ping(); err != nil {
		return fmt.Errorf("connect: %w", err)
	}

	// The migrations directory sits next to the module root; resolve it
	// relative to the executable so `go run` and installed binaries both
	// work.
	dir := resolveMigrationsDir()

	runner := migrate.OpenDir(migrate.NewPGExecutor(db), dir)
	ctx := context.Background()
	if err := runner.Up(ctx); err != nil {
		return err
	}
	fmt.Println("migrations applied")
	return nil
}

// resolveMigrationsDir walks up from the executable (or, under `go
// test`, from the working directory) to find the migrations/ folder.
func resolveMigrationsDir() string {
	// Prefer an explicit override for operators running the binary from
	// a different layout.
	if d := os.Getenv("BRIDGE_MIGRATIONS_DIR"); d != "" {
		return d
	}
	exe, err := os.Executable()
	if err != nil {
		return "migrations"
	}
	for parent := filepath.Dir(exe); parent != "/" && parent != "."; parent = filepath.Dir(parent) {
		candidate := filepath.Join(parent, "migrations")
		if isMigrationsDir(candidate) {
			return candidate
		}
	}
	return "migrations"
}

func isMigrationsDir(dir string) bool {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return false
	}
	for _, e := range entries {
		if !e.IsDir() && filepath.Ext(e.Name()) == ".sql" {
			return true
		}
	}
	return false
}
