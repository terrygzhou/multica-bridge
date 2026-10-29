package migrate

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// stubExecutor records every statement it is asked to run so tests can
// assert the SQL the runner would execute, without a database.
type stubExecutor struct {
	applied  []string
	statements []string
}

func (s *stubExecutor) Exec(ctx context.Context, stmt string) error {
	s.statements = append(s.statements, stmt)
	return nil
}

func (s *stubExecutor) LastApplied(ctx context.Context) (string, error) {
	if len(s.applied) == 0 {
		return "", nil
	}
	return s.applied[len(s.applied)-1], nil
}

func (s *stubExecutor) MarkApplied(ctx context.Context, version string) error {
	s.applied = append(s.applied, version)
	return nil
}

func (s *stubExecutor) executed() string {
	return strings.Join(s.statements, ";\n")
}

// migrationsDir returns the module's real migrations directory so the
// test runs the real SQL, not a copy.
func migrationsDir(t *testing.T) string {
	t.Helper()
	dir, err := filepath.Abs("../../migrations")
	if err != nil {
		t.Fatalf("resolve migrations dir: %v", err)
	}
	for _, name := range []string{"001_init.sql", "006_projects_paperclip_project.sql"} {
		if _, err := os.Stat(filepath.Join(dir, name)); err != nil {
			t.Fatalf("migrations/%s not found: %v", name, err)
		}
	}
	return dir
}

// TestUpAppliesAllStatements runs the real migrations/001_init.sql
// through the runner against a stub executor and asserts every expected
// DDL statement lands.
func TestUpAppliesAllStatements(t *testing.T) {
	stub := &stubExecutor{}
	runner := OpenDir(stub, migrationsDir(t))
	if err := runner.Up(context.Background()); err != nil {
		t.Fatalf("Up: %v", err)
	}
	got := stub.executed()

	wantTables := []string{
		"workspaces",
		"members",
		"agent_principals",
		"issue_task_links",
		"projects",
		"workfolder_remotes",
	}
	for _, name := range wantTables {
		if !strings.Contains(got, "CREATE TABLE IF NOT EXISTS "+name+" ") {
			t.Errorf("missing CREATE TABLE %s", name)
		}
	}

	// The return path's idempotency columns (FR-007) and the cross-
	// boundary deadline (FR-009) must exist on the link table.
	if !strings.Contains(got, "last_status_version") {
		t.Error("issue_task_links missing last_status_version column")
	}
	if !strings.Contains(got, "last_return_status") {
		t.Error("issue_task_links missing last_return_status column")
	}
	if !strings.Contains(got, "deadline_at") {
		t.Error("issue_task_links missing deadline_at column")
	}

	// The schema_migrations bookkeeping table must be created first.
	if !strings.HasPrefix(got, "CREATE TABLE IF NOT EXISTS schema_migrations") {
		t.Error("schema_migrations must be created before any migration runs")
	}

	// No foreign keys anywhere in the bridge schema (repo rule).
	if strings.Contains(got, "FOREIGN KEY") {
		t.Error("bridge schema must not declare foreign keys")
	}

	// The "const" fields from data-model.md §1 must be CHECK-constrained.
	if !strings.Contains(got, "CHECK (origin_kind = 'multica')") {
		t.Error("issue_task_links.origin_kind must be CHECK-constrained to 'multica'")
	}
	if !strings.Contains(got, "CHECK (owner_branch_policy = 'one-owner-per-branch')") {
		t.Error("workfolder_remotes.owner_branch_policy must be CHECK-constrained")
	}
}

// TestUpIsIdempotent verifies that a re-run after all versions are
// recorded executes no migration statements — only the idempotent
// schema_migrations DDL.
func TestUpIsIdempotent(t *testing.T) {
	dir := migrationsDir(t)
	ctx := context.Background()

	// First run: nothing applied, everything executes.
	stub := &stubExecutor{}
	runner := OpenDir(stub, dir)
	if err := runner.Up(ctx); err != nil {
		t.Fatalf("first Up: %v", err)
	}

	// Second run: everything recorded, only the schema DDL runs.
	stub2 := &stubExecutor{applied: []string{
		"001_init.sql",
		"002_members_board_user.sql",
		"003_agent_principals_paperclip_agent.sql",
		"004_issue_task_links_origin.sql",
		"005_issue_task_links_paperclip_task.sql",
		"006_projects_paperclip_project.sql",
		"007_issue_task_links_watchdog_fired_at.sql",
	}}
	runner2 := OpenDir(stub2, dir)
	if err := runner2.Up(ctx); err != nil {
		t.Fatalf("second Up: %v", err)
	}
	if len(stub2.statements) != 1 {
		t.Fatalf("re-run executed %d statements, want 1 (only schema_migrations DDL)", len(stub2.statements))
	}
	if !strings.HasPrefix(stub2.statements[0], "CREATE TABLE IF NOT EXISTS schema_migrations") {
		t.Fatalf("re-run ran unexpected statement: %q", stub2.statements[0])
	}
}

// TestConcurrentIndexFilesAreSingleStatement guards AGENTS.md's rule
// that each CREATE INDEX CONCURRENTLY lives in its own single-
// statement migration file.
func TestConcurrentIndexFilesAreSingleStatement(t *testing.T) {
	dir := migrationsDir(t)
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("read dir: %v", err)
	}
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".sql") {
			continue
		}
		data, err := os.ReadFile(filepath.Join(dir, e.Name()))
		if err != nil {
			t.Fatalf("read %s: %v", e.Name(), err)
		}
		stmts := SplitStatements(string(data))
		if strings.Contains(string(data), "INDEX CONCURRENTLY") && len(stmts) != 1 {
			t.Errorf("%s: CONCURRENTLY index files must be single-statement, got %d statements",
				e.Name(), len(stmts))
		}
	}
}

// TestSplitStatements guards the splitter against semicolons inside
// string literals and against comment lines.
func TestSplitStatements(t *testing.T) {
	script := "-- a comment; that is not a statement\n" +
		"CREATE TABLE a (x text);\n" +
		"INSERT INTO a (x) VALUES ('x;y');\n" +
		"INSERT INTO a (x) VALUES ('z');"
	got := SplitStatements(script)
	want := []string{
		"CREATE TABLE a (x text)",
		"INSERT INTO a (x) VALUES ('x;y')",
		"INSERT INTO a (x) VALUES ('z')",
	}
	if len(got) != len(want) {
		t.Fatalf("SplitStatements = %d stmts, want %d: %v", len(got), len(want), got)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("stmt %d = %q, want %q", i, got[i], want[i])
		}
	}
}
