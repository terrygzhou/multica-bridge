package forward

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/multica-ai/bridge/internal/health"
	"github.com/multica-ai/bridge/internal/mcp"
	"github.com/multica-ai/bridge/internal/tenant"
)

// fakeGateway is a test stub for the MCP gateway that records every
// tools/call and returns canned results. It stands in for *mcp.Client.
type fakeGateway struct {
	mu    sync.Mutex
	calls []string
	// taskExists reports whether read_task finds an existing task for
	// the given originId.
	taskExists func(originID string) bool
	// createdTaskID is the task id returned by create_task.
	createdTaskID string
	// failCreate, when true, makes paperclip_create_task return a
	// transient error (simulating a 5xx gateway failure).
	failCreate bool
}

// record records a tools/call by name.
func (g *fakeGateway) record(name string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.calls = append(g.calls, name)
}

func (g *fakeGateway) callsFor(name string) int {
	g.mu.Lock()
	defer g.mu.Unlock()
	n := 0
	for _, c := range g.calls {
		if c == name {
			n++
		}
	}
	return n
}

// CallToolWithOrigin implements the gateway stub for *mcp.Client methods
// used by the forward dispatcher.
func (g *fakeGateway) CallToolWithOrigin(name string, args map[string]any, issueID string) (json.RawMessage, error) {
	g.record(name)
	switch name {
	case "paperclip_read_task":
		originID := args["originId"].(string)
		if g.taskExists != nil && g.taskExists(originID) {
			return json.Marshal(map[string]string{"taskId": "task-existing-" + originID})
		}
		return nil, nil // no task found
	case "paperclip_create_task":
		if g.failCreate {
			return nil, errors.New("create_task: gateway 500")
		}
		return json.Marshal(map[string]string{"taskId": g.createdTaskID})
	case "events_subscribe":
		return json.Marshal(map[string]bool{"ok": true})
	default:
		return nil, &mcp.PermanentError{Message: "unknown tool: " + name}
	}
}

// CallTool is unused by the dispatcher but required if the Service is
// ever typed against *mcp.Client.
func (g *fakeGateway) CallTool(name string, args map[string]any) (json.RawMessage, error) {
	return g.CallToolWithOrigin(name, args, "")
}

// memStore is an in-memory LinkStore.
type memStore struct {
	mu    sync.Mutex
	rows  []LinkRow
	byIss map[string]*LinkRow
}

func newMemStore() *memStore {
	return &memStore{byIss: map[string]*LinkRow{}}
}

func (s *memStore) GetByIssue(ctx context.Context, issueID string) (*LinkRow, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if row, ok := s.byIss[issueID]; ok {
		cp := *row
		return &cp, nil
	}
	return nil, nil
}

func (s *memStore) Insert(ctx context.Context, row LinkRow) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.rows = append(s.rows, row)
	cp := row
	s.byIss[row.MulticaIssueID] = &cp
	return nil
}

func (s *memStore) Fire(ctx context.Context, row LinkRow) error {
	// No-op in the test fake; the production store sets
	// issue_task_links.watchdog_fired_at.
	return nil
}

// TestDispatch_CreatesTaskSubscriptionAndLink exercises the happy path:
// a first dispatch creates exactly one Paperclip task, one subscription,
// and one link row (T012 / Quickstart A).
func TestDispatch_CreatesTaskSubscriptionAndLink(t *testing.T) {
	gw := &fakeGateway{
		createdTaskID: "task-1",
		taskExists:    func(string) bool { return false },
	}
	store := newMemStore()
	creds := &tenant.Issuer{Secret: []byte("test-secret")}

	svc := New(Service{
		Gateway:     gw,
		Links:       store,
		Credentials: creds,
		Now:         func() time.Time { return time.Unix(1000, 0) },
		Deadline:    24 * time.Hour,
		Ingress:     IngressConfig{URL: "https://ingress.example/events", Secret: "whsec_test"},
	})

	ticket := Ticket{Workspace: "ws1", IssueID: "issue-1", Title: "T", Body: "B", ProjectID: "proj1"}
	agent := AgentPrincipal{AgentID: "agent-1", CompanyID: "co-1", ProjectID: "proj-p", WorkFolder: "wf"}

	res, err := svc.Dispatch(context.Background(), ticket, agent)
	if err != nil {
		t.Fatalf("dispatch: %v", err)
	}
	if res.TaskID != "task-1" {
		t.Errorf("taskID = %q, want task-1", res.TaskID)
	}
	if res.Reused {
		t.Errorf("reused = true, want false (first dispatch)")
	}
	if n := gw.callsFor("paperclip_create_task"); n != 1 {
		t.Errorf("create_task calls = %d, want 1", n)
	}
	if n := gw.callsFor("events_subscribe"); n != 1 {
		t.Errorf("events_subscribe calls = %d, want 1", n)
	}
	if n := len(store.rows); n != 1 {
		t.Errorf("link rows = %d, want 1", n)
	}
	// The link row must carry deadline_at.
	wantDL := time.Unix(1000, 0).Add(24 * time.Hour)
	if !store.rows[0].DeadlineAt.Equal(wantDL) {
		t.Errorf("deadline_at = %v, want %v", store.rows[0].DeadlineAt, wantDL)
	}
	if store.rows[0].OriginKind != "multica" || store.rows[0].OriginID != "issue-1" {
		t.Errorf("origin markers = (%q,%q), want (multica, issue-1)",
			store.rows[0].OriginKind, store.rows[0].OriginID)
	}
}

// TestDispatch_ReDispatchCreatesNoNewTask exercises the dedup invariant:
// a second dispatch for the same issue reuses the existing task and
// creates NO new task (T012 / Quickstart A re-dispatch).
func TestDispatch_ReDispatchCreatesNoNewTask(t *testing.T) {
	// Simulate the second dispatch: the task already exists from the
	// first dispatch.
	gw := &fakeGateway{
		createdTaskID: "task-1",
		taskExists:    func(string) bool { return true }, // dedup hit
	}
	store := newMemStore()
	creds := &tenant.Issuer{Secret: []byte("test-secret")}

	svc := New(Service{
		Gateway:     gw,
		Links:       store,
		Credentials: creds,
		Now:         func() time.Time { return time.Unix(2000, 0) },
		Deadline:    24 * time.Hour,
		Ingress:     IngressConfig{URL: "https://ingress.example/events", Secret: "whsec_test"},
	})

	ticket := Ticket{Workspace: "ws1", IssueID: "issue-1", Title: "T", Body: "B", ProjectID: "proj1"}
	agent := AgentPrincipal{AgentID: "agent-1", CompanyID: "co-1", ProjectID: "proj-p", WorkFolder: "wf"}

	res, err := svc.Dispatch(context.Background(), ticket, agent)
	if err != nil {
		t.Fatalf("dispatch: %v", err)
	}
	if !res.Reused {
		t.Errorf("reused = false, want true (dedup hit)")
	}
	if res.TaskID != "task-existing-issue-1" {
		t.Errorf("taskID = %q, want task-existing-issue-1", res.TaskID)
	}
	// The dedup path must NOT create a new task.
	if n := gw.callsFor("paperclip_create_task"); n != 0 {
		t.Errorf("create_task calls = %d, want 0 (dedup hit)", n)
	}
	// A re-subscription is allowed (idempotent), so events_subscribe may be 1.
	// But no second create_task.
}

// TestDispatch_Counters_New verifies that a first dispatch records a "new"
// forward outcome (new=true, reused=false, failed=false).
func TestDispatch_Counters_New(t *testing.T) {
	gw := &fakeGateway{
		createdTaskID: "task-1",
		taskExists:    func(string) bool { return false },
	}
	store := newMemStore()
	creds := &tenant.Issuer{Secret: []byte("test-secret")}
	c := health.NewCounters()

	svc := New(Service{
		Gateway:     gw,
		Links:       store,
		Credentials: creds,
		Now:         func() time.Time { return time.Unix(1000, 0) },
		Deadline:    24 * time.Hour,
		Ingress:     IngressConfig{URL: "https://ingress.example/events", Secret: "whsec_test"},
		Counters:    c,
	})

	ticket := Ticket{Workspace: "ws1", IssueID: "issue-1", Title: "T", Body: "B", ProjectID: "proj1"}
	agent := AgentPrincipal{AgentID: "agent-1", CompanyID: "co-1", ProjectID: "proj-p", WorkFolder: "wf"}

	_, err := svc.Dispatch(context.Background(), ticket, agent)
	if err != nil {
		t.Fatalf("dispatch: %v", err)
	}
	s := c.Snapshot()
	if s.Dispatch.Created != 1 {
		t.Errorf("Dispatch.Created = %d, want 1", s.Dispatch.Created)
	}
	if s.Dispatch.Reused != 0 {
		t.Errorf("Dispatch.Reused = %d, want 0", s.Dispatch.Reused)
	}
	if s.Dispatch.Failed != 0 {
		t.Errorf("Dispatch.Failed = %d, want 0", s.Dispatch.Failed)
	}
}

// TestDispatch_Counters_Reuse verifies that a dedup-hit dispatch records a
// "reused" forward outcome (new=false, reused=true, failed=false).
func TestDispatch_Counters_Reuse(t *testing.T) {
	gw := &fakeGateway{
		createdTaskID: "task-1",
		taskExists:    func(string) bool { return true }, // dedup hit
	}
	store := newMemStore()
	creds := &tenant.Issuer{Secret: []byte("test-secret")}
	c := health.NewCounters()

	svc := New(Service{
		Gateway:     gw,
		Links:       store,
		Credentials: creds,
		Now:         func() time.Time { return time.Unix(2000, 0) },
		Deadline:    24 * time.Hour,
		Ingress:     IngressConfig{URL: "https://ingress.example/events", Secret: "whsec_test"},
		Counters:    c,
	})

	ticket := Ticket{Workspace: "ws1", IssueID: "issue-1", Title: "T", Body: "B", ProjectID: "proj1"}
	agent := AgentPrincipal{AgentID: "agent-1", CompanyID: "co-1", ProjectID: "proj-p", WorkFolder: "wf"}

	_, err := svc.Dispatch(context.Background(), ticket, agent)
	if err != nil {
		t.Fatalf("dispatch: %v", err)
	}
	s := c.Snapshot()
	if s.Dispatch.Created != 0 {
		t.Errorf("Dispatch.Created = %d, want 0", s.Dispatch.Created)
	}
	if s.Dispatch.Reused != 1 {
		t.Errorf("Dispatch.Reused = %d, want 1", s.Dispatch.Reused)
	}
	if s.Dispatch.Failed != 0 {
		t.Errorf("Dispatch.Failed = %d, want 0", s.Dispatch.Failed)
	}
}

// TestDispatch_Counters_Failed verifies that a failed dispatch records a
// "failed" forward outcome (new=false, reused=false, failed=true).
func TestDispatch_Counters_Failed(t *testing.T) {
	gw := &fakeGateway{
		createdTaskID: "task-1",
		taskExists:    func(string) bool { return false },
	}
	store := newMemStore()
	creds := &tenant.Issuer{Secret: []byte("test-secret")}
	c := health.NewCounters()

	// Override the gateway to fail on create_task.
	gw.calls = nil // reset
	gw.failCreate = true

	svc := New(Service{
		Gateway:     gw,
		Links:       store,
		Credentials: creds,
		Now:         func() time.Time { return time.Unix(1000, 0) },
		Deadline:    24 * time.Hour,
		Ingress:     IngressConfig{URL: "https://ingress.example/events", Secret: "whsec_test"},
		Counters:    c,
	})

	ticket := Ticket{Workspace: "ws1", IssueID: "issue-1", Title: "T", Body: "B", ProjectID: "proj1"}
	agent := AgentPrincipal{AgentID: "agent-1", CompanyID: "co-1", ProjectID: "proj-p", WorkFolder: "wf"}

	_, err := svc.Dispatch(context.Background(), ticket, agent)
	if err == nil {
		t.Fatal("expected an error from a failed create_task, got nil")
	}
	s := c.Snapshot()
	if s.Dispatch.Failed != 1 {
		t.Errorf("Dispatch.Failed = %d, want 1", s.Dispatch.Failed)
	}
	if s.Dispatch.Created != 0 {
		t.Errorf("Dispatch.Created = %d, want 0", s.Dispatch.Created)
	}
	if s.Dispatch.Reused != 0 {
		t.Errorf("Dispatch.Reused = %d, want 0", s.Dispatch.Reused)
	}
}

// TestDispatch_NilCounters verifies that a nil Counters pointer is safe
// across all dispatch paths (no panic).
func TestDispatch_NilCounters(t *testing.T) {
	gw := &fakeGateway{
		createdTaskID: "task-1",
		taskExists:    func(string) bool { return false },
	}
	store := newMemStore()
	creds := &tenant.Issuer{Secret: []byte("test-secret")}

	svc := New(Service{
		Gateway:     gw,
		Links:       store,
		Credentials: creds,
		Now:         func() time.Time { return time.Unix(1000, 0) },
		Deadline:    24 * time.Hour,
		Ingress:     IngressConfig{URL: "https://ingress.example/events", Secret: "whsec_test"},
		Counters:    nil, // nil-safe path
	})

	ticket := Ticket{Workspace: "ws1", IssueID: "issue-1", Title: "T", Body: "B", ProjectID: "proj1"}
	agent := AgentPrincipal{AgentID: "agent-1", CompanyID: "co-1", ProjectID: "proj-p", WorkFolder: "wf"}

	if _, err := svc.Dispatch(context.Background(), ticket, agent); err != nil {
		t.Fatalf("dispatch with nil counters: %v", err)
	}
}
