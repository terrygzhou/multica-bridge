package dirsync

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/multica-ai/bridge/internal/mcp"
)

// --- test doubles ---------------------------------------------------------

// member is one row of the fake Multica member source.
type member struct {
	ID   string
	Name string
}

// agentPrincipal is one row of the fake Multica agent-principal source.
type agentPrincipal struct {
	ID   string
	Name string
}

// fakeMultica is the in-memory Multica directory source for tests.
type fakeMultica struct {
	mu     sync.Mutex
	members   []MulticaMember
	agents    []MulticaAgentPrincipal
}

// Members implements MulticaSource.
func (f *fakeMultica) Members(workspaceID string) ([]MulticaMember, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]MulticaMember, len(f.members))
	copy(out, f.members)
	return out, nil
}

// AgentPrincipals implements MulticaSource.
func (f *fakeMultica) AgentPrincipals(workspaceID string) ([]MulticaAgentPrincipal, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]MulticaAgentPrincipal, len(f.agents))
	copy(out, f.agents)
	return out, nil
}

// removeMember drops a member from the source (leave simulation).
func (f *fakeMultica) removeMember(id string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	kept := f.members[:0]
	for _, m := range f.members {
		if m.ID != id {
			kept = append(kept, m)
		}
	}
	f.members = kept
}

// stubGateway emulates Paperclip's public MCP gateway for the directory
// surface: it records every tools/call and scripts per-tool results so
// create responses are idempotent (1:1 invariant, FR-002/003).
type stubGateway struct {
	mu         sync.Mutex
	seenCalls  []SeenCall
	boardsSeen map[string]bool
	agentsSeen map[string]bool
}

// SeenCall records one tools/call the stub handled.
type SeenCall struct {
	Tool   string
	Params map[string]any
}

func newStubGateway(t *testing.T, gw *stubGateway) string {
	t.Helper()
	mux := http.NewServeMux()
	mux.HandleFunc("/mcp", func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		var req struct {
			Method string `json:"method"`
			Params struct {
				Name      string          `json:"name"`
				Arguments json.RawMessage `json:"arguments"`
			} `json:"params"`
		}
		if err := json.Unmarshal(body, &req); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		var args map[string]any
		_ = json.Unmarshal(req.Params.Arguments, &args)

		gw.mu.Lock()
		gw.seenCalls = append(gw.seenCalls, SeenCall{Tool: req.Params.Name, Params: args})
		gw.mu.Unlock()

		result, ok := gw.handle(req.Params.Name, args)
		if !ok {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		// Streamable-HTTP: JSON-RPC envelope with the tool result payload.
		env, _ := json.Marshal(map[string]any{
			"jsonrpc": "2.0",
			"id":      1,
			"result":  json.RawMessage(result),
		})
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(env)
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv.URL
}

// handle scripts per-tool results for the directory-sync surface.
func (gw *stubGateway) handle(tool string, args map[string]any) (string, bool) {
	gw.mu.Lock()
	defer gw.mu.Unlock()
	switch tool {
	case "paperclip_ensure_board_user":
		name, _ := args["name"].(string)
		id, _ := args["boardUserId"].(string)
		if id == "" {
			// Deterministic fresh id when the caller has no mapping yet.
			id = "pc_user_" + name
		}
		gw.boardsSeen[id] = true
		return `{"boardUserId":"` + id + `","companyId":"` + getString(args, "companyId") + `","status":"active"}`, true
	case "paperclip_suspending_board_user":
		id, _ := args["boardUserId"].(string)
		if !gw.boardsSeen[id] {
			return ``, false
		}
		return `{"boardUserId":"` + id + `","status":"suspended"}`, true
	case "paperclip_create_agent":
		company, _ := args["companyId"].(string)
		agent, _ := args["name"].(string)
		id := "pc_agent_" + company + "_" + agent
		gw.agentsSeen[id] = true
		return `{"agentId":"` + id + `","companyId":"` + company + `","actorType":"agent"}`, true
	}
	return ``, false
}

func getString(m map[string]any, k string) string {
	v, _ := m[k].(string)
	return v
}

// --- store ----------------------------------------------------------------

// newInMemoryStore returns an in-memory Store for tests, per the T010
// done-def (stubbed Paperclip gateway + fake Multica source + in-memory DB).
func newInMemoryStore() *InMemoryStore {
	s, err := NewInMemoryStore()
	if err != nil {
		panic(err)
	}
	return s
}

// --- tests ----------------------------------------------------------------

// TestSync_MembersAreOneToOne asserts the happy 1:1 sync: every Multica
// member gets exactly one Paperclip board user, and the members table
// reflects 1:1 correspondence (FR-002).
func TestSync_MembersAreOneToOne(t *testing.T) {
	gw := &stubGateway{boardsSeen: map[string]bool{}, agentsSeen: map[string]bool{}}
	url := newStubGateway(t, gw)

	mc := &fakeMultica{members: []MulticaMember{
		{ID: "m1", Name: "Alice"},
		{ID: "m2", Name: "Bob"},
	}}

	store := newInMemoryStore()
	client := mcp.NewClient(mcp.ClientConfig{
		Gateway: url + "/mcp",
		Token:   "pc_token_test",
		Backoff: time.Millisecond,
	})

	svc := New(Service{
		Source:  mc,
		Store:   store,
		Gateway: client,
	})

	if err := svc.Sync(context.Background(), "ws_1", "pc_company_1"); err != nil {
		t.Fatalf("sync: %v", err)
	}

	got, err := store.Members(context.Background(), "ws_1")
	if err != nil {
		t.Fatalf("members: %v", err)
	}
	if len(got) != len(mc.members) {
		t.Fatalf("members rows = %d, want %d (1:1)", len(got), len(mc.members))
	}
	for _, row := range got {
		if row.Status != "active" {
			t.Errorf("member %s status = %q, want active", row.MulticaMemberID, row.Status)
		}
	}

	// 1:1: the stub must have been told to create exactly one board user
	// per member (no duplicates across members).
	gw.mu.Lock()
	creates := 0
	for _, c := range gw.seenCalls {
		if c.Tool == "paperclip_ensure_board_user" {
			creates++
		}
	}
	gw.mu.Unlock()
	if creates != len(mc.members) {
		t.Errorf("board-user creates = %d, want %d (1:1)", creates, len(mc.members))
	}
}

// TestSync_RemovedMemberSuspendedNotDeleted asserts suspend-not-delete on
// leave (US-1 acceptance 3): a member who leaves the Multica workspace
// leaves its board user suspended, never deleted; the members row is kept.
func TestSync_RemovedMemberSuspendedNotDeleted(t *testing.T) {
	gw := &stubGateway{boardsSeen: map[string]bool{}, agentsSeen: map[string]bool{}}
	url := newStubGateway(t, gw)

	mc := &fakeMultica{members: []MulticaMember{
		{ID: "m1", Name: "Alice"},
		{ID: "m2", Name: "Bob"},
	}}

	store := newInMemoryStore()
	client := mcp.NewClient(mcp.ClientConfig{
		Gateway: url + "/mcp",
		Token:   "pc_token_test",
		Backoff: time.Millisecond,
	})
	svc := New(Service{
		Source:  mc,
		Store:   store,
		Gateway: client,
	})

	// Initial sync: both members map to board users.
	if err := svc.Sync(context.Background(), "ws_1", "pc_company_1"); err != nil {
		t.Fatalf("first sync: %v", err)
	}

	// Alice leaves the workspace.
	mc.removeMember("m1")

	// Run maintenance again.
	if err := svc.Sync(context.Background(), "ws_1", "pc_company_1"); err != nil {
		t.Fatalf("second sync: %v", err)
	}

	rows, err := store.Members(context.Background(), "ws_1")
	if err != nil {
		t.Fatalf("members: %v", err)
	}
	// The departed member's row must still exist (suspend, not delete).
	byID := map[string]MemberRow{}
	for _, r := range rows {
		byID[r.MulticaMemberID] = r
	}
	alice, ok := byID["m1"]
	if !ok {
		t.Fatalf("departed member m1 row was deleted; suspend-not-delete violated")
	}
	if alice.Status != "suspended" {
		t.Errorf("departed member m1 status = %q, want suspended", alice.Status)
	}
	// The surviving member stays active.
	bob := byID["m2"]
	if bob.Status != "active" {
		t.Errorf("surviving member m2 status = %q, want active", bob.Status)
	}

	// The stub must have received a suspend call for Alice's board user
	// and never a delete.
	gw.mu.Lock()
	suspended, deleted := false, false
	for _, c := range gw.seenCalls {
		switch c.Tool {
		case "paperclip_suspending_board_user":
			if id := getString(c.Params, "boardUserId"); id == boardUserOf(alice) {
				suspended = true
			}
		case "paperclip_delete_board_user":
			deleted = true
		}
	}
	gw.mu.Unlock()
	if deleted {
		t.Error("a board user was deleted; suspend-not-delete violated")
	}
	if !suspended {
		t.Error("no suspend call issued for the departed member's board user")
	}
}

// boardUserOf is a tiny helper to read a stored member row's board user id.
func boardUserOf(m MemberRow) string { return m.PaperclipBoardUserID }

// TestSync_AgentPrincipalsMapToDedicatedCompanyRestrictedAgents asserts
// each agent principal maps to a dedicated Paperclip agent scoped to the
// workspace's company (FR-003).
func TestSync_AgentPrincipalsMapToDedicatedCompanyRestrictedAgents(t *testing.T) {
	gw := &stubGateway{boardsSeen: map[string]bool{}, agentsSeen: map[string]bool{}}
	url := newStubGateway(t, gw)

	mc := &fakeMultica{
		members: []MulticaMember{{ID: "m1", Name: "Alice"}},
		agents:  []MulticaAgentPrincipal{{ID: "a1", Name: "Reviewer"}, {ID: "a2", Name: "Coder"}},
	}

	store := newInMemoryStore()
	client := mcp.NewClient(mcp.ClientConfig{
		Gateway: url + "/mcp",
		Token:   "pc_token_test",
		Backoff: time.Millisecond,
	})
	svc := New(Service{
		Source:  mc,
		Store:   store,
		Gateway: client,
	})

	if err := svc.Sync(context.Background(), "ws_1", "pc_company_1"); err != nil {
		t.Fatalf("sync: %v", err)
	}

	rows, err := store.AgentPrincipals(context.Background(), "ws_1")
	if err != nil {
		t.Fatalf("agent_principals: %v", err)
	}
	if len(rows) != len(mc.agents) {
		t.Fatalf("agent_principals rows = %d, want %d (1:1)", len(rows), len(mc.agents))
	}
	byID := map[string]AgentRow{}
	for _, r := range rows {
		byID[r.MulticaAgentID] = r
	}
	for _, a := range mc.agents {
		row, ok := byID[a.ID]
		if !ok {
			t.Errorf("agent principal %s has no mapping row", a.ID)
			continue
		}
		if row.PaperclipAgentID == "" {
			t.Errorf("agent %s has empty paperclip_agent_id", a.ID)
		}
		if row.TokenRef == "" {
			t.Errorf("agent %s has empty token_ref (encrypted OAuth refresh token handle required)", a.ID)
		}
	}

	// The dedicated agent must be scoped to the workspace's company:
	// every create_agent call carries the company.
	gw.mu.Lock()
	for _, c := range gw.seenCalls {
		if c.Tool == "paperclip_create_agent" {
			if company := getString(c.Params, "companyId"); company != "pc_company_1" {
				t.Errorf("create_agent company = %q, want pc_company_1 (company-restricted)", company)
			}
		}
	}
	gw.mu.Unlock()
}

// TestSync_TablesAreOneToOne is the done-def correspondence assertion:
// after a sync run, members and agent_principals are each in 1:1
// correspondence with their Paperclip counterparts and with the source
// directory.
func TestSync_TablesAreOneToOne(t *testing.T) {
	gw := &stubGateway{boardsSeen: map[string]bool{}, agentsSeen: map[string]bool{}}
	url := newStubGateway(t, gw)

	mc := &fakeMultica{
		members: []MulticaMember{{ID: "m1", Name: "Alice"}, {ID: "m2", Name: "Bob"}},
		agents:  []MulticaAgentPrincipal{{ID: "a1", Name: "Reviewer"}},
	}

	store := newInMemoryStore()
	client := mcp.NewClient(mcp.ClientConfig{
		Gateway: url + "/mcp",
		Token:   "pc_token_test",
		Backoff: time.Millisecond,
	})
	svc := New(Service{
		Source:  mc,
		Store:   store,
		Gateway: client,
	})

	if err := svc.Sync(context.Background(), "ws_1", "pc_company_1"); err != nil {
		t.Fatalf("sync: %v", err)
	}

	members, err := store.Members(context.Background(), "ws_1")
	if err != nil {
		t.Fatalf("members: %v", err)
	}
	agents, err := store.AgentPrincipals(context.Background(), "ws_1")
	if err != nil {
		t.Fatalf("agents: %v", err)
	}

	// 1:1 with the source directory.
	if len(members) != len(mc.members) {
		t.Errorf("members rows = %d, want %d", len(members), len(mc.members))
	}
	if len(agents) != len(mc.agents) {
		t.Errorf("agent rows = %d, want %d", len(agents), len(mc.agents))
	}

	// Distinct Paperclip ids across rows (no two members share a board
	// user).
	seen := map[string]bool{}
	for _, m := range members {
		if m.PaperclipBoardUserID == "" {
			t.Errorf("member %s has empty board user id", m.MulticaMemberID)
		}
		if seen[m.PaperclipBoardUserID] {
			t.Errorf("board user %s mapped to more than one member (1:1 violated)", m.PaperclipBoardUserID)
		}
		seen[m.PaperclipBoardUserID] = true
	}
}
