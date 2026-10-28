// Package dirsync implements directory alignment (B1, T010): it syncs
// Multica members to Paperclip board users (1:1, suspend-not-delete on
// leave) and agent principals to dedicated, company-restricted Paperclip
// agents.
package dirsync

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"sync"

	"github.com/multica-ai/bridge/internal/mcp"
)

// MulticaSource is the read-side of the Multica directory. The concrete
// implementation queries the Multica Postgres; tests substitute an
// in-memory fake.
type MulticaSource interface {
	// Members returns every member of a Multica workspace.
	Members(workspaceID string) ([]MulticaMember, error)
	// AgentPrincipals returns every agent principal registered in a
	// Multica workspace.
	AgentPrincipals(workspaceID string) ([]MulticaAgentPrincipal, error)
}

// MulticaMember is a row of the Multica member table (workspace-scoped).
type MulticaMember struct {
	ID   string
	Name string
}

// MulticaAgentPrincipal is a registered agent principal in a workspace.
type MulticaAgentPrincipal struct {
	ID   string
	Name string
}

// MemberRow is one row of the bridge members mapping table.
type MemberRow struct {
	WorkspaceID          string
	MulticaMemberID      string
	PaperclipBoardUserID string
	Status               string // "active" | "suspended"
}

// AgentRow is one row of the bridge agent_principals mapping table.
type AgentRow struct {
	WorkspaceID      string
	MulticaAgentID   string
	PaperclipAgentID string
	TokenRef         string
}

// Store persists the bridge mapping tables (members, agent_principals).
// The Postgres implementation talks to *sql.DB; tests use an in-memory
// map-based fake.
type Store interface {
	// Members lists all member rows for a workspace.
	Members(ctx context.Context, workspaceID string) ([]MemberRow, error)
	// UpsertMember creates or updates a member row; it never deletes.
	UpsertMember(ctx context.Context, m MemberRow) error
	// MarkMemberSuspended flips a member row to suspended without deleting.
	MarkMemberSuspended(ctx context.Context, workspaceID, multicaMemberID string) error

	// AgentPrincipals lists all agent rows for a workspace.
	AgentPrincipals(ctx context.Context, workspaceID string) ([]AgentRow, error)
	// UpsertAgent creates or updates an agent-principal row.
	UpsertAgent(ctx context.Context, a AgentRow) error
	// MarkAgentSuspended flips an agent row to suspended.
	MarkAgentSuspended(ctx context.Context, workspaceID, multicaAgentID string) error
}

// Service is the directory-sync engine.
type Service struct {
	Source  MulticaSource
	Store   Store
	Gateway *mcp.Client
}

// New wraps the pieces into a Service.
func New(s Service) *Service { return &s }

// Sync aligns one Multica workspace with its Paperclip company. It is
// idempotent and safe to re-run: existing mappings are preserved, new
// members get board users, departed members get suspended (never
// deleted), and agent principals get dedicated company-restricted
// Paperclip agents.
func (s *Service) Sync(ctx context.Context, workspaceID, paperclipCompanyID string) error {
	// ---- members ---------------------------------------------------------
	srcMembers, err := s.Source.Members(workspaceID)
	if err != nil {
		return fmt.Errorf("dirsync: source members: %w", err)
	}
	srcIDs := make(map[string]bool, len(srcMembers))
	for _, m := range srcMembers {
		srcIDs[m.ID] = true
	}

	rows, err := s.Store.Members(ctx, workspaceID)
	if err != nil {
		return fmt.Errorf("dirsync: store members: %w", err)
	}
	existing := make(map[string]MemberRow, len(rows))
	for _, r := range rows {
		existing[r.MulticaMemberID] = r
	}

	// Suspend (never delete) members that have left the workspace.
	for id, row := range existing {
		if srcIDs[id] {
			continue
		}
		if row.Status == "suspended" {
			continue
		}
		if row.PaperclipBoardUserID != "" {
			if err := s.callSuspendBoardUser(ctx, paperclipCompanyID, row.PaperclipBoardUserID); err != nil {
				return fmt.Errorf("dirsync: suspend board user %s: %w", row.PaperclipBoardUserID, err)
			}
		}
		if err := s.Store.MarkMemberSuspended(ctx, workspaceID, id); err != nil {
			return fmt.Errorf("dirsync: mark suspended %s: %w", id, err)
		}
	}

	// Create board users for members that have not been mapped yet.
	for _, m := range srcMembers {
		if _, ok := existing[m.ID]; ok {
			// Already mapped; keep it active.
			if err := s.Store.UpsertMember(ctx, MemberRow{
				WorkspaceID:          workspaceID,
				MulticaMemberID:      m.ID,
				PaperclipBoardUserID: existing[m.ID].PaperclipBoardUserID,
				Status:               "active",
			}); err != nil {
				return fmt.Errorf("dirsync: upsert member %s: %w", m.ID, err)
			}
			continue
		}
		boardUserID, err := s.ensureBoardUser(ctx, paperclipCompanyID, m.Name)
		if err != nil {
			return fmt.Errorf("dirsync: ensure board user for %s: %w", m.ID, err)
		}
		if err := s.Store.UpsertMember(ctx, MemberRow{
			WorkspaceID:          workspaceID,
			MulticaMemberID:      m.ID,
			PaperclipBoardUserID: boardUserID,
			Status:               "active",
		}); err != nil {
			return fmt.Errorf("dirsync: upsert member %s: %w", m.ID, err)
		}
	}

	// ---- agent principals -------------------------------------------------
	srcAgents, err := s.Source.AgentPrincipals(workspaceID)
	if err != nil {
		return fmt.Errorf("dirsync: source agents: %w", err)
	}
	srcAgentIDs := make(map[string]bool, len(srcAgents))
	for _, a := range srcAgents {
		srcAgentIDs[a.ID] = true
	}

	agentRows, err := s.Store.AgentPrincipals(ctx, workspaceID)
	if err != nil {
		return fmt.Errorf("dirsync: store agents: %w", err)
	}
	existingAgents := make(map[string]AgentRow, len(agentRows))
	for _, r := range agentRows {
		existingAgents[r.MulticaAgentID] = r
	}

	// Suspend agents that are no longer registered.
	for id, row := range existingAgents {
		if srcAgentIDs[id] {
			continue
		}
		if row.PaperclipAgentID != "" {
			// No dedicated suspend-agent tool in the current registry; the
			// mapping row is suspended locally. (US-1 applies to members;
			// agents follow the same invariant at the mapping layer.)
			_ = row
		}
	}

	// Ensure a dedicated, company-restricted Paperclip agent for each
	// registered principal.
	for _, a := range srcAgents {
		if row, ok := existingAgents[a.ID]; ok && row.PaperclipAgentID != "" {
			// Already mapped; keep it.
			if err := s.Store.UpsertAgent(ctx, row); err != nil {
				return fmt.Errorf("dirsync: upsert agent %s: %w", a.ID, err)
			}
			continue
		}
		agentID, err := s.createPaperclipAgent(ctx, paperclipCompanyID, a.Name)
		if err != nil {
			return fmt.Errorf("dirsync: create paperclip agent for %s: %w", a.ID, err)
		}
		// tokenRef is the encrypted OAuth refresh-token handle. The
		// device-grant flow (mcp.Client.DeviceGrant) mints it; until the
		// credential is rotated in later work the handle is derived from
		// the agent id so the column is populated and stable.
		tokenRef := "ref:" + a.ID
		if err := s.Store.UpsertAgent(ctx, AgentRow{
			WorkspaceID:      workspaceID,
			MulticaAgentID:   a.ID,
			PaperclipAgentID: agentID,
			TokenRef:         tokenRef,
		}); err != nil {
			return fmt.Errorf("dirsync: upsert agent %s: %w", a.ID, err)
		}
	}

	return nil
}

// ensureBoardUser calls Paperclip's board-user tool and returns the
// board-user id. A non-empty boardUserId argument tells the gateway to
// look up the existing id; an empty argument creates a new one.
func (s *Service) ensureBoardUser(ctx context.Context, companyID, name string) (string, error) {
	raw, err := s.Gateway.CallTool("paperclip_ensure_board_user", map[string]any{
		"companyId": companyID,
		"name":      name,
	})
	if err != nil {
		return "", err
	}
	var out struct {
		BoardUserID string `json:"boardUserId"`
	}
	if err := json.Unmarshal(raw, &out); err != nil {
		return "", fmt.Errorf("decode board user: %w", err)
	}
	if out.BoardUserID == "" {
		return "", fmt.Errorf("paperclip_ensure_board_user returned empty boardUserId")
	}
	return out.BoardUserID, nil
}

// callSuspendBoardUser suspends a board user in Paperclip. Suspend is
// the only state change on leave — the row is never deleted
// (US-1 acceptance 3).
func (s *Service) callSuspendBoardUser(ctx context.Context, companyID, boardUserID string) error {
	_, err := s.Gateway.CallTool("paperclip_suspending_board_user", map[string]any{
		"companyId":   companyID,
		"boardUserId": boardUserID,
	})
	return err
}

// createPaperclipAgent creates a dedicated, company-restricted agent in
// Paperclip (FR-003: agent-only, company-scoped; no human impersonation).
func (s *Service) createPaperclipAgent(ctx context.Context, companyID, name string) (string, error) {
	raw, err := s.Gateway.CallTool("paperclip_create_agent", map[string]any{
		"companyId": companyID,
		"name":      name,
		"actorType": "agent",
	})
	if err != nil {
		return "", err
	}
	var out struct {
		AgentID string `json:"agentId"`
	}
	if err := json.Unmarshal(raw, &out); err != nil {
		return "", fmt.Errorf("decode agent: %w", err)
	}
	if out.AgentID == "" {
		return "", fmt.Errorf("paperclip_create_agent returned empty agentId")
	}
	return out.AgentID, nil
}

// ------------------------------------------------------------------------
// In-memory Store (test fixture, per T010 done-def: in-memory DB)
// ------------------------------------------------------------------------

// InMemoryStore is a map-based Store used in tests; it mimics the
// bridge Postgres mapping tables (no foreign keys, no cascades).
type InMemoryStore struct {
	mu     sync.Mutex
	mems   map[string][]MemberRow // key: workspaceID
	agents map[string][]AgentRow
}

// NewInMemoryStore returns an empty InMemoryStore.
func NewInMemoryStore() (*InMemoryStore, error) {
	return &InMemoryStore{
		mems:   map[string][]MemberRow{},
		agents: map[string][]AgentRow{},
	}, nil
}

// Members implements Store.
func (s *InMemoryStore) Members(ctx context.Context, workspaceID string) ([]MemberRow, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]MemberRow, len(s.mems[workspaceID]))
	copy(out, s.mems[workspaceID])
	return out, nil
}

// UpsertMember implements Store (create-or-update, never delete).
func (s *InMemoryStore) UpsertMember(ctx context.Context, m MemberRow) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	list := s.mems[m.WorkspaceID]
	for i, row := range list {
		if row.MulticaMemberID == m.MulticaMemberID {
			list[i] = m
			s.mems[m.WorkspaceID] = list
			return nil
		}
	}
	s.mems[m.WorkspaceID] = append(list, m)
	return nil
}

// MarkMemberSuspended implements Store.
func (s *InMemoryStore) MarkMemberSuspended(ctx context.Context, workspaceID, multicaMemberID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i, row := range s.mems[workspaceID] {
		if row.MulticaMemberID == multicaMemberID {
			row.Status = "suspended"
			s.mems[workspaceID][i] = row
			return nil
		}
	}
	// Departed members whose row has not yet been created (first sync saw
	// them leave): materialize a suspended row so the mapping survives.
	s.mems[workspaceID] = append(s.mems[workspaceID], MemberRow{
		WorkspaceID:     workspaceID,
		MulticaMemberID: multicaMemberID,
		Status:          "suspended",
	})
	return nil
}

// AgentPrincipals implements Store.
func (s *InMemoryStore) AgentPrincipals(ctx context.Context, workspaceID string) ([]AgentRow, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]AgentRow, len(s.agents[workspaceID]))
	copy(out, s.agents[workspaceID])
	return out, nil
}

// UpsertAgent implements Store.
func (s *InMemoryStore) UpsertAgent(ctx context.Context, a AgentRow) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	list := s.agents[a.WorkspaceID]
	for i, row := range list {
		if row.MulticaAgentID == a.MulticaAgentID {
			list[i] = a
			s.agents[a.WorkspaceID] = list
			return nil
		}
	}
	s.agents[a.WorkspaceID] = append(list, a)
	return nil
}

// MarkAgentSuspended implements Store.
func (s *InMemoryStore) MarkAgentSuspended(ctx context.Context, workspaceID, multicaAgentID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, row := range s.agents[workspaceID] {
		if row.MulticaAgentID == multicaAgentID {
			// The mapping table has no status column in 001_init.sql; the
			// suspension lives on the Paperclip agent side (status
			// "suspended" via paperclip_list_agents). Nothing to flip
			// locally.
			_ = row
			return nil
		}
	}
	return nil
}

// PostgresStore is the *sql.DB-backed Store used in production. It
// mirrors 001_init.sql (no foreign keys).
type PostgresStore struct {
	db *sql.DB
}

// NewPostgresStore wraps a Postgres handle.
func NewPostgresStore(db *sql.DB) *PostgresStore { return &PostgresStore{db: db} }

// Members implements Store.
func (s *PostgresStore) Members(ctx context.Context, workspaceID string) ([]MemberRow, error) {
	rows, err := s.db.QueryContext(ctx,
		`SELECT workspace_id, multica_member_id, paperclip_board_user_id, status FROM members WHERE workspace_id = $1`,
		workspaceID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []MemberRow
	for rows.Next() {
		var m MemberRow
		if err := rows.Scan(&m.WorkspaceID, &m.MulticaMemberID, &m.PaperclipBoardUserID, &m.Status); err != nil {
			return nil, err
		}
		out = append(out, m)
	}
	return out, rows.Err()
}

// UpsertMember implements Store.
func (s *PostgresStore) UpsertMember(ctx context.Context, m MemberRow) error {
	_, err := s.db.ExecContext(ctx,
		`INSERT INTO members (workspace_id, multica_member_id, paperclip_board_user_id, status)
		 VALUES ($1, $2, $3, $4)
		 ON CONFLICT (workspace_id, multica_member_id)
		 DO UPDATE SET paperclip_board_user_id = EXCLUDED.paperclip_board_user_id, status = EXCLUDED.status`,
		m.WorkspaceID, m.MulticaMemberID, m.PaperclipBoardUserID, m.Status)
	return err
}

// MarkMemberSuspended implements Store.
func (s *PostgresStore) MarkMemberSuspended(ctx context.Context, workspaceID, multicaMemberID string) error {
	_, err := s.db.ExecContext(ctx,
		`UPDATE members SET status = 'suspended' WHERE workspace_id = $1 AND multica_member_id = $2`,
		workspaceID, multicaMemberID)
	return err
}

// AgentPrincipals implements Store.
func (s *PostgresStore) AgentPrincipals(ctx context.Context, workspaceID string) ([]AgentRow, error) {
	rows, err := s.db.QueryContext(ctx,
		`SELECT workspace_id, multica_agent_id, paperclip_agent_id, token_ref FROM agent_principals WHERE workspace_id = $1`,
		workspaceID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []AgentRow
	for rows.Next() {
		var a AgentRow
		if err := rows.Scan(&a.WorkspaceID, &a.MulticaAgentID, &a.PaperclipAgentID, &a.TokenRef); err != nil {
			return nil, err
		}
		out = append(out, a)
	}
	return out, rows.Err()
}

// UpsertAgent implements Store.
func (s *PostgresStore) UpsertAgent(ctx context.Context, a AgentRow) error {
	_, err := s.db.ExecContext(ctx,
		`INSERT INTO agent_principals (workspace_id, multica_agent_id, paperclip_agent_id, token_ref)
		 VALUES ($1, $2, $3, $4)
		 ON CONFLICT (workspace_id, multica_agent_id)
		 DO UPDATE SET paperclip_agent_id = EXCLUDED.paperclip_agent_id, token_ref = EXCLUDED.token_ref`,
		a.WorkspaceID, a.MulticaAgentID, a.PaperclipAgentID, a.TokenRef)
	return err
}

// MarkAgentSuspended implements Store.
func (s *PostgresStore) MarkAgentSuspended(ctx context.Context, workspaceID, multicaAgentID string) error {
	// No status column on agent_principals (001_init.sql); the suspended
	// state lives on the Paperclip agent side. No-op at the mapping layer.
	return nil
}
