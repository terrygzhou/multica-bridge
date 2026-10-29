// Package workfolder implements the workfolder manager (B5, T019):
// shared remote git worktrees with one owner per branch and no shared
// writable filesystem (FR-013/FR-014).
//
// The shared remote git repository is the only surface both platforms
// touch. Each platform opens its own git worktree of the remote and owns
// disjoint branches: Paperclip owns the execution branch for its task;
// the Multica side owns a disjoint observation branch (read/observe per
// the spec). Ownership is encoded in the dispatch payload — the forward
// dispatcher already ships AgentPrincipal.WorkFolder, the shared remote
// ref, to Paperclip together with the branch ownership rules below — so
// the one-owner-per-branch invariant is enforced at worktree checkout
// time, not by a shared writable mount.
//
// The manager keeps per-workspace remote registrations (the
// workfolder_remotes mapping table) and the branch-ownership registry
// that the forward dispatcher consults before provisioning a task's
// worktree.
package workfolder

import (
	"context"
	"database/sql"
	"fmt"
	"sync"
)

// Owner is the role that owns a branch in the shared remote.
type Owner string

const (
	// OwnerPaperclip owns the execution branch for a governed task
	// (FR-013).
	OwnerPaperclip Owner = "paperclip"
	// OwnerMultica owns the disjoint observation branch for the
	// Multica side (read/observe, FR-013).
	OwnerMultica Owner = "multica"
)

// RemoteRef is one row of the workfolder_remotes table: a workspace's
// shared remote git repository. The git_url is the shared surface; the
// owner_branch_policy const is 'one-owner-per-branch' (FR-014).
type RemoteRef struct {
	WorkspaceID       string
	GitURL            string
	OwnerBranchPolicy string // 'one-owner-per-branch' (const, CHECK-constrained)
}

// RemoteStore persists workfolder_remotes rows. The Postgres
// implementation talks to *sql.DB; tests use an in-memory fake.
type RemoteStore interface {
	// Remotes lists every shared remote registered for a workspace.
	Remotes(ctx context.Context, workspaceID string) ([]RemoteRef, error)
	// UpsertRemote creates or updates a workspace's shared remote row.
	// The owner_branch_policy is always 'one-owner-per-branch'.
	UpsertRemote(ctx context.Context, r RemoteRef) error
	// RemoteByURL returns the shared remote registered for a workspace
	// with the given git URL, or sql.ErrNoRows.
	RemoteByURL(ctx context.Context, workspaceID, gitURL string) (*RemoteRef, error)
}

// PostgresStore implements RemoteStore on the bridge Postgres handle.
type PostgresStore struct {
	db *sql.DB
}

// NewPostgresStore wraps an open Postgres handle.
func NewPostgresStore(db *sql.DB) *PostgresStore {
	return &PostgresStore{db: db}
}

// Remotes implements RemoteStore.
func (s *PostgresStore) Remotes(ctx context.Context, workspaceID string) ([]RemoteRef, error) {
	rows, err := s.db.QueryContext(ctx,
		`SELECT workspace_id, git_url, owner_branch_policy
		 FROM workfolder_remotes
		 WHERE workspace_id = $1
		 ORDER BY git_url`, workspaceID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []RemoteRef
	for rows.Next() {
		var r RemoteRef
		if err := rows.Scan(&r.WorkspaceID, &r.GitURL, &r.OwnerBranchPolicy); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// UpsertRemote implements RemoteStore.
func (s *PostgresStore) UpsertRemote(ctx context.Context, r RemoteRef) error {
	_, err := s.db.ExecContext(ctx,
		`INSERT INTO workfolder_remotes (workspace_id, git_url, owner_branch_policy)
		 VALUES ($1, $2, $3)
		 ON CONFLICT (workspace_id, git_url) DO NOTHING`,
		r.WorkspaceID, r.GitURL, r.OwnerBranchPolicy)
	return err
}

// RemoteByURL implements RemoteStore.
func (s *PostgresStore) RemoteByURL(ctx context.Context, workspaceID, gitURL string) (*RemoteRef, error) {
	row := s.db.QueryRowContext(ctx,
		`SELECT workspace_id, git_url, owner_branch_policy
		 FROM workfolder_remotes
		 WHERE workspace_id = $1 AND git_url = $2`,
		workspaceID, gitURL)
	var r RemoteRef
	if err := row.Scan(&r.WorkspaceID, &r.GitURL, &r.OwnerBranchPolicy); err != nil {
		return nil, err
	}
	return &r, nil
}

// BranchOwner is one entry in the branch-ownership registry: which
// owner role holds which branch in the shared remote. The registry is
// the application-level enforcement of FR-014 — a checkout is only
// allowed when the requested owner already owns the branch (or is the
// designated owner for a new branch), so two actors never write the
// same branch.
type BranchOwner struct {
	RemoteURL string
	Branch    string
	Owner     Owner
}

// BranchRegistry is the in-memory branch-ownership table for one bridge
// instance. It is keyed per (remote, branch); a branch has exactly one
// owner at any moment. The durable record of who owns what is the
// Paperclip task row (execution branch) and the Multica observation
// branch; this registry is the per-instance view that the dispatcher
// consults when provisioning worktrees.
type BranchRegistry struct {
	mu     sync.RWMutex
	owners map[string]BranchOwner
}

// NewBranchRegistry returns an empty registry.
func NewBranchRegistry() *BranchRegistry {
	return &BranchRegistry{owners: map[string]BranchOwner{}}
}

// key builds the (remote, branch) key.
func key(remote, branch string) string {
	return remote + "\x00" + branch
}

// Claim attempts to own a branch for an owner. It succeeds when the
// branch is unowned, or when the caller is already the owner
// (idempotent re-dispatch re-claims its own branch). It fails when
// another owner already holds the branch: under the
// one-owner-per-branch rule a second actor must take a disjoint branch
// (FR-014), never share or steal.
func (r *BranchRegistry) Claim(remote, branch string, owner Owner) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	e, ok := r.owners[key(remote, branch)]
	if ok && e.Owner != owner {
		return fmt.Errorf("workfolder: branch %s of %s is owned by %s, cannot claim as %s",
			branch, remote, e.Owner, owner)
	}
	r.owners[key(remote, branch)] = BranchOwner{RemoteURL: remote, Branch: branch, Owner: owner}
	return nil
}

// OwnerOf returns the owner of a branch, or "" when the branch is
// unowned.
func (r *BranchRegistry) OwnerOf(remote, branch string) Owner {
	r.mu.RLock()
	defer r.mu.RUnlock()
	e, ok := r.owners[key(remote, branch)]
	if !ok {
		return ""
	}
	return e.Owner
}

// Release drops a branch's ownership (branch deleted or handed back).
// A no-op when the branch is already unowned.
func (r *BranchRegistry) Release(remote, branch string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.owners, key(remote, branch))
}

// Manager is the workfolder manager: it resolves the workspace's shared
// remote and enforces the one-owner-per-branch rule for branch claims
// before a task's worktree is provisioned.
type Manager struct {
	Store    RemoteStore
	Branches *BranchRegistry
}

// New wraps the pieces into a Manager.
func New(m Manager) *Manager {
	if m.Branches == nil {
		m.Branches = NewBranchRegistry()
	}
	return &m
}

// ResolveRemote returns the workspace's shared remote ref registered
// under gitURL. The remote is the only shared surface: both platforms
// work from git worktrees of it under their own isolation (FR-014,
// "no shared writable filesystem").
func (m *Manager) ResolveRemote(ctx context.Context, workspaceID, gitURL string) (*RemoteRef, error) {
	ref, err := m.Store.RemoteByURL(ctx, workspaceID, gitURL)
	if err != nil {
		return nil, fmt.Errorf("workfolder: resolve remote: %w", err)
	}
	return ref, nil
}

// ClaimBranch records that owner now owns branch in the shared remote
// ref. The Paperclip side claims the execution branch; the Multica side
// claims a disjoint observation branch. An owner may re-claim its own
// branch (idempotent re-dispatch, US-2); a second owner is rejected
// (one owner per branch, FR-014).
func (m *Manager) ClaimBranch(remote, branch string, owner Owner) error {
	return m.Branches.Claim(remote, branch, owner)
}

// OwnerOf reports who owns branch in the shared remote ref, or "" when
// unowned.
func (m *Manager) OwnerOf(remote, branch string) Owner {
	return m.Branches.OwnerOf(remote, branch)
}

// ReleaseBranch drops ownership of branch in the shared remote ref
// (branch handed back or deleted).
func (m *Manager) ReleaseBranch(remote, branch string) {
	m.Branches.Release(remote, branch)
}
