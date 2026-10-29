package workfolder

import (
	"context"
	"database/sql"
	"errors"
	"testing"
)

// fakeStore is the in-memory RemoteStore for tests.
type fakeStore struct {
	rows []*RemoteRef
}

// Remotes implements RemoteStore.
func (f *fakeStore) Remotes(ctx context.Context, workspaceID string) ([]RemoteRef, error) {
	var out []RemoteRef
	for _, r := range f.rows {
		if r.WorkspaceID == workspaceID {
			out = append(out, *r)
		}
	}
	return out, nil
}

// UpsertRemote implements RemoteStore.
func (f *fakeStore) UpsertRemote(ctx context.Context, r RemoteRef) error {
	for i, e := range f.rows {
		if e.WorkspaceID == r.WorkspaceID && e.GitURL == r.GitURL {
			f.rows[i] = &r
			return nil
		}
	}
	f.rows = append(f.rows, &r)
	return nil
}

// RemoteByURL implements RemoteStore.
func (f *fakeStore) RemoteByURL(ctx context.Context, workspaceID, gitURL string) (*RemoteRef, error) {
	for _, r := range f.rows {
		if r.WorkspaceID == workspaceID && r.GitURL == gitURL {
			return r, nil
		}
	}
	return nil, sql.ErrNoRows
}

func newTestManager() (*Manager, *fakeStore) {
	store := &fakeStore{}
	return New(Manager{Store: store}), store
}

func TestClaimAndOwner(t *testing.T) {
	m, _ := newTestManager()
	if m.OwnerOf("git@remote:ws", "task/abc") != "" {
		t.Fatalf("expected unowned branch, got %q", m.OwnerOf("git@remote:ws", "task/abc"))
	}
	if err := m.ClaimBranch("git@remote:ws", "task/abc", OwnerPaperclip); err != nil {
		t.Fatalf("claim paperclip branch: %v", err)
	}
	if got := m.OwnerOf("git@remote:ws", "task/abc"); got != OwnerPaperclip {
		t.Fatalf("owner = %q, want %q", got, OwnerPaperclip)
	}
}

func TestClaimOwnBranchIdempotent(t *testing.T) {
	m, _ := newTestManager()
	if err := m.ClaimBranch("git@remote:ws", "task/abc", OwnerPaperclip); err != nil {
		t.Fatalf("first claim: %v", err)
	}
	// Idempotent re-dispatch re-claims its own branch (US-2 acceptance 2).
	if err := m.ClaimBranch("git@remote:ws", "task/abc", OwnerPaperclip); err != nil {
		t.Fatalf("re-claim own branch: %v", err)
	}
	if got := m.OwnerOf("git@remote:ws", "task/abc"); got != OwnerPaperclip {
		t.Fatalf("owner after re-claim = %q, want %q", got, OwnerPaperclip)
	}
}

func TestSecondOwnerRejected(t *testing.T) {
	m, _ := newTestManager()
	if err := m.ClaimBranch("git@remote:ws", "task/abc", OwnerPaperclip); err != nil {
		t.Fatalf("claim paperclip: %v", err)
	}
	// One owner per branch (FR-014): the Multica side must take a
	// disjoint branch, not share the execution branch.
	if err := m.ClaimBranch("git@remote:ws", "task/abc", OwnerMultica); err == nil {
		t.Fatalf("expected second-owner claim to be rejected")
	}
	if got := m.OwnerOf("git@remote:ws", "task/abc"); got != OwnerPaperclip {
		t.Fatalf("owner = %q, want paperclip to remain the owner", got)
	}
}

func TestDisjointBranches(t *testing.T) {
	m, _ := newTestManager()
	if err := m.ClaimBranch("git@remote:ws", "task/abc/execution", OwnerPaperclip); err != nil {
		t.Fatalf("claim execution: %v", err)
	}
	// The Multica observation branch is disjoint and can be claimed by
	// the Multica owner.
	if err := m.ClaimBranch("git@remote:ws", "task/abc/observe", OwnerMultica); err != nil {
		t.Fatalf("claim observe: %v", err)
	}
	if got := m.OwnerOf("git@remote:ws", "task/abc/execution"); got != OwnerPaperclip {
		t.Fatalf("execution owner = %q, want %q", got, OwnerPaperclip)
	}
	if got := m.OwnerOf("git@remote:ws", "task/abc/observe"); got != OwnerMultica {
		t.Fatalf("observe owner = %q, want %q", got, OwnerMultica)
	}
}

func TestRelease(t *testing.T) {
	m, _ := newTestManager()
	if err := m.ClaimBranch("git@remote:ws", "task/abc", OwnerPaperclip); err != nil {
		t.Fatalf("claim: %v", err)
	}
	m.ReleaseBranch("git@remote:ws", "task/abc")
	if got := m.OwnerOf("git@remote:ws", "task/abc"); got != "" {
		t.Fatalf("owner after release = %q, want unowned", got)
	}
	// After release another owner may take the branch.
	if err := m.ClaimBranch("git@remote:ws", "task/abc", OwnerMultica); err != nil {
		t.Fatalf("claim after release: %v", err)
	}
	if got := m.OwnerOf("git@remote:ws", "task/abc"); got != OwnerMultica {
		t.Fatalf("owner = %q, want %q", got, OwnerMultica)
	}
}

func TestSeparateRemotesAreDisjoint(t *testing.T) {
	m, _ := newTestManager()
	if err := m.ClaimBranch("git@remote:a", "main", OwnerPaperclip); err != nil {
		t.Fatalf("claim a: %v", err)
	}
	if err := m.ClaimBranch("git@remote:b", "main", OwnerMultica); err != nil {
		t.Fatalf("claim b: %v", err)
	}
	if got := m.OwnerOf("git@remote:a", "main"); got != OwnerPaperclip {
		t.Fatalf("remote a owner = %q, want %q", got, OwnerPaperclip)
	}
	if got := m.OwnerOf("git@remote:b", "main"); got != OwnerMultica {
		t.Fatalf("remote b owner = %q, want %q", got, OwnerMultica)
	}
}

func TestResolveRemote(t *testing.T) {
	m, store := newTestManager()
	ref := &RemoteRef{WorkspaceID: "ws1", GitURL: "git@remote:ws", OwnerBranchPolicy: "one-owner-per-branch"}
	store.rows = []*RemoteRef{ref}

	got, err := m.ResolveRemote(context.Background(), "ws1", "git@remote:ws")
	if err != nil {
		t.Fatalf("ResolveRemote: %v", err)
	}
	if got.GitURL != ref.GitURL || got.WorkspaceID != ref.WorkspaceID {
		t.Fatalf("resolved = %+v, want %+v", got, ref)
	}
	if got.OwnerBranchPolicy != "one-owner-per-branch" {
		t.Fatalf("policy = %q, want one-owner-per-branch", got.OwnerBranchPolicy)
	}
}

func TestResolveRemoteNotFound(t *testing.T) {
	m, _ := newTestManager()
	_, err := m.ResolveRemote(context.Background(), "ws1", "git@nope:ws")
	if !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("expected sql.ErrNoRows, got %v", err)
	}
}

func TestStoreUpsertIsIdempotent(t *testing.T) {
	_, store := newTestManager()
	r := RemoteRef{WorkspaceID: "ws1", GitURL: "git@remote:ws", OwnerBranchPolicy: "one-owner-per-branch"}
	if err := store.UpsertRemote(context.Background(), r); err != nil {
		t.Fatalf("first upsert: %v", err)
	}
	if err := store.UpsertRemote(context.Background(), r); err != nil {
		t.Fatalf("re-upsert: %v", err)
	}
	rows, err := store.Remotes(context.Background(), "ws1")
	if err != nil {
		t.Fatalf("Remotes: %v", err)
	}
	if len(rows) != 1 {
		t.Fatalf("expected 1 row after idempotent upsert, got %d", len(rows))
	}
}
