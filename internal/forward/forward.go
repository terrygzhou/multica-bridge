// Package forward implements the forward dispatcher (B2, T012): on a
// Multica ticket assignment it calls Paperclip read_task (dedup check),
// create_task (with origin markers), and subscribe_events, then records
// the issue_task_links row with deadline_at.
//
// The dispatcher is driven by the ingress endpoint's ticket-assign event
// (or the operator re-dispatch flow). It is idempotent: a re-dispatch
// with the same (workspace, issue) pair re-reads the existing task and
// re-subscribes, without creating a second Paperclip task.
//
// Error semantics (contracts/mcp-forward.md):
//   - 4xx (auth / tenant / validation) → permanent: the bridge records
//     the dispatch as failed; the Multica ticket stays in todo / in_progress
//     and is eligible for operator re-dispatch (no auto-retry).
//   - 5xx / timeout → transient: bounded retry with backoff (the mcp client
//     handles this); the cross-boundary deadline (FR-009) still bounds
//     total time. The watchdog (B4, T018) is the single failure mechanism
//     that converts a missed deadline into Multica blocked + Paperclip
//     cancel.
package forward

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"time"

	"github.com/multica-ai/bridge/internal/health"
	"github.com/multica-ai/bridge/internal/mcp"
	"github.com/multica-ai/bridge/internal/tenant"
)

// Ticket is the Multica ticket the dispatcher forwards.
type Ticket struct {
	// Workspace is the Multica workspace id that owns the ticket.
	Workspace string
	// IssueID is the Multica issue id (UUID).
	IssueID string
	// Title and Body are the ticket's content; forwarded to Paperclip
	// up front (full ticket content travels in the forward call).
	Title string
	Body  string
	// ProjectID is the Multica project the ticket belongs to.
	ProjectID string
}

// AgentPrincipal is the resolved Paperclip agent principal for the ticket's
// target agent. The bridge resolves the target agent per dispatch (FR-004
// mapping); the principal's company + credential keep the task in the
// right tenancy.
type AgentPrincipal struct {
	// AgentID is the Paperclip agent UUID (assigneeAgentId).
	AgentID string
	// CompanyID is the Paperclip company the principal is scoped to
	// (from the OAuth device grant / dirsync mapping).
	CompanyID string
	// ProjectID is the mapped Paperclip project (1:1 from the Multica
	// project, FR-004).
	ProjectID string
	// WorkFolder is the shared remote repo reference (FR-013/FR-014),
	// one owner per branch.
	WorkFolder string
}

// LinkRow is one row of the bridge issue_task_links table
// (bridge/migrations/001_init.sql).
type LinkRow struct {
	MulticaIssueID    string
	PaperclipTaskID   string
	OriginKind        string
	OriginID          string
	LastStatusVersion int
	DeadlineAt        time.Time
}

// LinkStore persists issue_task_links rows.
type LinkStore interface {
	// GetByIssue returns the link row for a Multica issue, or nil if
	// absent.
	GetByIssue(ctx context.Context, issueID string) (*LinkRow, error)
	// Insert creates a new link row.
	Insert(ctx context.Context, row LinkRow) error
	// Fire marks a link row as fired by the deadline watchdog (FR-009,
	// T018). It sets the watchdog_fired_at timestamp atomically; a row
	// whose watchdog_fired_at is already set is not re-claimed.
	//
	// Fire is idempotent: the second call for the same row is a no-op
	// and returns nil.
	Fire(ctx context.Context, row LinkRow) error
}

// IngressConfig configures the webhook delivery target for subscribe_events.
type IngressConfig struct {
	// URL is the Multica ingress endpoint (POST /internal/paperclip/events)
	// with the workspace's webhook-id.
	URL string
	// Secret is the whsec_ signing key Paperclip uses to sign deliveries.
	Secret string
}

// Gateway is the outbound tool-call surface the dispatcher needs from
// the MCP client. It is satisfied by *mcp.Client and by test stubs.
type Gateway interface {
	// CallTool calls a tool with already-stamped args.
	CallTool(name string, args map[string]any) (json.RawMessage, error)
	// CallToolWithOrigin calls a tool, stamping the Multica-origin
	// markers (originKind=multica, originId=issueID) onto the args.
	CallToolWithOrigin(name string, args map[string]any, issueID string) (json.RawMessage, error)
}

// Service is the forward dispatcher.
type Service struct {
	// Gateway is the outbound tool-call surface (streamable-HTTP MCP).
	Gateway Gateway
	// Links persists issue_task_links rows.
	Links LinkStore
	// Credentials mints sealed Paperclip agent credentials (tenant seal,
	// V2/V3).
	Credentials *tenant.Issuer
	// Now is the clock source for deadline_at; defaults to time.Now.
	Now func() time.Time
	// Deadline is the cross-boundary deadline (FR-009); the watchdog
	// fires when deadline_at passes without a terminal return.
	Deadline time.Duration
	// Ingress is the webhook delivery target for subscribe_events.
	Ingress IngressConfig
	// Counters receives dispatch outcome metrics (B6, T020). Nil-safe.
	Counters *health.Counters
}

// New wraps the pieces into a Service.
func New(s Service) *Service {
	if s.Now == nil {
		s.Now = time.Now
	}
	if s.Deadline <= 0 {
		s.Deadline = 24 * time.Hour
	}
	return &s
}

// DispatchResult is the outcome of a forward dispatch.
type DispatchResult struct {
	// TaskID is the Paperclip task id (existing or newly created).
	TaskID string
	// Reused reports whether the task already existed (dedup hit).
	Reused bool
}

// Dispatch forwards one Multica ticket to Paperclip:
//
//  1. Resolve the sealed credential for (company, agent, digest).
//  2. Dedup check: paperclip_read_task by origin pair (originKind='multica',
//     originId=issueID). If a task already exists, skip creation and reuse
//     the task id (idempotent re-dispatch).
//  3. paperclip_create_task with companyId, projectId, assigneeAgentId,
//     title/description, originKind/originId markers, and requestId for
//     write-receipt idempotency.
//  4. events/subscribe: subscribe task.status_changed /
//     task.comment_created / task.document_updated to the Multica ingress
//     webhook.
//  5. Record the issue_task_links row with deadline_at.
//
// The returned DispatchResult carries the Paperclip task id; callers use
// it for logging and downstream flows.
func (s *Service) Dispatch(ctx context.Context, ticket Ticket, agent AgentPrincipal) (*DispatchResult, error) {
	cred, digest, err := s.resolveCredential(agent, ticket)
	if err != nil {
		s.Counters.RecordForward(false, false, true)
		return nil, fmt.Errorf("forward: resolve credential: %w", err)
	}
	_ = cred // The credential is used by the gateway's Bearer token; the
	// dispatcher does not re-inject it here (the mcp client already
	// carries the token for this gateway). The seal is verified above
	// to ensure the (company, agent, digest) triple is consistent.

	// Dedup check: read_task by origin pair.
	taskID, reused, err := s.lookupOrCreate(ctx, ticket, agent, digest)
	if err != nil {
		s.Counters.RecordForward(false, false, true)
		return nil, err
	}

	// Subscribe events to the Multica ingress.
	if err := s.subscribe(ctx, taskID, agent.CompanyID, ticket.IssueID); err != nil {
		s.Counters.RecordForward(false, false, true)
		return nil, fmt.Errorf("forward: subscribe events: %w", err)
	}

	deadline := s.Now().Add(s.Deadline)
	row := LinkRow{
		MulticaIssueID:  ticket.IssueID,
		PaperclipTaskID: taskID,
		OriginKind:      "multica",
		OriginID:        ticket.IssueID,
		DeadlineAt:      deadline,
	}
	if err := s.Links.Insert(ctx, row); err != nil {
		s.Counters.RecordForward(false, false, true)
		return nil, fmt.Errorf("forward: insert link row: %w", err)
	}

	s.Counters.RecordForward(!reused, reused, false)
	return &DispatchResult{TaskID: taskID, Reused: reused}, nil
}

// resolveCredential mints the sealed credential for the agent principal's
// (company, agent, digest) triple. The digest is the stable assignment
// digest for this (company, agent, issue) pair, so an idempotent
// re-dispatch reuses the same credential (US-2 acceptance 2).
func (s *Service) resolveCredential(agent AgentPrincipal, ticket Ticket) (*tenant.Credential, string, error) {
	digest := digestFor(agent.CompanyID, agent.AgentID, ticket.IssueID)
	cred, err := s.Credentials.Issue(agent.CompanyID, agent.AgentID, digest)
	if err != nil {
		return nil, digest, err
	}
	// Verify the credential is usable for this (company, agent, digest).
	if _, err := s.Credentials.UseFor(agent.CompanyID, agent.AgentID, digest, cred); err != nil {
		return nil, digest, err
	}
	return cred, digest, nil
}

// digestFor computes the stable assignment digest for one dispatch.
func digestFor(companyID, agentID, issueID string) string {
	h := sha256.Sum256([]byte(companyID + "\x00" + agentID + "\x00" + issueID))
	return hex.EncodeToString(h[:])
}

// lookupOrCreate performs the dedup check (read_task by origin pair) and,
// on a miss, creates the governed task. It returns the task id and whether
// the task already existed.
func (s *Service) lookupOrCreate(ctx context.Context, ticket Ticket, agent AgentPrincipal, digest string) (string, bool, error) {
	// Step 1: dedup check.
	existing, found, err := s.readTask(ctx, ticket.IssueID)
	if err != nil {
		return "", false, fmt.Errorf("forward: read_task: %w", err)
	}
	if found {
		return existing, true, nil
	}

	// Step 2: create the governed task.
	// P0 gap: originKind / originId are not yet in the paperclip_create_task
	// schema (the schema is .strict() without them); P0 adds them with the
	// dedup index. The markers are sent here so the gateway can attribute
	// the task back to its originating issue once the schema lands.
	result, err := s.Gateway.CallToolWithOrigin("paperclip_create_task", map[string]any{
		"companyId":       agent.CompanyID,
		"projectId":       agent.ProjectID,
		"assigneeAgentId": agent.AgentID,
		"title":           ticket.Title,
		"description":     ticket.Body,
		"workfolder":      agent.WorkFolder,
		"requestId":       digest,
	}, ticket.IssueID)
	if err != nil {
		return "", false, fmt.Errorf("forward: create_task: %w", err)
	}
	taskID, err := extractTaskID(result)
	if err != nil {
		return "", false, err
	}
	return taskID, false, nil
}

// readTask performs the dedup check: paperclip_read_task with the origin
// pair. It returns (taskID, found, error). The Paperclip read_task tool
// is already public (base registry); it returns the task + 30 recent
// comments + 30 recent activity entries.
func (s *Service) readTask(ctx context.Context, issueID string) (string, bool, error) {
	result, err := s.Gateway.CallToolWithOrigin("paperclip_read_task", map[string]any{
		"originKind": "multica",
		"originId":   issueID,
	}, issueID)
	if err != nil {
		if mcp.IsPermanent(err) {
			// A permanent 4xx (auth / tenant / validation) on the dedup
			// read is not a dedup miss — the gateway rejected the call.
			return "", false, err
		}
		// Transient failure on the dedup read: fall through to create,
		// which is idempotent via the write receipt (requestId reuse).
		return "", false, nil
	}
	taskID, ok := taskIDFromReadResult(result)
	if !ok {
		return "", false, nil
	}
	return taskID, true, nil
}

// subscribe runs events/subscribe (MCP 2.0 protocol method, not a
// tools/call tool — P3) to wire the task's terminal events to the
// Multica ingress.
//
// The gateway exposes the P3 promotion through the same streamable-HTTP
// endpoint as a tool-surface call (events_subscribe). The bridge calls it
// via the mcp client's tools/call path with the delivery target, event
// names, and filter.
func (s *Service) subscribe(ctx context.Context, taskID, companyID, issueID string) error {
	_, err := s.Gateway.CallToolWithOrigin("events_subscribe", map[string]any{
		"companyId": companyID,
		"filter": map[string]any{
			"companyId": companyID,
			"taskId":    taskID,
		},
		"events": []string{
			"paperclip.task.status_changed",
			"paperclip.task.comment_created",
			"paperclip.task.document_updated",
		},
		"delivery": map[string]any{
			"mode":   "webhook",
			"url":    s.Ingress.URL,
			"secret": s.Ingress.Secret,
		},
		"ttlMs": int(s.Deadline.Milliseconds()),
	}, issueID)
	return err
}

// extractTaskID pulls the task id from a create_task result.
func extractTaskID(result json.RawMessage) (string, error) {
	var obj struct {
		TaskID string `json:"taskId"`
		ID     string `json:"id"`
	}
	if err := json.Unmarshal(result, &obj); err != nil {
		return "", fmt.Errorf("forward: decode create_task result: %w", err)
	}
	if obj.TaskID != "" {
		return obj.TaskID, nil
	}
	if obj.ID != "" {
		return obj.ID, nil
	}
	return "", fmt.Errorf("forward: create_task result missing task id")
}

// taskIDFromReadResult extracts the task id from a read_task result, or
// reports the task does not exist.
func taskIDFromReadResult(result json.RawMessage) (string, bool) {
	// A null / empty result means no task found.
	if len(result) == 0 || string(result) == "null" {
		return "", false
	}
	var obj struct {
		TaskID string `json:"taskId"`
		ID     string `json:"id"`
	}
	if err := json.Unmarshal(result, &obj); err != nil {
		return "", false
	}
	if obj.TaskID != "" {
		return obj.TaskID, true
	}
	if obj.ID != "" {
		return obj.ID, true
	}
	return "", false
}
