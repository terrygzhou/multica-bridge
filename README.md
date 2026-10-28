# Multica ↔ Paperclip Bridge

External bridge service that owns ALL new cross-platform logic for the
Multica ↔ Paperclip integration (feature 002): forward dispatch, event
ingress, deadline watchdog, directory sync, workfolder management, and
health/observability. Both platforms keep minimal changes: one Multica
ingress endpoint and one scoped Paperclip public-MCP capability promotion.

## Layout

- `cmd/bridge/` — single static binary entry point (health endpoints)
- `internal/` — cross-platform logic:
  - `config/` — Postgres-backed configuration + envelope-key handling
  - `mcp/` — outbound streamable-HTTP MCP client + OAuth device grant
  - `forward/` — forward dispatcher (create_task + subscribe_events, dedup)
  - `ingress/` — signed-event ingress (HMAC-SHA256 verify → Multica ingress)
  - `watchdog/` — deadline watchdog (fires once: blocked + cancel)
  - `dirsync/` — Multica ↔ Paperclip directory alignment
  - `workfolder/` — shared remote git worktrees, one owner per branch
  - `tenant/` — tenancy-seal enforcement (credentials never cross companies)
  - `health/` — liveness/readiness + counters
- `migrations/` — bridge-owned mapping schema (added in T002)

## Build

    go build ./... && go vet ./...

The service is a single static binary; Postgres holds all mapping state
(`workspaces`, `members`, `agent_principals`, `issue_task_links`,
`projects`, `workfolder_remotes` — see `specs/002-multica-paperclip-integration/data-model.md`).
