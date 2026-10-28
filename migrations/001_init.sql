-- 001_init: bridge mapping schema (specs/002 data-model.md §1).
--
-- The bridge owns these tables; Multica and Paperclip keep no schema of
-- their own for this feature. All identifiers follow data-model.md §1
-- field names exactly. No foreign keys: relationships are validated in
-- application code, per repo rules.
--
-- Indexes are NOT inlined: AGENTS.md requires every concurrent index
-- build to live in its own single-statement migration file, because the
-- runner executes files outside an explicit transaction and a concurrent
-- build cannot run inside one. See 002–006.

-- workspaces: one Paperclip company per Multica workspace (FR-001).
CREATE TABLE IF NOT EXISTS workspaces (
    multica_workspace_id  uuid PRIMARY KEY,
    paperclip_company_id  text NOT NULL,
    webhook_secret        text NOT NULL,
    created_at            timestamptz NOT NULL DEFAULT now(),
    updated_at            timestamptz NOT NULL DEFAULT now()
);

-- members: 1:1 Multica member -> Paperclip board user (FR-002).
CREATE TABLE IF NOT EXISTS members (
    workspace_id            uuid NOT NULL,
    multica_member_id       text NOT NULL,
    paperclip_board_user_id text NOT NULL,
    status                  text NOT NULL DEFAULT 'active' CHECK (status IN ('active', 'suspended')),
    PRIMARY KEY (workspace_id, multica_member_id)
);

-- agent_principals: 1:1 agent principal -> dedicated Paperclip agent (FR-003).
CREATE TABLE IF NOT EXISTS agent_principals (
    workspace_id       uuid NOT NULL,
    multica_agent_id   text NOT NULL,
    paperclip_agent_id text NOT NULL,
    token_ref          text NOT NULL,
    PRIMARY KEY (workspace_id, multica_agent_id)
);

-- issue_task_links: the core forward/return join (FR-005/007/009).
--
-- last_status_version is the return path's idempotency key (FR-007,
-- contracts/webhook-return.md §Idempotency): a return event is applied
-- only when event.statusVersion > last_status_version. deadline_at is
-- the watchdog backstop (FR-009) — see contracts/webhook-return.md
-- §Watchdog.
CREATE TABLE IF NOT EXISTS issue_task_links (
    multica_issue_id     uuid NOT NULL,
    paperclip_task_id    text NOT NULL,
    origin_kind          text NOT NULL DEFAULT 'multica' CHECK (origin_kind = 'multica'),
    origin_id            uuid NOT NULL,
    last_return_status   text,
    last_status_version  integer NOT NULL DEFAULT 0,
    deadline_at          timestamptz,
    PRIMARY KEY (multica_issue_id, paperclip_task_id)
);

-- projects: 1:1 Multica project -> Paperclip project mapping (FR-004).
CREATE TABLE IF NOT EXISTS projects (
    workspace_id         uuid NOT NULL,
    multica_project_id   uuid NOT NULL,
    paperclip_project_id text NOT NULL,
    PRIMARY KEY (workspace_id, multica_project_id)
);

-- workfolder_remotes: shared remote git workfolder, one owner per branch
-- (FR-013/014). owner_branch_policy is a const per data-model.md §1.
CREATE TABLE IF NOT EXISTS workfolder_remotes (
    workspace_id         uuid NOT NULL,
    git_url              text NOT NULL,
    owner_branch_policy  text NOT NULL DEFAULT 'one-owner-per-branch'
        CHECK (owner_branch_policy = 'one-owner-per-branch'),
    PRIMARY KEY (workspace_id, git_url)
);
