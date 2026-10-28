-- Watchdog (FR-009) and origin lookup: find issue_task_links by origin_id.
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_issue_task_links_origin ON issue_task_links (origin_id);
