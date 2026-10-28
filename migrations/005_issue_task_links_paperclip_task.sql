-- Reverse lookup: which Multica issues does this Paperclip task map to?
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_issue_task_links_paperclip_task ON issue_task_links (paperclip_task_id);
