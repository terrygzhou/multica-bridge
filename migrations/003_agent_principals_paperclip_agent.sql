-- Reverse lookup: which Multica agent does this Paperclip agent map to?
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_agent_principals_paperclip_agent ON agent_principals (paperclip_agent_id);
