-- Reverse lookup: which Multica project does this Paperclip project map to?
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_projects_paperclip_project ON projects (paperclip_project_id);
