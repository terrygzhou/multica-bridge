-- Reverse lookup: which Multica member does this Paperclip board user map to?
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_members_board_user ON members (paperclip_board_user_id);
