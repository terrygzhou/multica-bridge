-- 007: fire-once flag for the deadline watchdog (FR-009, T018).
--
-- watchdog_fired_at is set atomically by LinkStore.Fire
-- (UPDATE ... SET watchdog_fired_at = now() WHERE watchdog_fired_at IS
-- NULL) so a missed row fires at most once. The column is nullable:
-- NULL means the row has not yet been fired; the watchdog's fire-once
-- claim is a single UPDATE that transitions NULL -> now() and fails
-- closed (no-ops) on a second concurrent attempt.

ALTER TABLE issue_task_links ADD COLUMN IF NOT EXISTS watchdog_fired_at timestamptz;
