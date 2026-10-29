// Package watchdog provides the Postgres-backed LinkStore that backs the
// fire-once flag for the deadline watchdog (FR-009, T018).
//
// The fire-once guarantee lives in a single atomic UPDATE on
// issue_task_links.watchdog_fired_at (migration 007):
//
//	UPDATE issue_task_links
//	SET watchdog_fired_at = $2
//	WHERE multica_issue_id = $1
//	  AND paperclip_task_id = $3
//	  AND watchdog_fired_at IS NULL
//
// Two concurrent watchdog workers claiming the same row run the UPDATE
// in separate transactions; Postgres row-locking serializes them, and
// only the first UPDATE matches the WHERE (the second sees the
// watchdog_fired_at already set). The second UPDATE affects 0 rows and
// the row has fired at most once.
package watchdog

import (
	"context"
	"database/sql"

	"github.com/multica-ai/bridge/internal/forward"
)

// pgStore is the production LinkStore backed by a *sql.DB handle. It
// satisfies forward.LinkStore and adds the fire-once claim.
type pgStore struct {
	db *sql.DB
}

// NewPGStore wraps a *sql.DB as a forward.LinkStore. The database must
// have the 007_issue_task_links_watchdog_fired_at migration applied
// (adds issue_task_links.watchdog_fired_at timestamptz).
func NewPGStore(db *sql.DB) forward.LinkStore { return &pgStore{db: db} }

// GetByIssue returns the link row for a Multica issue, or nil if absent.
// The query is ordered by deadline_at DESC so the most recently-dispatched
// link is returned; the watchdog's fire-once claim uses the link's
// (multica_issue_id, paperclip_task_id) pair, not the deadline, so a
// single GetByIssue is enough to resolve the current active link.
func (s *pgStore) GetByIssue(ctx context.Context, issueID string) (*forward.LinkRow, error) {
	row := s.db.QueryRowContext(ctx, `
        SELECT multica_issue_id, paperclip_task_id, origin_kind, origin_id,
               deadline_at
          FROM issue_task_links
         WHERE multica_issue_id = $1 AND deadline_at IS NOT NULL
         ORDER BY deadline_at DESC
         LIMIT 1`, issueID)
	var r forward.LinkRow
	err := row.Scan(&r.MulticaIssueID, &r.PaperclipTaskID, &r.OriginKind, &r.OriginID, &r.DeadlineAt)
	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &r, nil
}

// Insert creates a new link row. A re-dispatch of the same ticket
// reuses the existing link via GetByIssue; Insert is only called for a
// fresh (issueID, taskID) pair.
func (s *pgStore) Insert(ctx context.Context, row forward.LinkRow) error {
	_, err := s.db.ExecContext(ctx, `
        INSERT INTO issue_task_links
            (multica_issue_id, paperclip_task_id, origin_kind, origin_id, deadline_at)
        VALUES ($1, $2, $3, $4, $5)`,
		row.MulticaIssueID, row.PaperclipTaskID, row.OriginKind, row.OriginID, row.DeadlineAt)
	return err
}

// Fire atomically marks a link row as fired by the deadline watchdog.
// It sets issue_task_links.watchdog_fired_at = now() on the matching
// (multica_issue_id, paperclip_task_id) row, provided the column is
// still NULL. The UPDATE is wrapped in a transaction so the
// row-lock + column-set is a single atomic step.
//
// Fire is idempotent: a second call on the same row is a no-op (the
// watchdog_fired_at IS NULL predicate no longer matches).
//
// Returns sql.ErrNoRows if the (issueID, taskID) pair does not exist,
// and nil on a successful or already-fired claim.
func (s *pgStore) Fire(ctx context.Context, row forward.LinkRow) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	const stmt = `
        UPDATE issue_task_links
           SET watchdog_fired_at = now()
         WHERE multica_issue_id = $1
           AND paperclip_task_id = $2
           AND watchdog_fired_at IS NULL`
	res, err := tx.ExecContext(ctx, stmt, row.MulticaIssueID, row.PaperclipTaskID)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		// Either the row does not exist, or it was already fired.
		// Distinguish the two: a missing row is an error (the
		// watchdog fired on a row that should exist), an already-fired
		// row is a no-op.
		var exists int
		err := tx.QueryRowContext(ctx, `
            SELECT 1 FROM issue_task_links
             WHERE multica_issue_id = $1 AND paperclip_task_id = $2`,
			row.MulticaIssueID, row.PaperclipTaskID).Scan(&exists)
		if err == sql.ErrNoRows {
			return sql.ErrNoRows
		}
		if err != nil {
			return err
		}
		// exists = 1 and watchdog_fired_at is set: idempotent no-op.
	}
	return tx.Commit()
}
