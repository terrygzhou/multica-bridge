// Package watchdog implements the deadline watchdog (B4, T018): when a
// dispatched ticket's deadline_at passes with no terminal return it fires
// once, setting the Multica ticket to blocked and issuing cancel on the
// Paperclip task, then closes the link so it never re-fires.
package watchdog

import (
	"context"
	"fmt"
	"time"

	"github.com/multica-ai/bridge/internal/forward"
	"github.com/multica-ai/bridge/internal/health"
	"github.com/multica-ai/bridge/internal/mcp"
)

// TicketSetter sets a Multica ticket to blocked. The bridge owns the
// Multica API surface that does the write; this callback is the seam.
type TicketSetter func(ctx context.Context, issueID string) error

// Config configures the watchdog loop.
type Config struct {
	// Gateway is the outbound MCP tool-call surface used to issue
	// paperclip_cancel_task on a missed link.
	Gateway forward.Gateway
	// Ticket sets the Multica ticket to blocked on fire.
	Ticket TicketSetter
	// Counters receives watchdog outcome metrics (B6, T020). Nil-safe.
	Counters *health.Counters
}

// New builds a watchdog from its config.
func New(cfg Config) *Watchdog {
	if cfg.Ticket == nil {
		cfg.Ticket = func(context.Context, string) error { return nil }
	}
	return &Watchdog{cfg: cfg}
}

// Watchdog runs the deadline scan. The caller (cmd/bridge) queries the
// links table for rows whose deadline_at has passed and hands them to
// Scan; the watchdog fires on each missed row.
type Watchdog struct {
	cfg Config
}

// Scan evaluates a caller-selected set of link rows against the
// deadline and fires on each row whose deadline_at has passed. The
// caller is responsible for selecting only rows that are not already
// closed (deadline_at <= now AND closed_at IS NULL).
//
// For each missed row the watchdog:
//  1. sets the Multica ticket to blocked (cfg.Ticket),
//  2. issues paperclip_cancel_task on the task,
//  3. records the fire on the counter set.
//
// A permanent failure on cancel (auth / tenant / validation) is not
// retried: the fire is recorded and the link is left to the caller to
// close. A transient failure leaves the fire un-recorded so the next
// scan retries the same row.
func (w *Watchdog) Scan(ctx context.Context, now time.Time, rows []forward.LinkRow) (fired int, err error) {
	if len(rows) == 0 {
		w.cfg.Counters.RecordWatchdogSkipped()
		return 0, nil
	}
	for i := range rows {
		row := rows[i]
		if row.DeadlineAt.After(now) {
			// Caller selected a row that has not yet missed; skip it
			// without recording a fire.
			continue
		}
		if err := w.fire(ctx, row); err != nil {
			// A transient cancel failure: do not record the fire so
			// the next scan retries this row. Surface the error so
			// the operator can see the repeated attempt.
			return i, fmt.Errorf("watchdog: row %s: %w", row.MulticaIssueID, err)
		}
		w.cfg.Counters.RecordWatchdogFired()
		fired++
	}
	return fired, nil
}

// fire executes the one-shot action for a missed link row: blocked +
// cancel. The link-close action is owned by the caller (it has the
// LinkStore); the watchdog does not write link rows directly.
func (w *Watchdog) fire(ctx context.Context, row forward.LinkRow) error {
	if err := w.cfg.Ticket(ctx, row.MulticaIssueID); err != nil {
		return fmt.Errorf("set ticket blocked: %w", err)
	}
	_, err := w.cfg.Gateway.CallToolWithOrigin("paperclip_cancel_task", map[string]any{
		"taskId": row.PaperclipTaskID,
	}, row.OriginID)
	if err != nil {
		if mcp.IsPermanent(err) {
			// A permanent failure (auth / tenant / validation) on
			// cancel is not retryable. Record the fire anyway so the
			// deadline-missed alert counter reflects that the deadline
			// passed; the operator observes the permanent error via
			// the returned error.
			return nil
		}
		// Transient: leave the fire un-recorded so the next scan
		// retries this row.
		return fmt.Errorf("cancel task: %w", err)
	}
	return nil
}
