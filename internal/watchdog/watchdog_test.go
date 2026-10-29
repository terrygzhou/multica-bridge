package watchdog

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/multica-ai/bridge/internal/forward"
	"github.com/multica-ai/bridge/internal/health"
	"github.com/multica-ai/bridge/internal/mcp"
)

// stubGateway records CallToolWithOrigin calls and returns a canned error.
type stubGateway struct {
	calls []string
	err   error
}

func (g *stubGateway) CallTool(name string, args map[string]any) (json.RawMessage, error) {
	g.calls = append(g.calls, name)
	return nil, g.err
}

func (g *stubGateway) CallToolWithOrigin(name string, args map[string]any, originID string) (json.RawMessage, error) {
	g.calls = append(g.calls, name+"("+originID+")")
	return nil, g.err
}

var _ forward.Gateway = (*stubGateway)(nil)

// TestScan_FiresOnMissedRows verifies fire + counter recording.
func TestScan_FiresOnMissedRows(t *testing.T) {
	gw := &stubGateway{}
	var ticketCalls []string
	ticket := func(_ context.Context, id string) error {
		ticketCalls = append(ticketCalls, id)
		return nil
	}
	c := health.NewCounters()
	w := New(Config{
		Gateway:  gw,
		Ticket:   ticket,
		Counters: c,
	})

	now := time.Now()
	rows := []forward.LinkRow{
		{MulticaIssueID: "i1", PaperclipTaskID: "pct_1", DeadlineAt: now.Add(-1 * time.Hour), OriginID: "o1"},
		{MulticaIssueID: "i2", PaperclipTaskID: "pct_2", DeadlineAt: now.Add(-2 * time.Hour), OriginID: "o2"},
		{MulticaIssueID: "i3", PaperclipTaskID: "pct_3", DeadlineAt: now.Add(1 * time.Hour), OriginID: "o3"}, // not yet missed
	}

	fired, err := w.Scan(context.Background(), now, rows)
	if err != nil {
		t.Fatalf("Scan: %v", err)
	}
	if fired != 2 {
		t.Errorf("fired = %d, want 2", fired)
	}
	// i3 not yet missed → not fired.
	if len(ticketCalls) != 2 || ticketCalls[0] != "i1" || ticketCalls[1] != "i2" {
		t.Errorf("ticket calls = %v, want [i1 i2]", ticketCalls)
	}
	if len(gw.calls) != 2 || gw.calls[0] != "paperclip_cancel_task(o1)" || gw.calls[1] != "paperclip_cancel_task(o2)" {
		t.Errorf("gateway calls = %v", gw.calls)
	}
	s := c.Snapshot()
	if s.Watchdog.Fired != 2 {
		t.Errorf("Watchdog.Fired = %d, want 2", s.Watchdog.Fired)
	}
	if s.DeadlineMissed != 2 {
		t.Errorf("DeadlineMissed = %d, want 2", s.DeadlineMissed)
	}
}

// TestScan_TransientFailureDoesNotRecord verifies that a transient cancel
// failure leaves the fire un-recorded so the next scan retries.
func TestScan_TransientFailureDoesNotRecord(t *testing.T) {
	gw := &stubGateway{err: errors.New("gateway timeout")}
	c := health.NewCounters()
	w := New(Config{
		Gateway:  gw,
		Ticket:   func(context.Context, string) error { return nil },
		Counters: c,
	})
	now := time.Now()
	rows := []forward.LinkRow{
		{MulticaIssueID: "i1", PaperclipTaskID: "pct_1", DeadlineAt: now.Add(-1 * time.Hour), OriginID: "o1"},
	}
	fired, err := w.Scan(context.Background(), now, rows)
	if fired != 0 {
		t.Errorf("fired = %d, want 0 (transient failure)", fired)
	}
	if err == nil {
		t.Error("expected an error from a transient cancel failure")
	}
	s := c.Snapshot()
	if s.Watchdog.Fired != 0 {
		t.Errorf("Watchdog.Fired = %d, want 0 after transient failure", s.Watchdog.Fired)
	}
	if s.DeadlineMissed != 0 {
		t.Errorf("DeadlineMissed = %d, want 0 after transient failure", s.DeadlineMissed)
	}
}

// TestScan_PermanentFailureRecordsFire verifies that a permanent cancel
// failure records the fire (the deadline passed; the operator observes
// the error).
func TestScan_PermanentFailureRecordsFire(t *testing.T) {
	permanent := &mcp.PermanentError{Message: "auth_failed"}
	gw := &stubGateway{err: permanent}
	c := health.NewCounters()
	w := New(Config{
		Gateway:  gw,
		Ticket:   func(context.Context, string) error { return nil },
		Counters: c,
	})
	now := time.Now()
	rows := []forward.LinkRow{
		{MulticaIssueID: "i1", PaperclipTaskID: "pct_1", DeadlineAt: now.Add(-1 * time.Hour), OriginID: "o1"},
	}
	fired, err := w.Scan(context.Background(), now, rows)
	if err != nil {
		t.Fatalf("Scan: %v", err)
	}
	if fired != 1 {
		t.Errorf("fired = %d, want 1 (permanent failure still records)", fired)
	}
	s := c.Snapshot()
	if s.Watchdog.Fired != 1 {
		t.Errorf("Watchdog.Fired = %d, want 1", s.Watchdog.Fired)
	}
	if s.DeadlineMissed != 1 {
		t.Errorf("DeadlineMissed = %d, want 1", s.DeadlineMissed)
	}
}

// TestScan_EmptyRows verifies the no-rows path records a skip.
func TestScan_EmptyRows(t *testing.T) {
	c := health.NewCounters()
	w := New(Config{
		Gateway:  &stubGateway{},
		Ticket:   func(context.Context, string) error { return nil },
		Counters: c,
	})
	fired, err := w.Scan(context.Background(), time.Now(), nil)
	if err != nil {
		t.Fatalf("Scan: %v", err)
	}
	if fired != 0 {
		t.Errorf("fired = %d, want 0", fired)
	}
	s := c.Snapshot()
	if s.Watchdog.Skipped != 1 {
		t.Errorf("Watchdog.Skipped = %d, want 1", s.Watchdog.Skipped)
	}
}
