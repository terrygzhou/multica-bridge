package health

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
)

// TestCounters_RecordForward verifies the three outcome classes.
func TestCounters_RecordForward(t *testing.T) {
	c := NewCounters()
	c.RecordForward(true, false, false) // created
	c.RecordForward(false, true, false) // reused
	c.RecordForward(false, false, true) // failed
	c.RecordForward(false, false, true) // failed again

	s := c.Snapshot()
	if s.Dispatch.Total != 4 {
		t.Errorf("Dispatch.Total = %d, want 4", s.Dispatch.Total)
	}
	if s.Dispatch.Created != 1 {
		t.Errorf("Dispatch.Created = %d, want 1", s.Dispatch.Created)
	}
	if s.Dispatch.Reused != 1 {
		t.Errorf("Dispatch.Reused = %d, want 1", s.Dispatch.Reused)
	}
	if s.Dispatch.Failed != 2 {
		t.Errorf("Dispatch.Failed = %d, want 2", s.Dispatch.Failed)
	}
}

// TestCounters_RecordIngress verifies the ingress outcome classes.
func TestCounters_RecordIngress(t *testing.T) {
	c := NewCounters()
	c.RecordIngress(true, false, false)
	c.RecordIngress(false, true, false)
	c.RecordIngress(false, false, true)

	s := c.Snapshot()
	if s.Ingress.Total != 3 {
		t.Errorf("Ingress.Total = %d, want 3", s.Ingress.Total)
	}
	if s.Ingress.OK != 1 {
		t.Errorf("Ingress.OK = %d, want 1", s.Ingress.OK)
	}
	if s.Ingress.Permanent != 1 {
		t.Errorf("Ingress.Permanent = %d, want 1", s.Ingress.Permanent)
	}
	if s.Ingress.Transient != 1 {
		t.Errorf("Ingress.Transient = %d, want 1", s.Ingress.Transient)
	}
}

// TestCounters_RecordWatchdog verifies fire + missed-deadline recording.
func TestCounters_RecordWatchdog(t *testing.T) {
	c := NewCounters()
	c.RecordWatchdogSkipped()
	c.RecordWatchdogFired()
	c.RecordWatchdogFired()

	s := c.Snapshot()
	if s.Watchdog.Total != 3 {
		t.Errorf("Watchdog.Total = %d, want 3", s.Watchdog.Total)
	}
	if s.Watchdog.Fired != 2 {
		t.Errorf("Watchdog.Fired = %d, want 2", s.Watchdog.Fired)
	}
	if s.Watchdog.Skipped != 1 {
		t.Errorf("Watchdog.Skipped = %d, want 1", s.Watchdog.Skipped)
	}
	if s.DeadlineMissed != 2 {
		t.Errorf("DeadlineMissed = %d, want 2", s.DeadlineMissed)
	}
	if s.LastDeadlineMissAt == 0 {
		t.Error("LastDeadlineMissAt = 0, want a non-zero unix-nano timestamp")
	}
}

// TestCounters_NilSafe verifies that nil receivers are safe.
func TestCounters_NilSafe(t *testing.T) {
	var c *Counters
	c.RecordForward(true, false, false)
	c.RecordIngress(true, false, false)
	c.RecordWatchdogFired()
	c.RecordWatchdogSkipped()
	s := c.Snapshot()
	if s.Dispatch.Total != 0 {
		t.Errorf("nil Counters snapshot Dispatch.Total = %d, want 0", s.Dispatch.Total)
	}
}

// TestServer_Endpoints verifies /healthz, /readyz, and /metrics.
func TestServer_Endpoints(t *testing.T) {
	c := NewCounters()
	srv := NewServer(c)
	h := srv.Handler()

	// /healthz
	rr := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusOK {
		t.Errorf("/healthz status = %d, want 200", rr.Code)
	}
	if got := rr.Body.String(); got != "ok\n" {
		t.Errorf("/healthz body = %q, want %q", got, "ok\n")
	}

	// /readyz with no checks → always ready
	rr = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodGet, "/readyz", nil)
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusOK {
		t.Errorf("/readyz (no checks) status = %d, want 200", rr.Code)
	}
	if got := rr.Body.String(); got != "ready\n" {
		t.Errorf("/readyz (no checks) body = %q, want %q", got, "ready\n")
	}

	// /metrics renders the counters as JSON
	rr = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodGet, "/metrics", nil)
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusOK {
		t.Fatalf("/metrics status = %d, want 200", rr.Code)
	}
	var snap Snapshot
	if err := json.Unmarshal(rr.Body.Bytes(), &snap); err != nil {
		t.Fatalf("/metrics body is not JSON: %v", err)
	}
	if snap.Dispatch.Total != 0 {
		t.Errorf("/metrics Dispatch.Total = %d, want 0 (fresh counters)", snap.Dispatch.Total)
	}
}

// TestServer_ReadyWithChecks verifies the readiness aggregation.
func TestServer_ReadyWithChecks(t *testing.T) {
	passed := Check{Name: "postgres", Probe: func(context.Context) error { return nil }}
	failed := Check{Name: "gateway", Probe: func(context.Context) error {
		return context.DeadlineExceeded
	}}

	// All pass → 200
	srv := NewServer(NewCounters(), passed)
	rr := httptest.NewRecorder()
	h := srv.Handler()
	h.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if rr.Code != http.StatusOK {
		t.Errorf("all-pass /readyz status = %d, want 200", rr.Code)
	}

	// One fails → 503 with the failing name
	srv = NewServer(NewCounters(), passed, failed)
	rr = httptest.NewRecorder()
	h = srv.Handler()
	h.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if rr.Code != http.StatusServiceUnavailable {
		t.Errorf("mixed /readyz status = %d, want 503", rr.Code)
	}
	if got := rr.Body.String(); got != "not ready: gateway: context deadline exceeded\n" {
		t.Errorf("mixed /readyz body = %q", got)
	}
}

// TestServer_MethodNotAllowed verifies 405 on non-GET.
func TestServer_MethodNotAllowed(t *testing.T) {
	srv := NewServer(NewCounters())
	h := srv.Handler()
	for _, path := range []string{"/healthz", "/readyz", "/metrics"} {
		rr := httptest.NewRecorder()
		h.ServeHTTP(rr, httptest.NewRequest(http.MethodPost, path, nil))
		if rr.Code != http.StatusMethodNotAllowed {
			t.Errorf("POST %s status = %d, want 405", path, rr.Code)
		}
	}
}
