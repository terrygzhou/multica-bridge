// Package health implements the observability endpoints (B6, T020):
// liveness/readiness probes and dispatch/ingress/watchdog counters.
//
// The package exposes two pieces:
//
//   - Counters: a thread-safe, dependency-free counter set that the
//     forward, ingress, and watchdog services record their outcomes into.
//     Counters are process-lifetime gauges; the /metrics endpoint renders
//     them as JSON so operators and alerting can scrape one endpoint.
//   - Server: a net/http handler bundle wiring /healthz (liveness),
//     /readyz (readiness, driven by registered checks such as a Postgres
//     "SELECT 1" probe), and /metrics (the counters snapshot) into a
//     *http.ServeMux.
//
// Deadline-missed alerts: the watchdog records a counter every time a
// deadline_at passes without a terminal return and the watchdog fires
// (blocked + cancel). The /metrics endpoint surfaces that counter; an
// operator alert scrapes /metrics and pages when deadline_missed > 0
// (or when the rate over a window exceeds a threshold). The package
// itself does not page — it exposes the signal.
package health

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"sync/atomic"
	"time"
)

// Counters is the bridge's process-lifetime counter set. All fields are
// atomic; the type is safe for concurrent use by the forward dispatcher,
// ingress client, and watchdog.
//
// The counters are gauges, not monotonic totals with a reset: the bridge
// is a low-frequency pilot service (one workspace/company pair, one
// instance), so process-lifetime counts are the useful unit. A restart
// intentionally zeroes them.
type Counters struct {
	// Dispatch outcomes (forward dispatcher).
	DispatchTotal     atomic.Uint64 // every Dispatch() call
	DispatchCreated   atomic.Uint64 // first dispatch (create_task issued)
	DispatchReused    atomic.Uint64 // dedup hit (task already existed)
	DispatchFailed    atomic.Uint64 // Dispatch() returned an error

	// Ingress outcomes (signed-event delivery to Multica).
	IngressTotal      atomic.Uint64 // every Post() call
	IngressOK         atomic.Uint64 // 2xx delivery
	IngressPermanent  atomic.Uint64 // 4xx-class permanent failure
	IngressTransient  atomic.Uint64 // 5xx / network after final retry

	// Watchdog outcomes (deadline enforcement).
	WatchdogTotal  atomic.Uint64 // every watchdog scan pass
	WatchdogFired  atomic.Uint64 // fired: blocked + cancel issued
	WatchdogSkipped atomic.Uint64 // link row already closed; no fire

	// Deadline-missed: the number of links whose deadline_at passed with
	// no terminal return, i.e. the events that triggered a fire. This is
	// the alerting signal for deadline misses (FR-009). It counts fired
	// misses, not scans.
	DeadlineMissed atomic.Uint64

	// LastDeadlineMissAt tracks when the most recent deadline miss fired,
	// so an alert or operator can see recency, not just a count.
	// Stored as unix nanoseconds; zero means "never".
	LastDeadlineMissAt atomic.Int64
}

// NewCounters returns an empty counter set ready for use.
func NewCounters() *Counters { return &Counters{} }

// RecordForward records one forward-dispatch outcome. Call it at the
// end of every Dispatch() attempt with the outcome flags.
func (c *Counters) RecordForward(created, reused, failed bool) {
	if c == nil {
		return
	}
	c.DispatchTotal.Add(1)
	switch {
	case failed:
		c.DispatchFailed.Add(1)
	case reused:
		c.DispatchReused.Add(1)
	case created:
		c.DispatchCreated.Add(1)
	}
}

// RecordIngress records one ingress delivery outcome.
func (c *Counters) RecordIngress(ok, permanent, transient bool) {
	if c == nil {
		return
	}
	c.IngressTotal.Add(1)
	switch {
	case ok:
		c.IngressOK.Add(1)
	case permanent:
		c.IngressPermanent.Add(1)
	case transient:
		c.IngressTransient.Add(1)
	}
}

// RecordWatchdogFired records one watchdog fire (deadline missed,
// blocked + cancel issued) and bumps the deadline-missed alert counter.
func (c *Counters) RecordWatchdogFired() {
	if c == nil {
		return
	}
	c.WatchdogTotal.Add(1)
	c.WatchdogFired.Add(1)
	c.DeadlineMissed.Add(1)
	c.LastDeadlineMissAt.Store(time.Now().UnixNano())
}

// RecordWatchdogSkipped records a scan pass that found no new misses.
func (c *Counters) RecordWatchdogSkipped() {
	if c == nil {
		return
	}
	c.WatchdogTotal.Add(1)
	c.WatchdogSkipped.Add(1)
}

// Snapshot is a JSON-serializable view of the counters, suitable for
// the /metrics endpoint and for tests.
type Snapshot struct {
	Dispatch struct {
		Total    uint64 `json:"total"`
		Created  uint64 `json:"created"`
		Reused   uint64 `json:"reused"`
		Failed   uint64 `json:"failed"`
	} `json:"dispatch"`
	Ingress struct {
		Total      uint64 `json:"total"`
		OK         uint64 `json:"ok"`
		Permanent  uint64 `json:"permanent"`
		Transient  uint64 `json:"transient"`
	} `json:"ingress"`
	Watchdog struct {
		Total    uint64 `json:"total"`
		Fired    uint64 `json:"fired"`
		Skipped  uint64 `json:"skipped"`
	} `json:"watchdog"`
	DeadlineMissed     uint64 `json:"deadline_missed"`
	LastDeadlineMissAt int64  `json:"last_deadline_miss_at_unix_nano"`
}

// Snapshot returns a consistent point-in-time view of the counters.
func (c *Counters) Snapshot() Snapshot {
	if c == nil {
		return Snapshot{}
	}
	var s Snapshot
	s.Dispatch.Total = c.DispatchTotal.Load()
	s.Dispatch.Created = c.DispatchCreated.Load()
	s.Dispatch.Reused = c.DispatchReused.Load()
	s.Dispatch.Failed = c.DispatchFailed.Load()
	s.Ingress.Total = c.IngressTotal.Load()
	s.Ingress.OK = c.IngressOK.Load()
	s.Ingress.Permanent = c.IngressPermanent.Load()
	s.Ingress.Transient = c.IngressTransient.Load()
	s.Watchdog.Total = c.WatchdogTotal.Load()
	s.Watchdog.Fired = c.WatchdogFired.Load()
	s.Watchdog.Skipped = c.WatchdogSkipped.Load()
	s.DeadlineMissed = c.DeadlineMissed.Load()
	s.LastDeadlineMissAt = c.LastDeadlineMissAt.Load()
	return s
}

// Check reports the readiness of one dependency. A check returning a
// non-nil error marks the service not-ready; the /readyz endpoint
// aggregates all registered checks and returns 200 only when every
// check is clean.
type Check struct {
	// Name identifies the dependency (e.g. "postgres").
	Name string
	// Probe runs the readiness probe. It should be fast (a few ms) and
	// must not block on a long-lived connection pool.
	Probe func(ctx context.Context) error
}

// Server bundles the health endpoints into an http.Handler.
type Server struct {
	counters *Counters
	// checks is the list of readiness checks; nil or empty means the
	// service is always ready.
	checks []Check
}

// NewServer wires a Server with the given readiness checks. Pass no
// checks to get a service that is always ready (useful for the
// skeleton binary before a Postgres-backed config store lands).
func NewServer(c *Counters, checks ...Check) *Server {
	return &Server{counters: c, checks: checks}
}

// Counters returns the counter set the Server exposes on /metrics.
func (s *Server) Counters() *Counters {
	if s == nil || s.counters == nil {
		return NewCounters()
	}
	return s.counters
}

// Handler builds the mux with the three endpoints:
//
//	GET /healthz   200 "ok"  — liveness: the process is up.
//	GET /readyz    200 "ready" / 503 "not ready: <reasons>"
//	GET /metrics   200 JSON counter snapshot.
//
// Methods other than GET on any endpoint return 405.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()

	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok\n"))
	})

	mux.HandleFunc("/readyz", s.handleReadiness)
	mux.HandleFunc("/metrics", s.handleMetrics)

	return mux
}

// handleReadiness runs every registered check with a 5 s budget per
// check. All pass → 200 "ready"; any fail → 503 with the failing
// check names so an operator knows which dependency is down.
func (s *Server) handleReadiness(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	if len(s.checks) == 0 {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ready\n"))
		return
	}

	var failing []string
	for _, ck := range s.checks {
		ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
		err := ck.Probe(ctx)
		cancel()
		if err != nil {
			failing = append(failing, fmt.Sprintf("%s: %v", ck.Name, err))
		}
	}
	if len(failing) > 0 {
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte("not ready: " + join(failing, "; ") + "\n"))
		return
	}
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("ready\n"))
}

// handleMetrics renders the counter snapshot as JSON. The endpoint is
// the operator alerting surface: scrape it, look at deadline_missed,
// page when it increments.
func (s *Server) handleMetrics(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	snap := s.Counters().Snapshot()
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	enc := json.NewEncoder(w)
	if err := enc.Encode(snap); err != nil {
		// The headers are already sent; nothing left to do.
		_ = err
	}
}

// join concatenates strings with sep.
func join(xs []string, sep string) string {
	if len(xs) == 0 {
		return ""
	}
	out := xs[0]
	for _, x := range xs[1:] {
		out += sep + x
	}
	return out
}
