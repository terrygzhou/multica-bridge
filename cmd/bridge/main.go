// Command bridge is the Multica ↔ Paperclip integration bridge service.
//
// It owns all new cross-platform logic:
//   - forward:  Multica ticket -> Paperclip task (create + subscribe, origin-dedup)
//   - ingress:  Paperclip terminal events -> Multica ingress (HMAC-signed webhook)
//   - watchdog: deadline enforcement (missed ack -> blocked + cancel)
//   - dirsync:  Multica members/agent principals -> Paperclip board users/agents
//   - workfolder: shared remote git worktrees, one owner per branch
//   - health:   liveness/readiness probes and counters
//
// It builds to a single static binary and keeps its mapping state in Postgres.
package main

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"os/signal"

	"github.com/multica-ai/bridge/internal/health"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background())
	defer stop()

	if err := run(ctx); err != nil {
		fmt.Fprintln(os.Stderr, "bridge:", err)
		os.Exit(1)
	}
}

// run wires up the service's components. The health server owns the
// liveness/readiness/metrics endpoints and the shared counter set that
// the forward, ingress, and watchdog services record outcomes into
// (B6, T020).
func run(ctx context.Context) error {
	// One counter set is shared across all services so /metrics is a
	// single source of truth for deadline misses, dispatch outcomes,
	// and ingress delivery.
	counters := health.NewCounters()
	hl := health.NewServer(counters)
	mux := hl.Handler()

	srv := &http.Server{Addr: addrFromEnv(), Handler: mux}

	errCh := make(chan error, 1)
	go func() {
		errCh <- srv.ListenAndServe()
	}()

	select {
	case <-ctx.Done():
		_ = srv.Close()
		return nil
	case err := <-errCh:
		return err
	}
}

// addrFromEnv reads the HTTP listen address; defaults to 127.0.0.1:8471.
func addrFromEnv() string {
	if a := os.Getenv("BRIDGE_ADDR"); a != "" {
		return a
	}
	return "127.0.0.1:8471"
}
