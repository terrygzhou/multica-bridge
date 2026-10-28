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
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background())
	defer stop()

	if err := run(ctx); err != nil {
		fmt.Fprintln(os.Stderr, "bridge:", err)
		os.Exit(1)
	}
}

// run wires up the service's components. The skeleton wires only the
// health endpoints; forward, ingress, watchdog, dirsync, and workfolder
// are composed here as they land (T009-T020).
func run(ctx context.Context) error {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok\n"))
	})
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, r *http.Request) {
		// Postgres-backed readiness is added with the config store.
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ready\n"))
	})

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
