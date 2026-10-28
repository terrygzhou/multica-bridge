// Package health implements the observability endpoints (B6, T020):
// liveness/readiness probes and dispatch/ingress/watchdog counters.
// The skeleton's probes live in cmd/bridge; this package gains the
// counters and Postgres-backed readiness in T020.
package health
