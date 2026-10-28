// Package forward implements the forward dispatcher (B2, T012): on a
// Multica ticket assignment it calls Paperclip read_task (dedup check),
// create_task (with origin_kind='multica' markers), and subscribe_events,
// then records the issue_task_links row with deadline_at.
//
// This skeleton provides the package seam; the dispatcher is implemented
// in T012 with T009's MCP client.
package forward
