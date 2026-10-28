// Package ingress implements the event-ingress side (B3, T016): on a
// terminal Paperclip task.status_changed webhook it verifies HMAC-SHA256,
// read-backs the task for its summary/deliverable ref, then signs and
// POSTs the terminal event to the Multica ingress endpoint.
package ingress
