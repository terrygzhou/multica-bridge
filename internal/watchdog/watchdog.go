// Package watchdog implements the deadline watchdog (B4, T018): when a
// dispatched ticket's deadline_at passes with no terminal return it fires
// once, setting the Multica ticket to blocked and issuing cancel on the
// Paperclip task, then closes the link so it never re-fires.
package watchdog
