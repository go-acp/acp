// Package state builds the state of ACP sessions from their updates.
//
// A Client uses it to show sessions without its own bookkeeping. An Agent
// uses it to record updates and replay them when a session resumes.
package state
