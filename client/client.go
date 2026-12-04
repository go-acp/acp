// Package client implements the Client side of an ACP connection.
//
// [New] starts a [Conn] over an acp.Transport, for example a
// transport.Command that runs the Agent as a subprocess. Call
// [Conn.Initialize] first. Updates and requests from the Agent go to a
// [Handler]. Package state keeps the Client's view of its sessions, and
// [PermissionQueue] holds permission requests for a user interface.
//
// [Handler.SessionUpdate] runs in receive order and must not wait for the
// Agent: see acp.ErrBlockingCall.
package client

import (
	"context"
	"log/slog"
	"time"

	"github.com/go-acp/acp"
)

// Handler handles the messages that an Agent sends to a Client.
//
// A nil Handler ignores updates and answers permission requests with the
// cancelled outcome. Optional interfaces add more: [ElicitationHandler], [acp.ExtensionHandler]
// and [Observer].
type Handler interface {
	// SessionUpdate handles a session/update notification. Calls happen
	// one at a time, in receive order, which the spec requires. A call must
	// not wait for a response from the Agent: such a call returns
	// [acp.ErrBlockingCall]. ctx ends when SessionUpdate returns.
	SessionUpdate(ctx context.Context, notification *acp.UpdateSessionNotification)
	// RequestPermission asks the user to authorize an operation. It runs
	// in its own goroutine, so it can wait for the user. ctx is cancelled
	// when the Agent withdraws the request with $/cancel_request; when
	// RequestPermission then returns an error, the SDK answers with the
	// cancelled outcome.
	RequestPermission(ctx context.Context, request *acp.RequestPermissionRequest) (*acp.RequestPermissionResponse, error)
}

// ElicitationHandler is an optional interface for a Handler. A
// Client that advertises elicitation modes in initialize must implement
// it.
type ElicitationHandler interface {
	// CreateElicitation runs in its own goroutine. When ctx is cancelled
	// by the Agent and it returns an error, the SDK answers with the
	// cancel action.
	CreateElicitation(ctx context.Context, request *acp.CreateElicitationRequest) (*acp.CreateElicitationResponse, error)
	// CompleteElicitation runs in receive order, like SessionUpdate. The
	// SDK passes every elicitationId. The spec requires the Client to
	// ignore an unknown or already completed ID.
	CompleteElicitation(ctx context.Context, notification *acp.CompleteElicitationNotification)
}

// Observer sees what passes through a Conn, in receive order:
// the order in which the spec says a Client applies it. The state package's
// Store implements it. Its methods must not block or call the connection.
//
// New hooks for an observer arrive as optional interfaces, so that an
// observer written today keeps compiling. The SDK passes params and
// results that the caller and the handler share: an observer must not
// change them.
type Observer interface {
	// ObserveUpdate sees each session/update, before the handler.
	ObserveUpdate(notification *acp.UpdateSessionNotification)
	// ObserveRequest sees each request from the Agent, before its handler
	// starts. params is the decoded request, such as a
	// *RequestPermissionRequest.
	ObserveRequest(method string, params any)
	// ObserveCall sees each request to the Agent, before it is sent.
	ObserveCall(method string, params any)
	// ObserveResult sees the outcome of each request to the Agent once,
	// in receive order with the updates, before the call returns. It also
	// sees outcomes that the caller no longer waits for: a late response
	// after the caller's context ended, a failed write, or the end of the
	// connection. result is the decoded result, or nil when err is set.
	// The caller gets the same result value, so an observer that keeps
	// parts of it must not change them.
	ObserveResult(method string, params, result any, err error)
}

// DefaultPromptCancelGrace is how long [Conn.Prompt] waits for the
// Agent's answer after its context ends.
const DefaultPromptCancelGrace = 5 * time.Second

// Options configures a Conn.
type Options struct {
	// Logger receives protocol problems that have no other place to go.
	// Nil discards them. The SDK never writes logs to the transport.
	Logger *slog.Logger
	// StrictDecoding turns off the lenient decoding that the schema allows.
	StrictDecoding bool
	// PromptCancelGrace is how long Prompt waits for an answer after its
	// context ends. Zero means DefaultPromptCancelGrace.
	PromptCancelGrace time.Duration
	// Observer, when set, sees updates, requests and results in receive
	// order, for example a *state.Store.
	Observer Observer
}

// Conn is the Client side of a connection: it calls an Agent. [New]
// returns it.
//
// The SDK is the only implementation. A test fake can embed Conn, so that
// methods added later do not break it.
type Conn interface {
	// Close closes the connection and its transport at once.
	Close() error

	// Wait waits until the Agent ends the connection, then closes it.
	Wait() error

	// Done returns a channel that is closed when the connection's input ends.
	Done() <-chan struct{}

	// Initialize negotiates the protocol version and exchanges capabilities.
	// A zero ProtocolVersion is set to 2. The Client can repeat Initialize
	// before its first other call.
	//
	// It returns an error when the Agent selects a version other than 2: this
	// package implements version 2 only. An Agent that supports no version at
	// or below the requested one answers with an *Error with code
	// [ErrorCodeUnsupportedProtocolVersion]. In both cases,
	// errors.Is(err, ErrorCodeUnsupportedProtocolVersion) is true.
	//
	// The connection keeps request and the response for its capability
	// checks. Do not change them after the call.
	Initialize(ctx context.Context, request *acp.InitializeRequest) (*acp.InitializeResponse, error)

	// AgentInitialization returns the Agent's initialize response, or nil
	// before Initialize succeeded. The SDK reads it for capability checks:
	// treat it as read-only.
	AgentInitialization() *acp.InitializeResponse

	// NewSession creates a session.
	NewSession(ctx context.Context, request *acp.NewSessionRequest) (*acp.NewSessionResponse, error)

	// ResumeSession resumes a session. With ReplayFrom set, the Agent replays
	// the history as session updates before it answers; ResumeSession returns
	// after the handler has seen all of them.
	ResumeSession(ctx context.Context, request *acp.ResumeSessionRequest) (*acp.ResumeSessionResponse, error)

	// ListSessions lists the sessions the Agent knows. The unstable
	// request.Archived filter needs the session.archive capability.
	ListSessions(ctx context.Context, request *acp.ListSessionsRequest) (*acp.ListSessionsResponse, error)

	// CloseSession closes an active session. A -32002 answer counts as
	// success, as the spec says.
	CloseSession(ctx context.Context, request *acp.CloseSessionRequest) (*acp.CloseSessionResponse, error)

	// DeleteSession deletes a session. It needs the session.delete capability.
	// A -32002 answer counts as success, as the spec says.
	DeleteSession(ctx context.Context, request *acp.DeleteSessionRequest) (*acp.DeleteSessionResponse, error)

	// SetConfigOption sets a session configuration option.
	SetConfigOption(ctx context.Context, request *acp.SetSessionConfigOptionRequest) (*acp.SetSessionConfigOptionResponse, error)

	// SetSessionTitle sets the title of a session. It needs the
	// session.title capability. The session does not have to be active on
	// the connection. The response has the title that the Agent stored,
	// which can differ from request.Title: show that one.
	//
	// Unstable: session/set_title is only in the unstable schema
	// (schema.unstable.json). It can change or go away with any schema update.
	SetSessionTitle(ctx context.Context, request *acp.SetSessionTitleRequest) (*acp.SetSessionTitleResponse, error)

	// SessionStatus asks whether the Agent has a session in memory, without
	// side effects. It needs the session.status capability. A session that
	// the Agent does not know gets -32002. Treat a status that is not a
	// known value as saved, as the spec requires. Open does not make the
	// session active on this connection: resume it before a prompt.
	//
	// Unstable: session/status is only in the unstable schema
	// (schema.unstable.json). It can change or go away with any schema update.
	SessionStatus(ctx context.Context, request *acp.SessionStatusRequest) (*acp.SessionStatusResponse, error)

	// SessionOptions returns the config options, and advisory commands, that
	// a session would start with, without creating or resuming one. It needs
	// the session.options capability, which also allows configOptions on
	// NewSession, ResumeSession and ForkSession. With request.SessionID, it
	// returns what a resume of that session would return. Do not call it on
	// a timer: the Agent can start its runtime for each call.
	//
	// Unstable: session/options is only in the unstable schema
	// (schema.unstable.json). It can change or go away with any schema update.
	SessionOptions(ctx context.Context, request *acp.SessionOptionsRequest) (*acp.SessionOptionsResponse, error)

	// ArchiveSession hides a session from the default session/list results.
	// It needs the session.archive capability, which also allows the
	// Archived filter of ListSessions. An active session is closed first, as
	// with CloseSession. A session that does not exist gets -32002, which is
	// an error here, unlike for DeleteSession.
	//
	// Unstable: session/archive is only in the unstable schema
	// (schema.unstable.json). It can change or go away with any schema update.
	ArchiveSession(ctx context.Context, request *acp.ArchiveSessionRequest) (*acp.ArchiveSessionResponse, error)

	// UnarchiveSession returns an archived session to the default
	// session/list results. It needs the session.archive capability. It does
	// not resume the session: call it before ResumeSession to continue an
	// archived session. A session that does not exist gets -32002.
	//
	// Unstable: session/unarchive is only in the unstable schema
	// (schema.unstable.json). It can change or go away with any schema update.
	UnarchiveSession(ctx context.Context, request *acp.UnarchiveSessionRequest) (*acp.UnarchiveSessionResponse, error)

	// ForkSession creates a new session from the history of an existing
	// one, which does not have to be active. It needs the session.fork
	// capability, and checks the optional setup members as NewSession does.
	// The new session is active from the response: prompt it without a
	// resume. With request.CursorID, send only a cursor that the Agent
	// announced on the source session and that advertises fork.
	//
	// Unstable: session/fork is only in the unstable schema
	// (schema.unstable.json). It can change or go away with any schema update.
	ForkSession(ctx context.Context, request *acp.ForkSessionRequest) (*acp.ForkSessionResponse, error)

	// Prompt sends a user message. It returns when the Agent inserts the
	// message, with its messageId. It does not wait for the work: the Agent
	// reports work and completion with session updates.
	//
	// When request.IdempotencyKey is empty, Prompt sets it to a random UUID,
	// so that the caller can retry the same request safely.
	//
	// When ctx ends before the answer, Prompt sends $/cancel_request and waits
	// a short grace period, because a prompt that was inserted still gets a
	// successful answer. An error with code [ErrorCodeRequestCancelled] means
	// the message was not inserted. [ErrPromptOutcomeUnknown] means no valid
	// answer arrived, because ctx ended, the connection ended or the response
	// was invalid, and the message may have been inserted.
	Prompt(ctx context.Context, request *acp.PromptRequest) (*acp.PromptResponse, error)

	// CancelSession sends session/cancel: it cancels the session's foreground
	// work and the prompts the Agent received before it and has not inserted.
	// For a child session, send it only while the child advertises cancel.
	CancelSession(ctx context.Context, notification *acp.CancelSessionNotification) error

	// CancelToolCall stops one tool call that advertises capabilities.cancel.
	CancelToolCall(ctx context.Context, request *acp.CancelToolCallRequest) (*acp.CancelToolCallResponse, error)

	// CancelTerminal stops one terminal that advertises capabilities.cancel.
	CancelTerminal(ctx context.Context, request *acp.CancelTerminalRequest) (*acp.CancelTerminalResponse, error)

	// Login authenticates with one of the Agent's authMethods.
	Login(ctx context.Context, request *acp.LoginAuthRequest) (*acp.LoginAuthResponse, error)

	// Logout ends the authenticated state.
	Logout(ctx context.Context, request *acp.LogoutAuthRequest) (*acp.LogoutAuthResponse, error)

	// CallExtension sends a custom request. method must begin with "_".
	CallExtension(ctx context.Context, method string, params, result any) error

	// NotifyExtension sends a custom notification. method must begin with "_".
	NotifyExtension(ctx context.Context, method string, params any) error
}
