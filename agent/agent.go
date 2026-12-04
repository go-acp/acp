// Package agent implements the Agent side of an ACP connection.
//
// [New] prepares a [Conn] over an acp.Transport. [Conn.Serve] runs it with
// a [SessionServer], and [Conn.ServePrompts] with a [PromptHandler]. The
// SDK answers initialize, checks requests, enforces the session lifecycle
// and, with Serve, holds prompts in receive order. Each session has one [Session] handle, which sends
// updates and requests for it.
//
// Handlers that run in receive order must not wait for the Client: see
// acp.ErrBlockingCall.
package agent

import (
	"context"
	"log/slog"

	"github.com/go-acp/acp"
)

// Handler handles the baseline session methods that a Client sends.
//
// The SDK answers initialize itself, from [Options]. It advertises
// capabilities.session, because an Agent implements the session methods.
// Optional interfaces add methods: [SessionDeleter], [ConfigOptionSetter],
// [ToolCallCanceller], [TerminalCanceller], [Authenticator] and
// [acp.ExtensionHandler]. Unstable optional interfaces add the methods
// that only the unstable schema has: [SessionTitleSetter],
// [SessionStatusReporter], [SessionOptionsResolver], [SessionArchiver] and
// [SessionForker].
//
// [SessionServer] (the SDK runs the prompt loop) and [PromptHandler] (the
// Agent handles each prompt) add the prompt methods to it. Request methods
// run in their own goroutines.
type Handler interface {
	// NewSession creates a session. The session is active on the
	// connection from the successful response.
	NewSession(ctx context.Context, request *acp.NewSessionRequest) (*acp.NewSessionResponse, error)
	// ResumeSession resumes a session. Before it returns, it sends any
	// requested replay, replay_complete, and the current state_update
	// through [Conn.Session].
	ResumeSession(ctx context.Context, request *acp.ResumeSessionRequest) (*acp.ResumeSessionResponse, error)
	// ListSessions lists sessions.
	ListSessions(ctx context.Context, request *acp.ListSessionsRequest) (*acp.ListSessionsResponse, error)
	// CloseSession cancels the session's work as session/cancel does, stops
	// its background work, and frees its resources. Before it returns, it
	// sends the final updates and cancels its pending permission requests.
	// When it returns, the SDK answers every prompt of the session that is
	// not answered with -32800, sends the response, and from then on fails
	// sends for the session with [ErrSessionClosed].
	//
	// The SDK answers session/close itself, without calling CloseSession,
	// for a session that is not active on the connection.
	CloseSession(ctx context.Context, request *acp.CloseSessionRequest) (*acp.CloseSessionResponse, error)
}

// PromptHandler receives prompts and session/cancel directly, for an Agent
// served with [Conn.ServePrompts]. It is the low-level form: the Agent
// decides when to insert each prompt and answers it itself, usually with a
// [PromptQueue].
//
// On session/close and session/delete, the SDK cancels the context of a
// turn that runs in [Session.RunTurn] and waits until RunTurn returns,
// before it calls CloseSession or DeleteSession. Work that ignores its
// context blocks the close.
type PromptHandler interface {
	Handler
	// Prompt receives a session/prompt request. It runs in receive order
	// and must return quickly: it decides to insert the message now or
	// later, and answers with [PromptCall.Insert] or [PromptCall.Reject],
	// from any goroutine. ctx is cancelled when the Client withdraws the
	// request with $/cancel_request, and when the call is answered.
	Prompt(ctx context.Context, call *PromptCall)
	// Cancel receives session/cancel for an active session, or for a child
	// session whose latest subagent_update advertises capabilities.cancel.
	// It runs in receive order, so every prompt received before it was
	// already given to Prompt. It must return quickly: it starts the
	// cancellation and answers the prompts it holds with -32800. A turn
	// that runs in [Session.RunTurn] is cancelled before Cancel runs.
	Cancel(ctx context.Context, notification *acp.CancelSessionNotification)
}

// SessionServer serves the prompts of each session in one goroutine, for
// an Agent served with [Conn.Serve]. The SDK
// holds the prompts in receive order, withdraws them on cancellation, and
// handles idempotency keys; session/cancel cancels the turn that runs in
// [Session.RunTurn]; and session/close waits for ServeSession to
// return before CloseSession runs.
type SessionServer interface {
	Handler
	// ServeSession runs from the session/new or session/resume response
	// (or the unstable session/fork response, for the new session) until the session closes or the connection ends, when ctx ends. It
	// takes prompts with [Session.NextPrompt], inserts them, and runs
	// turns with [Session.RunTurn]:
	//
	//	for {
	//		prompt, err := session.NextPrompt(ctx)
	//		if err != nil {
	//			return err
	//		}
	//		if err := prompt.Insert(ctx, newMessageID()); err != nil {
	//			continue // withdrawn
	//		}
	//		_ = session.RunTurn(ctx, func(ctx context.Context) (acp.StopReason, error) {
	//			return runModel(ctx, session, prompt.Request())
	//		})
	//	}
	ServeSession(ctx context.Context, session Session) error
}

// SessionDeleter is an optional interface for an Agent that advertises
// session.delete. For a session that is active on the connection, the SDK
// calls DeleteSession in place of CloseSession, after it stopped the
// session's turn and serving: DeleteSession must also do the work of a
// close.
type SessionDeleter interface {
	DeleteSession(ctx context.Context, request *acp.DeleteSessionRequest) (*acp.DeleteSessionResponse, error)
}

// SessionTitleSetter is an optional interface for an Agent that
// advertises session.title. SetSessionTitle runs also for a session that
// is not active on the connection: any session that session/list can
// return. It stores the title before it returns, and returns the stored
// title, which it can normalize. A session that does not exist gets
// [acp.SessionNotFoundError] (-32002), and a title that the Agent rejects
// gets [acp.InvalidParamsError] (-32602). The SDK rejects an empty title
// and a child session with -32602 before it calls SetSessionTitle.
//
// The Agent can tell other Clients with a session_info_update through
// [Session.Update], for a session that is active.
//
// Unstable: session/set_title is only in the unstable schema
// (schema.unstable.json). It can change or go away with any schema update.
type SessionTitleSetter interface {
	SetSessionTitle(ctx context.Context, request *acp.SetSessionTitleRequest) (*acp.SetSessionTitleResponse, error)
}

// SessionStatusReporter is an optional interface for an Agent that
// advertises session.status. SessionStatus reports whether the Agent has
// a session in memory for any connection (open) or can resume it (saved).
// It must not have side effects: it does not load, resume, create, close
// or change the session, and does not make it active on the connection.
// A session that the Agent does not know gets [acp.SessionNotFoundError]
// (-32002). An archived session is saved. For an open session, the
// response should have the current foreground state. The SDK rejects a
// child session with -32602 before it calls SessionStatus.
//
// Unstable: session/status is only in the unstable schema
// (schema.unstable.json). It can change or go away with any schema update.
type SessionStatusReporter interface {
	SessionStatus(ctx context.Context, request *acp.SessionStatusRequest) (*acp.SessionStatusResponse, error)
}

// SessionOptionsResolver is an optional interface for an Agent that
// advertises session.options. SessionOptions returns the config options,
// and the advisory commands, that a new session would start with, or with
// request.SessionID, what a session/resume of that session would return.
// It must not create, resume or change a session, add an entry to
// session/list, or send session/update. A SessionID that the Agent does
// not know gets [acp.SessionNotFoundError] (-32002). The SDK checks cwd
// and additionalDirectories as on session/new, and rejects a child
// session with -32602.
//
// With session.options, session/new and session/resume (and session/fork)
// also take configOptions. Without the capability, the SDK leaves them to
// the Agent, which ignores them, as it ignores additionalDirectories that
// it does not advertise. With it, the SDK rejects a configId that occurs
// more than once with -32602. The
// Agent applies the entries in order, ignores an entry with an unknown
// configId or a value that is not allowed, and rejects a value type that
// it does not support with -32602.
//
// Unstable: session/options and configOptions on session setup are only in
// the unstable schema (schema.unstable.json). They can change or go away
// with any schema update.
type SessionOptionsResolver interface {
	SessionOptions(ctx context.Context, request *acp.SessionOptionsRequest) (*acp.SessionOptionsResponse, error)
}

// SessionArchiver is an optional interface for an Agent that advertises
// session.archive. Archive state persists across connections and
// restarts, and both methods keep the session ID and its saved history.
//
// For a session that is active on the connection, the SDK calls
// ArchiveSession in place of CloseSession, after it stopped the session's
// turn and serving: ArchiveSession must also do the work of a close. The
// session is then closed, and a resume can make it active again. For a
// session that is not active, ArchiveSession runs alone. UnarchiveSession
// never resumes a session. Archiving an archived session, or unarchiving
// one that is not archived, succeeds. A session that does not exist gets
// [acp.SessionNotFoundError] (-32002): unlike session/delete, these
// methods do not succeed for it. The SDK rejects a child session with
// -32602, and runs these requests in order with session/resume,
// session/close and session/delete of the same session.
//
// With session.archive, ListSessions applies request.Archived (empty means
// exclude), and sets Archived on every listed session. Without the
// capability, the Agent ignores the filter. The SDK rejects a filter value that the pinned schema does not define and that does not
// begin with "_" with -32602. ListSessions rejects a custom value that it
// does not support with -32602 too.
//
// Unstable: session/archive, session/unarchive and the archived filter are
// only in the unstable schema (schema.unstable.json). They can change or
// go away with any schema update.
type SessionArchiver interface {
	ArchiveSession(ctx context.Context, request *acp.ArchiveSessionRequest) (*acp.ArchiveSessionResponse, error)
	UnarchiveSession(ctx context.Context, request *acp.UnarchiveSessionRequest) (*acp.UnarchiveSessionResponse, error)
}

// SessionForker is an optional interface for an Agent that advertises
// session.fork. ForkSession creates a new session from the history of
// request.SessionID, set up with the request's cwd, additionalDirectories,
// mcpServers, systemPrompt and configOptions, as NewSession is. It returns
// the new session's ID, which must be new on the connection. The new
// session is active from the successful response, and for a
// [SessionServer], ServeSession starts for it after the response. The
// source session does not change and does not have to be active. A source
// session that does not exist gets [acp.SessionNotFoundError] (-32002).
//
// With request.CursorID, the new session's history is the source
// session's history before that cursor. ForkSession must reject, with
// -32602, a cursorId that the Agent did not announce on the source
// session, that it no longer accepts, or whose capabilities do not
// include fork. It must not fork the whole session in its place. The SDK
// cannot check this, because a cursor stays valid across connections.
//
// The new session starts with no background work: an Agent that reports
// background work calls [Session.SetBackground] with an empty list for
// it. The SDK checks the request as it checks session/new, and rejects a
// child source session and an empty cursorId with -32602.
//
// Unstable: session/fork is only in the unstable schema
// (schema.unstable.json). It can change or go away with any schema update.
type SessionForker interface {
	ForkSession(ctx context.Context, request *acp.ForkSessionRequest) (*acp.ForkSessionResponse, error)
}

// ConfigOptionSetter is an optional interface for an Agent with session
// configuration options.
type ConfigOptionSetter interface {
	SetConfigOption(ctx context.Context, request *acp.SetSessionConfigOptionRequest) (*acp.SetSessionConfigOptionResponse, error)
}

// ToolCallCanceller is an optional interface for an Agent with tool calls
// that advertise capabilities.cancel.
type ToolCallCanceller interface {
	CancelToolCall(ctx context.Context, request *acp.CancelToolCallRequest) (*acp.CancelToolCallResponse, error)
}

// TerminalCanceller is an optional interface for an Agent with terminals
// that advertise capabilities.cancel.
type TerminalCanceller interface {
	CancelTerminal(ctx context.Context, request *acp.CancelTerminalRequest) (*acp.CancelTerminalResponse, error)
}

// PromptKeyLookup is an optional interface for a [SessionServer]. LookupPromptKey is [PromptQueue.LookupKey] for the
// SDK's queue: it finds a message that the Agent inserted with an
// idempotency key earlier, for example on an earlier connection or before
// a restart. It runs in receive order and must be fast.
type PromptKeyLookup interface {
	LookupPromptKey(ctx context.Context, sessionID acp.SessionID, key acp.IdempotencyKey) (acp.MessageID, bool, error)
}

// Authenticator is an optional interface for an Agent with authMethods.
type Authenticator interface {
	Login(ctx context.Context, request *acp.LoginAuthRequest) (*acp.LoginAuthResponse, error)
	Logout(ctx context.Context, request *acp.LogoutAuthRequest) (*acp.LogoutAuthResponse, error)
}

// Options configures a Conn.
type Options struct {
	// Info identifies the Agent. Name and Version are required.
	Info acp.Implementation
	// Capabilities are the capabilities the Agent advertises. Session is
	// set to an empty object when it is nil. Advertise only what the Agent
	// implements: Serve checks the optional interfaces.
	Capabilities acp.AgentCapabilities
	// AuthMethods are the authentication methods. A non-empty list needs
	// an Agent that implements [Authenticator].
	AuthMethods []acp.AuthMethod
	// Logger receives protocol problems that have no other place to go.
	// Nil discards them. The SDK never writes logs to the transport.
	Logger *slog.Logger
	// StrictDecoding turns off the lenient decoding that the schema allows.
	StrictDecoding bool
	// Recorder, when set, sees every session update the Agent sends, in
	// send order. A *state.Store records them, and its Session.History is
	// then what [Session.Replay] sends on session/resume. Apply runs
	// while the connection's lock is held, so it must be fast and must not
	// call the connection.
	Recorder Recorder
	// AcceptContent, when set, reports whether the Agent accepts a content
	// block in session/prompt whose type the pinned schema does not define.
	// The spec lets a Client send such a type only when the Agent
	// advertises it in a custom capability. Nil rejects every such block
	// with -32602. It runs in receive order and must return quickly.
	AcceptContent func(block *acp.OtherContentBlock) bool
	// AcceptMCPServer, when set, reports whether the Agent accepts an MCP
	// server in session/new or session/resume whose transport the pinned
	// schema does not define, advertised in a custom capability. Nil
	// rejects every such server with -32602. Names must still be unique.
	// It must return quickly.
	AcceptMCPServer func(server *acp.OtherMCPServer) bool
}

// Recorder records the session updates an Agent sends. A
// *state.Store implements it.
//
// A recorder keeps a session until it forgets it. The SDK forgets a
// session only after session/delete, because a closed session can be
// resumed, so an Agent with a retention policy calls Forget itself. A
// *state.Store used only as a recorder can also drop what a replay does
// not send and bound what it does: set its MaxNotices to -1 and its
// MaxTerminalOutput.
//
// New hooks for a recorder arrive as optional interfaces, such as
// [Forgetter], so that a recorder written today keeps compiling.
type Recorder interface {
	Apply(sessionID acp.SessionID, update acp.SessionUpdate)
}

// Forgetter is an optional interface for a [Recorder]. After
// a successful session/delete, the SDK calls Forget with the deleted
// session, so that the recorder drops its history. A *state.Store
// implements it, and also drops the session's children.
type Forgetter interface {
	Forget(sessionID acp.SessionID)
}

// CurrentSource is a Recorder that can give a session's current values
// that a resume sends again after any replay: its session info and usage.
// When Options.Recorder is one, [Session.SyncState] sends them after the
// state. A *state.Store implements it.
type CurrentSource interface {
	Recorder
	Current(sessionID acp.SessionID) []acp.SessionUpdate
}

// HistorySource is a Recorder that can give a session's retained
// history. A *state.Store implements it.
type HistorySource interface {
	Recorder
	History(sessionID acp.SessionID) []acp.SessionUpdate
}

// Conn is the Agent side of a connection. [New] returns it.
//
// The SDK is the only implementation. A test fake can embed Conn, so that
// methods added later do not break it.
type Conn interface {
	// Serve serves the connection with server until the Client ends it, and
	// returns when the handlers started for it have returned. It returns nil
	// when the Client closed the connection cleanly. Call Serve or
	// ServePrompts once. After a Close, it returns [acp.ErrClosed] at once.
	Serve(server SessionServer) error

	// ServePrompts serves the connection as Serve does, with a
	// PromptHandler that handles each prompt itself.
	ServePrompts(handler PromptHandler) error

	// Close closes the connection and its transport at once.
	Close() error

	// Done returns a channel that is closed when the connection's input ended
	// and every message received before the end was handled: the Client ended
	// the connection, or Close was called while Serve ran.
	Done() <-chan struct{}

	// ClientInitialization returns the Client's initialize request, or nil
	// before initialization completed. The SDK reads it for capability
	// checks: treat it as read-only.
	ClientInitialization() *acp.InitializeRequest

	// Session returns a handle to send updates and requests for a session. It
	// works for any session ID, including child sessions; sends fail after
	// the session was closed on this connection.
	Session(sessionID acp.SessionID) Session

	// CallExtension sends a custom request. method must begin with "_".
	CallExtension(ctx context.Context, method string, params, result any) error

	// NotifyExtension sends a custom notification. method must begin with "_".
	NotifyExtension(ctx context.Context, method string, params any) error

	// CreateElicitation sends a request-scoped elicitation: one that belongs
	// to a Client request that is not answered yet, outside a session, for
	// example a login flow in [Authenticator.Login]. ctx must be the context
	// of that request's handler, or derived from it: the SDK sets
	// request.RequestID from it. request.SessionID and request.ToolCallID
	// must be empty. The Client must have advertised the request's mode.
	//
	// When the handler answers its request while the elicitation is pending,
	// the SDK first sends $/cancel_request for the elicitation, as the spec
	// requires. The elicitationId of a URL elicitation must not be in use by
	// another outstanding URL elicitation of the connection. An accepted URL
	// elicitation stays outstanding until [Conn.CompleteElicitation].
	CreateElicitation(ctx context.Context, request *acp.CreateElicitationRequest) (*acp.CreateElicitationResponse, error)

	// CompleteElicitation tells the Client that the out-of-band interaction of
	// a request-scoped URL elicitation completed. It ends the elicitation: its
	// ID can be used again. For a session-scoped elicitation, use
	// [Session.CompleteElicitation].
	CompleteElicitation(ctx context.Context, notification *acp.CompleteElicitationNotification) error
}

// Session sends updates and requests for one session. [Conn.Session]
// returns the one Session of a session ID.
//
// The SDK is the only implementation. A test fake can embed Session, so
// that methods added later do not break it.
type Session interface {
	// Context returns a context that ends when the session closes, is
	// deleted, or the connection ends. After the session closed, it returns
	// the ended context until a resume serves the session again. A child
	// session gets the context of its root session. For a session that the
	// SDK does not serve, it ends with the connection.
	//
	// A delete makes the SDK forget the session. Use the handle that the
	// Agent had before the delete: a handle that [Conn.Session] returns
	// after the delete is new, and its context ends with the connection.
	Context() context.Context

	// NextPrompt waits for the session's next prompt, in receive order. It is
	// for an Agent served with [Conn.Serve]. It returns an error when
	// ctx ends or the session closes.
	NextPrompt(ctx context.Context) (*QueuedPrompt, error)

	// TryNextPrompt returns the session's next prompt without waiting. An Agent
	// that steers its running turn with new input uses it.
	TryNextPrompt() (*QueuedPrompt, bool)

	// RunTurn runs foreground work with the state updates the spec requires:
	// running before work, and idle after it, with the stop reason that work
	// returns (end_turn when it returns ""). The background list set with
	// SetBackground is on both.
	//
	// session/cancel and session/close cancel the context of work. A turn
	// stopped that way ends with the cancelled stop reason, whatever work
	// returns. A turn whose ctx ends, for example a child turn that its
	// parent's cancellation stops, ends with the cancelled stop reason too
	// when work returns context.Canceled or nothing.
	//
	// A session/cancel that arrives after a prompt's insertion began, and
	// before the next RunTurn, makes that RunTurn start cancelled: the SDK
	// takes the next turn to be the prompt's turn. An Agent that inserts a
	// prompt and runs no turn for it should not start a turn of its own
	// before the next prompt, or that turn can start cancelled.
	//
	// A turn whose work returns an error ends with the error stop reason; the
	// error is returned too. A stop reason that the pinned schema does not
	// define and that does not begin with "_" is sent as it is, because it can
	// be a value of a newer schema, and the SDK logs a warning.
	//
	// Run one turn at a time per session.
	RunTurn(ctx context.Context, work func(ctx context.Context) (acp.StopReason, error)) error

	// SetBackground sets the session's background list and sends the current
	// state with it, as the spec asks when background work starts or ends. The
	// list is on every later state update. An Agent that reports background
	// work must report it on every state update, so set it, even to an empty
	// list, before the first turn.
	SetBackground(ctx context.Context, items []acp.BackgroundWork) error

	// SyncState sends the session's current state with the background list:
	// the last foreground state that RunTurn or the Agent sent (running,
	// requires_action, idle, unknown, or a custom state), and idle when there
	// was none. Every resume sends it before its response, with or without
	// replay. When Options.Recorder is a [CurrentSource] (a *state.Store
	// is), it then sends the session's current info and usage, which the
	// spec asks a resume to send too.
	SyncState(ctx context.Context) error

	// Replay sends retained history for a session/resume with replayFrom:
	// each update, then replay_complete. From the receipt of that resume until
	// replay_complete, the SDK holds the live updates of the session and of
	// its children, and sends them after it, as the spec requires. History
	// leaves out state updates, notices, and the past values of usage,
	// session info, config options and available commands. Replayed updates
	// are not recorded again. Each child session that the history announces,
	// once per replay, gets its own
	// replay too: its history when Options.Recorder can give it (a
	// *state.Store can), then its replay_complete. After Replay, a resume
	// sends the current state with SyncState, after updates that announce the
	// listed background items, and SyncState also sends the current info and
	// usage from a [CurrentSource].
	//
	// With a *state.Store as Options.Recorder, the history is
	// store.History(id).
	Replay(ctx context.Context, history []acp.SessionUpdate) error

	// ID returns the session ID.
	ID() acp.SessionID

	// Conn returns the connection.
	Conn() Conn

	// Update sends a session/update notification. Updates are written in the
	// order of the Update calls.
	//
	// An error means that the update was not and will not be written. Update
	// queues the update, then waits until it is written, which gives
	// backpressure when the Client reads slowly. When ctx ends during that
	// wait, the update stays queued and Update returns nil: a retry would
	// write it twice, which duplicates a chunk.
	//
	// Unstable: an update that needs a Client capability the Client did not
	// advertise fails with an error that matches acp.ErrNotSupported:
	// prompt_suggestions_update, and skill entries in
	// available_commands_update.
	Update(ctx context.Context, update acp.SessionUpdate) error

	// UpdateWithMeta sends a session/update notification with params._meta,
	// which describes this notification rather than the entity it updates.
	UpdateWithMeta(ctx context.Context, update acp.SessionUpdate, meta acp.Meta) error

	// RequestPermission asks the Client to authorize an operation and waits
	// for the answer. When ctx ends first, it sends $/cancel_request and
	// returns ctx.Err(), which the Agent treats as not approved; this is what
	// the spec requires for the permission requests of cancelled work.
	//
	// The request's SessionID is set to this session.
	RequestPermission(ctx context.Context, request *acp.RequestPermissionRequest) (*acp.RequestPermissionResponse, error)

	// CreateElicitation asks the Client for structured input. The Client must
	// have advertised the request's mode. The request is session-scoped: an
	// empty SessionID is set to this session, and RequestID must be empty. For
	// a request-scoped elicitation, use [Conn.CreateElicitation].
	// The elicitationId of a URL elicitation must not be in use by another
	// URL elicitation of the connection that waits for an answer.
	CreateElicitation(ctx context.Context, request *acp.CreateElicitationRequest) (*acp.CreateElicitationResponse, error)

	// CompleteElicitation tells the Client that the out-of-band interaction of
	// a URL elicitation completed. It ends the elicitation: its ID can be used
	// again.
	CompleteElicitation(ctx context.Context, notification *acp.CompleteElicitationNotification) error
}
