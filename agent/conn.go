package agent

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"

	"github.com/go-acp/acp"
	"github.com/go-acp/acp/internal/acprpc"
	"github.com/go-acp/acp/internal/jsonrpc"
)

// agentConn implements Conn.
type agentConn struct {
	acprpc.Endpoint
	transport acp.Transport
	options   Options
	agent     Handler
	// Exactly one of server and prompts is set, by Serve or ServePrompts.
	server  SessionServer
	prompts PromptHandler

	mutex sync.Mutex
	// serving is set by Serve, and closed by a Close before Serve.
	serving       bool
	closed        bool
	initialized   bool
	otherRequest  bool
	clientRequest *acp.InitializeRequest
	sessions      map[acp.SessionID]*sessionRecord
	// children are the child sessions the Agent announced with
	// subagent_update, until their root session stops being active.
	children map[acp.SessionID]*childRecord
	// closedChildren are the children of closed root sessions, by root.
	// Sends for them fail like sends for a closed session.
	closedChildren map[acp.SessionID]acp.SessionID
	// pendingCalls are the Agent's requests that wait for an answer, by
	// session. Closing a session cancels them with $/cancel_request.
	pendingCalls map[acp.SessionID]map[*jsonrpc.Call]struct{}
	// replays are the members of each replay in flight, by the root
	// session that the resume names: the root and its children, in
	// announcement order. replayOf maps each member to its root.
	replays  map[acp.SessionID][]acp.SessionID
	replayOf map[acp.SessionID]acp.SessionID
	// replayAnnounced are the members whose announcing subagent_update
	// was written during their replay, and replayMarked those whose
	// replay_complete was written. Each announced member gets one marker.
	replayAnnounced map[acp.SessionID]bool
	replayMarked    map[acp.SessionID]bool
	// parents maps each announced child to the session that announced it.
	parents map[acp.SessionID]acp.SessionID
	// handles are the Session values, one per session ID.
	handles map[acp.SessionID]*agentSession
	// urlElicitations are the elicitationIds of outstanding URL
	// elicitations, with their session: from elicitation/create until a
	// decline, cancel or error, or after an accept until
	// elicitation/complete or the close of the session. The spec requires
	// them to be unique on the connection.
	urlElicitations map[acp.ElicitationID]*urlElicitation
	// queue holds the prompts of an Agent served with Serve.
	queue PromptQueue
}

type childRecord struct {
	root   acp.SessionID
	cancel bool // the latest capabilities advertise cancel
}

type sessionState uint8

const (
	sessionActive sessionState = iota + 1
	sessionClosing
	sessionClosed
	// sessionResuming is a closed or unknown session that a
	// session/resume is resuming: the Agent can send the replay and the
	// state snapshot.
	sessionResuming
)

type sessionRecord struct {
	state   sessionState
	prompts map[*PromptCall]struct{}
	// closeReplies are session/close requests that arrived while the
	// session was closing. They get the outcome of the first one.
	closeReplies []jsonrpc.Reply
	// afterSettle are requests for the session (resume, close, delete,
	// archive, unarchive) that arrived while another one ran. They start
	// one at a time, in receive order.
	afterSettle []func()
	// busy is set while a lifecycle request of the session runs: a
	// session/resume, a session/close or session/delete of an active
	// session (state sessionClosing), or a session/delete of a session
	// that is not active.
	busy bool
	// draining is set while the SDK starts the requests in afterSettle.
	draining bool
	// created is set for a record that a resume or delete of an unknown
	// session made. It is removed when the session ends up closed, so that
	// a failed request leaves nothing behind.
	created bool
}

// New prepares the Agent side of a connection over transport.
// Call Serve to start it. The connection copies options, but shares the
// slices and pointers in it: do not change them after the call.
func New(transport acp.Transport, options *Options) Conn {
	if options == nil {
		options = &Options{}
	}
	conn := &agentConn{
		transport: transport,
		options:   *options,
		sessions:  map[acp.SessionID]*sessionRecord{},
		children:  map[acp.SessionID]*childRecord{},

		closedChildren:  map[acp.SessionID]acp.SessionID{},
		urlElicitations: map[acp.ElicitationID]*urlElicitation{},
		pendingCalls:    map[acp.SessionID]map[*jsonrpc.Call]struct{}{},
		handles:         map[acp.SessionID]*agentSession{},
		replays:         map[acp.SessionID][]acp.SessionID{},
		replayOf:        map[acp.SessionID]acp.SessionID{},

		replayAnnounced: map[acp.SessionID]bool{},
		replayMarked:    map[acp.SessionID]bool{},
		parents:         map[acp.SessionID]acp.SessionID{},
	}
	if conn.options.Capabilities.Session == nil {
		conn.options.Capabilities.Session = &acp.SessionCapabilities{}
	}
	conn.Strict = options.StrictDecoding
	conn.Logger = options.Logger
	if conn.Logger == nil {
		conn.Logger = slog.New(slog.DiscardHandler)
	}
	// The connection exists from here, so that Done and Close work before
	// Serve. Serve starts it.
	conn.RPC = jsonrpc.New(transport, jsonrpc.Options{
		Handler: &agentDispatcher{conn: conn},
		Logger:  conn.Logger,
	})
	return conn
}

// Serve serves the connection with a [SessionServer] until the Client
// ends it, and returns when the handlers started for it have returned. It
// returns nil when the Client closed the connection cleanly. Call Serve or
// ServePrompts once. After a Close, it returns [acp.ErrClosed] at once.
func (c *agentConn) Serve(server SessionServer) error {
	if server == nil {
		return errors.New("acp: Serve needs an Agent")
	}
	return c.serve(server, server, nil)
}

// ServePrompts serves the connection as Serve does, with a
// [PromptHandler].
func (c *agentConn) ServePrompts(handler PromptHandler) error {
	if handler == nil {
		return errors.New("acp: ServePrompts needs an Agent")
	}
	return c.serve(handler, nil, handler)
}

func (c *agentConn) serve(handler Handler, server SessionServer, prompts PromptHandler) error {
	if err := c.checkAgent(handler); err != nil {
		return err
	}
	c.mutex.Lock()
	switch {
	case c.closed:
		c.mutex.Unlock()
		return acp.ErrClosed
	case c.serving:
		c.mutex.Unlock()
		return errors.New("acp: Serve was already called")
	}
	c.serving = true
	c.agent, c.server, c.prompts = handler, server, prompts
	if lookup, ok := handler.(PromptKeyLookup); ok && server != nil {
		c.queue.LookupKey = lookup.LookupPromptKey
	}
	c.mutex.Unlock()
	c.RPC.Start()
	return c.RPC.Wait()
}

func (c *agentConn) checkAgent(agent Handler) error {
	if c.options.Info.Name == "" || c.options.Info.Version == "" {
		return errors.New("acp: AgentOptions.Info needs a name and a version")
	}
	capabilities := c.options.Capabilities.Session
	sessionChecks := []struct {
		advertised  bool
		implemented bool
		capability  string
		iface       string
	}{
		{capabilities.Delete != nil, implements[SessionDeleter](agent), "session.delete", "SessionDeleter"},
		{capabilities.Title != nil, implements[SessionTitleSetter](agent), "session.title", "SessionTitleSetter"},
		{capabilities.Status != nil, implements[SessionStatusReporter](agent), "session.status", "SessionStatusReporter"},
		{capabilities.Options != nil, implements[SessionOptionsResolver](agent), "session.options", "SessionOptionsResolver"},
		{capabilities.Archive != nil, implements[SessionArchiver](agent), "session.archive", "SessionArchiver"},
		{capabilities.Fork != nil, implements[SessionForker](agent), "session.fork", "SessionForker"},
	}
	for _, check := range sessionChecks {
		if check.advertised && !check.implemented {
			return fmt.Errorf("acp: %s is advertised but the Agent does not implement %s", check.capability, check.iface)
		}
	}
	if len(c.options.AuthMethods) > 0 {
		if _, ok := agent.(Authenticator); !ok {
			return errors.New("acp: authMethods are advertised but the Agent does not implement Authenticator")
		}
	}
	methodIDs := make(map[acp.AuthMethodID]struct{}, len(c.options.AuthMethods))
	for index, method := range c.options.AuthMethods {
		var methodID acp.AuthMethodID
		switch method := method.(type) {
		case *acp.AuthMethodAgent:
			if method == nil {
				return fmt.Errorf("acp: authMethods[%d] is nil", index)
			}
			methodID = method.MethodID
		case *acp.AuthMethodTerminal:
			if method == nil {
				return fmt.Errorf("acp: authMethods[%d] is nil", index)
			}
			methodID = method.MethodID
		case *acp.OtherAuthMethod:
			if method == nil {
				return fmt.Errorf("acp: authMethods[%d] is nil", index)
			}
			methodID = otherAuthMethodID(method)
		case nil:
			return fmt.Errorf("acp: authMethods[%d] is nil", index)
		}
		if _, duplicate := methodIDs[methodID]; duplicate {
			return fmt.Errorf("acp: authMethods has methodId %q more than once", methodID)
		}
		methodIDs[methodID] = struct{}{}
	}
	return nil
}

// implements reports whether agent implements the optional interface T.
func implements[T any](agent Handler) bool {
	_, ok := agent.(T)
	return ok
}

// Close closes the connection and its transport at once.
func (c *agentConn) Close() error {
	c.mutex.Lock()
	serving := c.serving
	c.closed = true
	c.mutex.Unlock()
	if !serving {
		// Serve will not start the connection.
		return c.transport.Close()
	}
	return c.RPC.Close()
}

// Done returns a channel that is closed when the connection's input ended
// and every message received before the end was handled: the Client ended
// the connection, or Close was called while Serve ran.
func (c *agentConn) Done() <-chan struct{} {
	return c.RPC.InputDone()
}

// ClientInitialization returns the Client's initialize request, or nil
// before initialization completed. The SDK reads it for capability
// checks: treat it as read-only.
func (c *agentConn) ClientInitialization() *acp.InitializeRequest {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	return c.clientRequest
}

// Session returns a handle to send updates and requests for a session. It
// works for any session ID, including child sessions; sends fail after
// the session was closed on this connection.
func (c *agentConn) Session(sessionID acp.SessionID) Session {
	return c.session(sessionID)
}

func (c *agentConn) session(sessionID acp.SessionID) *agentSession {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	return c.sessionLocked(sessionID)
}

// sessionLocked returns the one handle of a session. The mutex must be
// held.
func (c *agentConn) sessionLocked(sessionID acp.SessionID) *agentSession {
	session := c.handles[sessionID]
	if session == nil {
		session = &agentSession{conn: c, id: sessionID, runtime: &sessionRuntime{}}
		c.handles[sessionID] = session
	}
	return session
}

// CallExtension sends a custom request. method must begin with "_".
func (c *agentConn) CallExtension(ctx context.Context, method string, params, result any) error {
	if !acprpc.IsExtensionMethod(method) {
		return fmt.Errorf("acp: custom method %q must begin with \"_\"", method)
	}
	if !c.isInitialized() {
		return acp.ErrNotInitialized
	}
	return c.Call(ctx, method, params, result)
}

// NotifyExtension sends a custom notification. method must begin with "_".
func (c *agentConn) NotifyExtension(ctx context.Context, method string, params any) error {
	if !acprpc.IsExtensionMethod(method) {
		return fmt.Errorf("acp: custom method %q must begin with \"_\"", method)
	}
	if !c.isInitialized() {
		return acp.ErrNotInitialized
	}
	return c.Notify(ctx, method, params)
}

func (c *agentConn) isInitialized() bool {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	return c.initialized
}

// canSendLocked reports whether the Agent can send a message for the
// session: not after the close response, and not for a child of a closed
// root. The mutex must be held.
func (c *agentConn) canSendLocked(sessionID acp.SessionID) error {
	if !c.initialized {
		return acp.ErrNotInitialized
	}
	if record := c.sessions[sessionID]; record != nil && record.state == sessionClosed {
		return ErrSessionClosed
	}
	if _, closed := c.closedChildren[sessionID]; closed {
		return ErrSessionClosed
	}
	return nil
}
