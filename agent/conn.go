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

type agentConn struct {
	acprpc.Endpoint
	transport acp.Transport
	options   Options
	agent     Handler

	server  SessionServer
	prompts PromptHandler

	mutex sync.Mutex

	serving       bool
	closed        bool
	initialized   bool
	otherRequest  bool
	clientRequest *acp.InitializeRequest
	sessions      map[acp.SessionID]*sessionRecord

	children map[acp.SessionID]*childRecord

	closedChildren map[acp.SessionID]acp.SessionID

	pendingCalls map[acp.SessionID]map[*jsonrpc.Call]struct{}

	replays  map[acp.SessionID][]acp.SessionID
	replayOf map[acp.SessionID]acp.SessionID

	replayAnnounced map[acp.SessionID]bool
	replayMarked    map[acp.SessionID]bool

	parents map[acp.SessionID]acp.SessionID

	handles map[acp.SessionID]*agentSession

	urlElicitations map[acp.ElicitationID]*urlElicitation

	queue PromptQueue
}

type childRecord struct {
	root   acp.SessionID
	cancel bool
}

type sessionState uint8

const (
	sessionActive sessionState = iota + 1
	sessionClosing
	sessionClosed

	sessionResuming
)

type sessionRecord struct {
	state   sessionState
	prompts map[*PromptCall]struct{}

	closeReplies []jsonrpc.Reply

	afterSettle []func()

	busy bool

	draining bool

	created bool
}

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

	conn.RPC = jsonrpc.New(transport, jsonrpc.Options{
		Handler: &agentDispatcher{conn: conn},
		Logger:  conn.Logger,
	})
	return conn
}

func (c *agentConn) Serve(server SessionServer) error {
	if server == nil {
		return errors.New("acp: Serve needs an Agent")
	}
	return c.serve(server, server, nil)
}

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
	agentCapabilities := c.options.Capabilities
	unsupported := []struct {
		advertised bool
		capability string
	}{
		{agentCapabilities.Providers != nil, "providers"},
		{agentCapabilities.Auth != nil && agentCapabilities.Auth.Status != nil, "auth.status"},
		{capabilities != nil && capabilities.MCP != nil && capabilities.MCP.ACP != nil, "session.mcp.acp"},
	}
	for _, check := range unsupported {
		if check.advertised {
			return fmt.Errorf("acp: %s is advertised but the SDK does not implement it", check.capability)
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

func implements[T any](agent Handler) bool {
	_, ok := agent.(T)
	return ok
}

func (c *agentConn) Close() error {
	c.mutex.Lock()
	serving := c.serving
	c.closed = true
	c.mutex.Unlock()
	if !serving {

		return c.transport.Close()
	}
	return c.RPC.Close()
}

func (c *agentConn) Done() <-chan struct{} {
	return c.RPC.InputDone()
}

func (c *agentConn) ClientInitialization() *acp.InitializeRequest {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	return c.clientRequest
}

func (c *agentConn) Session(sessionID acp.SessionID) Session {
	return c.session(sessionID)
}

func (c *agentConn) session(sessionID acp.SessionID) *agentSession {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	return c.sessionLocked(sessionID)
}

func (c *agentConn) sessionLocked(sessionID acp.SessionID) *agentSession {
	session := c.handles[sessionID]
	if session == nil {
		session = &agentSession{conn: c, id: sessionID, runtime: &sessionRuntime{}}
		c.handles[sessionID] = session
	}
	return session
}

func (c *agentConn) CallExtension(ctx context.Context, method string, params, result any) error {
	if !acprpc.IsExtensionMethod(method) {
		return fmt.Errorf("acp: custom method %q must begin with \"_\"", method)
	}
	if !c.isInitialized() {
		return acp.ErrNotInitialized
	}
	return c.Call(ctx, method, params, result)
}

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
