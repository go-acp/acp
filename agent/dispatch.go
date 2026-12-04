package agent

import (
	"context"
	"errors"
	"log/slog"
	"path/filepath"

	"github.com/go-acp/acp"
	"github.com/go-acp/acp/internal/acprpc"
	"github.com/go-acp/acp/internal/jsonrpc"
)

// agentDispatcher routes the Client's messages to the Agent.
type agentDispatcher struct {
	conn *agentConn
}

func (d *agentDispatcher) Notification(ctx context.Context, request *jsonrpc.Request) {
	conn := d.conn
	if !conn.isInitialized() {
		// The spec says to ignore notifications before initialization.
		return
	}
	switch {
	case request.Method == acp.MethodSessionCancel:
		notification := new(acp.CancelSessionNotification)
		if err := conn.Decode(request.Params, notification); err != nil {
			conn.Logger.WarnContext(ctx, "acp: dropped a malformed session/cancel", slog.String("error", err.Error()))
			return
		}
		// session/cancel for a session that is not active, or for a child
		// that does not advertise cancel, is ignored.
		if conn.sessionState(notification.SessionID) != sessionActive {
			if child, ok := conn.child(notification.SessionID); !ok || !child.cancel {
				return
			}
		}
		session := conn.session(notification.SessionID)
		if handler := conn.prompts; handler != nil {
			session.cancelTurn()
			handler.Cancel(ctx, notification)
			break
		}
		// Withdraw the held prompts first: a prompt inserted before that
		// is then marked, and cancelTurn cancels its turn.
		conn.queue.Cancel(notification.SessionID)
		session.cancelTurn()
	case acprpc.IsExtensionMethod(request.Method):
		if handler, ok := conn.agent.(acp.ExtensionHandler); ok {
			handler.HandleExtensionNotification(ctx, request.Method, request.Params)
		}
	}
}

func (d *agentDispatcher) Request(ctx context.Context, request *jsonrpc.Request, reply jsonrpc.Reply) {
	conn := d.conn
	if request.Method == acp.MethodInitialize {
		conn.initialize(request, reply)
		return
	}
	conn.mutex.Lock()
	initialized := conn.initialized
	if initialized {
		conn.otherRequest = true
	}
	conn.mutex.Unlock()
	if !initialized {
		_ = reply(nil, &jsonrpc.Error{Code: int64(acp.ErrorCodeInvalidRequest), Message: "Invalid request: the connection is not initialized"})
		return
	}
	agent := conn.agent
	switch request.Method {
	case acp.MethodSessionNew:
		params := new(acp.NewSessionRequest)
		if !conn.decodeParams(request, params, reply) {
			return
		}
		if err := conn.validateSetup(setupMembers{params.Cwd, params.AdditionalDirectories, params.MCPServers, params.SystemPrompt, params.ConfigOptions}); err != nil {
			_ = acprpc.ReplyWith(reply, nil, err)
			return
		}
		conn.RPC.Go(func() {
			response, err := agent.NewSession(jsonrpc.WithoutOrdered(ctx), params)
			if err == nil && (response == nil || response.SessionID == "") {
				err = errors.New("NewSession returned no sessionId")
			}
			if err != nil {
				acprpc.LogHandlerError(conn.Logger, err)
				_ = acprpc.ReplyWith(reply, nil, err)
				return
			}
			conn.activateAndReply(response.SessionID, reply, response)
		})
	case acp.MethodSessionResume:
		params := new(acp.ResumeSessionRequest)
		if !conn.decodeParams(request, params, reply) || !conn.rejectAnyChild(params.SessionID, reply) {
			return
		}
		if err := conn.validateSetup(setupMembers{params.Cwd, params.AdditionalDirectories, params.MCPServers, params.SystemPrompt, params.ConfigOptions}); err != nil {
			_ = acprpc.ReplyWith(reply, nil, err)
			return
		}
		conn.startOrDefer(params.SessionID, func() {
			conn.resumeSession(ctx, params, reply)
		})
	case acp.MethodSessionList:
		params := new(acp.ListSessionsRequest)
		if !conn.decodeParams(request, params, reply) {
			return
		}
		// An empty cwd is present and relative; only an omitted or null
		// cwd means no filter.
		if (params.Cwd != "" || acprpc.HasNonNullMember(request.Params, "cwd")) && !filepath.IsAbs(string(params.Cwd)) {
			_ = acprpc.ReplyWith(reply, nil, acp.InvalidParamsError("cwd filter %q is not an absolute path", params.Cwd))
			return
		}
		if err := conn.validateArchiveFilter(request.Params, params.Archived); err != nil {
			_ = acprpc.ReplyWith(reply, nil, err)
			return
		}
		conn.runRequest(ctx, reply, func(ctx context.Context) (any, error) {
			response, err := agent.ListSessions(ctx, params)
			// The spec requires the sessions array, also when it is empty.
			if err == nil && response == nil {
				response = &acp.ListSessionsResponse{}
			}
			if err == nil && response.Sessions == nil {
				response.Sessions = []acp.SessionInfo{}
			}
			if err == nil {
				conn.checkArchivedReported(ctx, response.Sessions)
			}
			return response, err
		})
	case acp.MethodSessionClose:
		params := new(acp.CloseSessionRequest)
		if !conn.decodeParams(request, params, reply) {
			return
		}
		if !conn.rejectAnyChild(params.SessionID, reply) || conn.joinClose(params.SessionID, reply) {
			return
		}
		conn.startOrDefer(params.SessionID, func() {
			conn.closeFlow(ctx, params.SessionID, reply, closeSession, func(ctx context.Context) (any, error) {
				response, err := agent.CloseSession(ctx, params)
				if response == nil && err == nil {
					response = &acp.CloseSessionResponse{}
				}
				return response, err
			})
		})
	case acp.MethodSessionPrompt:
		conn.admitPrompt(ctx, request, reply)
	case acp.MethodSessionDelete:
		deleter, ok := agent.(SessionDeleter)
		if !ok || conn.options.Capabilities.Session.Delete == nil {
			acprpc.MethodNotFound(reply, request.Method)
			return
		}
		params := new(acp.DeleteSessionRequest)
		if !conn.decodeParams(request, params, reply) || !conn.rejectAnyChild(params.SessionID, reply) {
			return
		}
		// Deleting an active session closes it first: the same flow as
		// session/close, with DeleteSession in place of CloseSession.
		conn.startOrDefer(params.SessionID, func() {
			conn.closeFlow(ctx, params.SessionID, reply, deleteSession, func(ctx context.Context) (any, error) {
				response, err := deleter.DeleteSession(ctx, params)
				if response == nil && err == nil {
					response = &acp.DeleteSessionResponse{}
				}
				return response, err
			})
		})
	case acp.MethodSessionSetTitle:
		conn.setSessionTitle(ctx, request, reply)
	case acp.MethodSessionStatus:
		conn.sessionStatus(ctx, request, reply)
	case acp.MethodSessionOptions:
		conn.sessionOptions(ctx, request, reply)
	case acp.MethodSessionArchive:
		conn.archiveSession(ctx, request, reply)
	case acp.MethodSessionUnarchive:
		conn.unarchiveSession(ctx, request, reply)
	case acp.MethodSessionFork:
		conn.forkSession(ctx, request, reply)
	case acp.MethodSessionSetConfigOption:
		setter, ok := agent.(ConfigOptionSetter)
		if !ok {
			acprpc.MethodNotFound(reply, request.Method)
			return
		}
		params := new(acp.SetSessionConfigOptionRequest)
		if !conn.decodeParams(request, params, reply) || !conn.requireActive(params.SessionID, reply) {
			return
		}
		conn.runRequest(ctx, reply, func(ctx context.Context) (any, error) {
			response, err := setter.SetConfigOption(ctx, params)
			// The spec requires the complete list of options.
			if err == nil && response == nil {
				response = &acp.SetSessionConfigOptionResponse{}
			}
			if err == nil && response.ConfigOptions == nil {
				response.ConfigOptions = []acp.SessionConfigOption{}
			}
			return response, err
		})
	case acp.MethodToolCallCancel:
		canceller, ok := agent.(ToolCallCanceller)
		if !ok {
			acprpc.MethodNotFound(reply, request.Method)
			return
		}
		params := new(acp.CancelToolCallRequest)
		if !conn.decodeParams(request, params, reply) || !conn.requireActiveOrChild(params.SessionID, reply) {
			return
		}
		conn.runRequest(ctx, reply, func(ctx context.Context) (any, error) {
			return canceller.CancelToolCall(ctx, params)
		})
	case acp.MethodTerminalCancel:
		canceller, ok := agent.(TerminalCanceller)
		if !ok {
			acprpc.MethodNotFound(reply, request.Method)
			return
		}
		params := new(acp.CancelTerminalRequest)
		if !conn.decodeParams(request, params, reply) || !conn.requireActiveOrChild(params.SessionID, reply) {
			return
		}
		conn.runRequest(ctx, reply, func(ctx context.Context) (any, error) {
			return canceller.CancelTerminal(ctx, params)
		})
	case acp.MethodAuthLogin, acp.MethodAuthLogout:
		authenticator, ok := agent.(Authenticator)
		// The methods advertised to this Client decide, not the options: a
		// Client without auth.terminal does not see terminal methods.
		if !ok || len(conn.advertisedToClient()) == 0 {
			acprpc.MethodNotFound(reply, request.Method)
			return
		}
		if request.Method == acp.MethodAuthLogin {
			params := new(acp.LoginAuthRequest)
			if !conn.decodeParams(request, params, reply) {
				return
			}
			if !conn.acceptsLogin(params.MethodID) {
				_ = acprpc.ReplyWith(reply, nil, acp.InvalidParamsError("methodId %q is not an advertised auth/login method", params.MethodID))
				return
			}
			conn.runRequest(ctx, reply, func(ctx context.Context) (any, error) {
				return authenticator.Login(ctx, params)
			})
			return
		}
		params := new(acp.LogoutAuthRequest)
		if !conn.decodeParams(request, params, reply) {
			return
		}
		conn.runRequest(ctx, reply, func(ctx context.Context) (any, error) {
			return authenticator.Logout(ctx, params)
		})
	default:
		handler, ok := agent.(acp.ExtensionHandler)
		if !acprpc.IsExtensionMethod(request.Method) || !ok {
			acprpc.MethodNotFound(reply, request.Method)
			return
		}
		conn.runRequest(ctx, reply, func(ctx context.Context) (any, error) {
			return handler.HandleExtension(ctx, request.Method, request.Params)
		})
	}
}

// activateAndReply makes a session that session/new or session/fork
// created active, and sends the response. The queue and the runtime are
// ready before the response, and ServeSession starts after it, so its
// updates follow it.
func (c *agentConn) activateAndReply(sessionID acp.SessionID, reply jsonrpc.Reply, response any) {
	var launch func()
	if c.activate(sessionID) {
		launch = c.prepareServing(sessionID)
	}
	_ = acprpc.ReplyWith(reply, response, nil)
	if launch != nil {
		launch()
	}
}

// runRequest runs a request handler in its own goroutine and sends its
// result or error.
func (c *agentConn) runRequest(ctx context.Context, reply jsonrpc.Reply, handler func(context.Context) (any, error)) {
	c.RPC.Go(func() {
		result, err := handler(jsonrpc.WithoutOrdered(ctx))
		acprpc.LogHandlerError(c.Logger, err)
		_ = acprpc.ReplyWith(reply, result, err)
	})
}

func (c *agentConn) decodeParams(request *jsonrpc.Request, params any, reply jsonrpc.Reply) bool {
	if err := c.Decode(request.Params, params); err != nil {
		acprpc.InvalidParams(reply, err)
		return false
	}
	return true
}

// rejectChild answers -32602 for a request that names a child session and
// is not one of the requests the spec allows for children.
func (c *agentConn) rejectChild(sessionID acp.SessionID, reply jsonrpc.Reply) bool {
	if _, ok := c.child(sessionID); ok {
		_ = acprpc.ReplyWith(reply, nil, acp.InvalidParamsError("session %q is a child session; the Client cannot name it in this request", sessionID))
		return false
	}
	return true
}

// rejectAnyChild is rejectChild for session/resume, session/close and
// session/delete, which also reject a child of a closed root: the spec
// never lets these requests name a child.
func (c *agentConn) rejectAnyChild(sessionID acp.SessionID, reply jsonrpc.Reply) bool {
	if c.isChild(sessionID) {
		_ = acprpc.ReplyWith(reply, nil, acp.InvalidParamsError("session %q is a child session; the Client cannot name it in this request", sessionID))
		return false
	}
	return true
}

func (c *agentConn) requireActive(sessionID acp.SessionID, reply jsonrpc.Reply) bool {
	if !c.rejectChild(sessionID, reply) {
		return false
	}
	if c.sessionState(sessionID) != sessionActive {
		_ = acprpc.ReplyWith(reply, nil, acp.SessionNotFoundError(sessionID))
		return false
	}
	return true
}

func (c *agentConn) admitPrompt(ctx context.Context, request *jsonrpc.Request, reply jsonrpc.Reply) {
	params := new(acp.PromptRequest)
	if !c.decodeParams(request, params, reply) {
		return
	}
	if !c.rejectChild(params.SessionID, reply) {
		return
	}
	if err := c.validatePrompt(request.Params, params); err != nil {
		_ = acprpc.ReplyWith(reply, nil, err)
		return
	}
	call := &PromptCall{
		request: params,
		session: c.session(params.SessionID),
		ctx:     jsonrpc.WithoutOrdered(ctx),
		reply:   reply,
	}
	c.mutex.Lock()
	record := c.sessions[params.SessionID]
	if record != nil && record.state == sessionClosing {
		// The close in progress prevents the insertion. The spec says that
		// such a prompt gets -32800, and the close can still fail.
		c.mutex.Unlock()
		_ = acprpc.ReplyWith(reply, nil, acprpc.ErrRequestCancelled)
		return
	}
	if record == nil || record.state != sessionActive {
		c.mutex.Unlock()
		_ = acprpc.ReplyWith(reply, nil, acp.SessionNotFoundError(params.SessionID))
		return
	}
	record.prompts[call] = struct{}{}
	c.mutex.Unlock()
	if handler := c.prompts; handler != nil {
		handler.Prompt(ctx, call)
		return
	}
	c.queue.Add(call)
}
