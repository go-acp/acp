package agent

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"github.com/go-acp/acp"
	"github.com/go-acp/acp/internal/acprpc"
	"github.com/go-acp/acp/internal/jsonrpc"
)

// This file dispatches the Client requests that only the unstable schema
// has. Each one needs its session capability and its optional interface:
// without them, the Agent answers -32601, as for any method it does not
// implement.

// setSessionTitle runs session/set_title. The session does not have to be
// active, so the handler runs for any session that is not a child.
func (c *agentConn) setSessionTitle(ctx context.Context, request *jsonrpc.Request, reply jsonrpc.Reply) {
	setter, ok := c.agent.(SessionTitleSetter)
	if !ok || c.options.Capabilities.Session.Title == nil {
		acprpc.MethodNotFound(reply, request.Method)
		return
	}
	params := new(acp.SetSessionTitleRequest)
	if !c.decodeParams(request, params, reply) || !c.rejectAnyChild(params.SessionID, reply) {
		return
	}
	// A title that is empty is empty after any normalization, which the
	// spec makes invalid.
	if params.Title == "" {
		_ = acprpc.ReplyWith(reply, nil, acp.InvalidParamsError("title is empty"))
		return
	}
	c.runRequest(ctx, reply, func(ctx context.Context) (any, error) {
		response, err := setter.SetSessionTitle(ctx, params)
		if err == nil && (response == nil || response.Title == "") {
			err = errors.New("SetSessionTitle returned no title")
		}
		if err != nil {
			return nil, err
		}
		return response, nil
	})
}

// sessionStatus runs session/status. It is read-only and the session does
// not have to be active, so the handler runs for any session that is not
// a child.
func (c *agentConn) sessionStatus(ctx context.Context, request *jsonrpc.Request, reply jsonrpc.Reply) {
	reporter, ok := c.agent.(SessionStatusReporter)
	if !ok || c.options.Capabilities.Session.Status == nil {
		acprpc.MethodNotFound(reply, request.Method)
		return
	}
	params := new(acp.SessionStatusRequest)
	if !c.decodeParams(request, params, reply) || !c.rejectAnyChild(params.SessionID, reply) {
		return
	}
	c.runRequest(ctx, reply, func(ctx context.Context) (any, error) {
		response, err := reporter.SessionStatus(ctx, params)
		if err == nil && (response == nil || response.Status == "") {
			err = errors.New("SessionStatus returned no status")
		}
		if err != nil {
			return nil, err
		}
		return response, nil
	})
}

// sessionOptions runs session/options. It creates no session, so it does
// not change the lifecycle of request.SessionID.
func (c *agentConn) sessionOptions(ctx context.Context, request *jsonrpc.Request, reply jsonrpc.Reply) {
	resolver, ok := c.agent.(SessionOptionsResolver)
	if !ok || c.options.Capabilities.Session.Options == nil {
		acprpc.MethodNotFound(reply, request.Method)
		return
	}
	params := new(acp.SessionOptionsRequest)
	if !c.decodeParams(request, params, reply) {
		return
	}
	if params.SessionID != "" && !c.rejectAnyChild(params.SessionID, reply) {
		return
	}
	if err := c.validateWorkspace(params.Cwd, params.AdditionalDirectories); err != nil {
		_ = acprpc.ReplyWith(reply, nil, err)
		return
	}
	c.runRequest(ctx, reply, func(ctx context.Context) (any, error) {
		response, err := resolver.SessionOptions(ctx, params)
		if err == nil && response == nil {
			response = &acp.SessionOptionsResponse{}
		}
		return response, err
	})
}

// archiveSession runs session/archive. For an active session, it is the
// flow of session/close, with ArchiveSession in place of CloseSession.
func (c *agentConn) archiveSession(ctx context.Context, request *jsonrpc.Request, reply jsonrpc.Reply) {
	archiver, ok := c.agent.(SessionArchiver)
	if !ok || c.options.Capabilities.Session.Archive == nil {
		acprpc.MethodNotFound(reply, request.Method)
		return
	}
	params := new(acp.ArchiveSessionRequest)
	if !c.decodeParams(request, params, reply) || !c.rejectAnyChild(params.SessionID, reply) {
		return
	}
	c.startOrDefer(params.SessionID, func() {
		c.closeFlow(ctx, params.SessionID, reply, archiveSession, func(ctx context.Context) (any, error) {
			response, err := archiver.ArchiveSession(ctx, params)
			if response == nil && err == nil {
				response = &acp.ArchiveSessionResponse{}
			}
			return response, err
		})
	})
}

// unarchiveSession runs session/unarchive. It never resumes the session,
// so the session's state does not change.
func (c *agentConn) unarchiveSession(ctx context.Context, request *jsonrpc.Request, reply jsonrpc.Reply) {
	archiver, ok := c.agent.(SessionArchiver)
	if !ok || c.options.Capabilities.Session.Archive == nil {
		acprpc.MethodNotFound(reply, request.Method)
		return
	}
	params := new(acp.UnarchiveSessionRequest)
	if !c.decodeParams(request, params, reply) || !c.rejectAnyChild(params.SessionID, reply) {
		return
	}
	c.runInOrder(ctx, params.SessionID, reply, func(ctx context.Context) (any, error) {
		response, err := archiver.UnarchiveSession(ctx, params)
		if response == nil && err == nil {
			response = &acp.UnarchiveSessionResponse{}
		}
		return response, err
	})
}

// checkArchivedReported logs a session/list response of an Agent that
// advertises session.archive and leaves out archived on a session, which
// the spec requires on every listed session. The SDK cannot know the
// value, so it sends the response as it is.
func (c *agentConn) checkArchivedReported(ctx context.Context, sessions []acp.SessionInfo) {
	if c.options.Capabilities.Session.Archive == nil {
		return
	}
	for _, session := range sessions {
		if session.Archived == nil {
			c.Logger.WarnContext(ctx, "acp: session/list left out archived, which session.archive requires", slog.String("session", string(session.SessionID)))
			return
		}
	}
}

// forkSession runs session/fork. The new session becomes active as after
// session/new. The source session does not change, and it does not have
// to be active.
func (c *agentConn) forkSession(ctx context.Context, request *jsonrpc.Request, reply jsonrpc.Reply) {
	forker, ok := c.agent.(SessionForker)
	if !ok || c.options.Capabilities.Session.Fork == nil {
		acprpc.MethodNotFound(reply, request.Method)
		return
	}
	params := new(acp.ForkSessionRequest)
	if !c.decodeParams(request, params, reply) || !c.rejectAnyChild(params.SessionID, reply) {
		return
	}
	// An empty cursorId decodes like an absent one, but the spec makes a
	// malformed cursorId invalid, not a fork of the whole session.
	if params.CursorID == "" && acprpc.HasNonNullMember(request.Params, "cursorId") {
		_ = acprpc.ReplyWith(reply, nil, acp.InvalidParamsError("cursorId is empty"))
		return
	}
	if err := c.validateSetup(setupMembers{params.Cwd, params.AdditionalDirectories, params.MCPServers, params.SystemPrompt, params.ConfigOptions}); err != nil {
		_ = acprpc.ReplyWith(reply, nil, err)
		return
	}
	c.RPC.Go(func() {
		response, err := forker.ForkSession(jsonrpc.WithoutOrdered(ctx), params)
		if err == nil && (response == nil || response.SessionID == "") {
			err = errors.New("ForkSession returned no sessionId")
		}
		if err != nil {
			acprpc.LogHandlerError(c.Logger, err)
			_ = acprpc.ReplyWith(reply, nil, err)
			return
		}
		c.activateAndReply(response.SessionID, reply, response)
	})
}

// checkClientCapabilities returns an error that matches acp.ErrNotSupported
// for an unstable update that needs a Client capability the Client did not
// advertise: prompt suggestions need session.promptSuggestions (and its
// image, audio or embeddedContext for those blocks), and skill entries in
// available commands need session.commands.skill.
func (c *agentConn) checkClientCapabilities(update acp.SessionUpdate) error {
	var session *acp.ClientSessionCapabilities
	if request := c.ClientInitialization(); request != nil && request.Capabilities != nil {
		session = request.Capabilities.Session
	}
	switch update := update.(type) {
	case *acp.PromptSuggestionsUpdate:
		if session == nil || session.PromptSuggestions == nil {
			return fmt.Errorf("%w: session.promptSuggestions", acp.ErrNotSupported)
		}
		suggestions := session.PromptSuggestions
		for _, suggestion := range update.Suggestions {
			for _, block := range suggestion.Prompt {
				switch block.(type) {
				case *acp.ImageContent:
					if suggestions.Image == nil {
						return fmt.Errorf("%w: session.promptSuggestions.image", acp.ErrNotSupported)
					}
				case *acp.AudioContent:
					if suggestions.Audio == nil {
						return fmt.Errorf("%w: session.promptSuggestions.audio", acp.ErrNotSupported)
					}
				case *acp.EmbeddedResource:
					if suggestions.EmbeddedContext == nil {
						return fmt.Errorf("%w: session.promptSuggestions.embeddedContext", acp.ErrNotSupported)
					}
				}
			}
		}
	case *acp.AvailableCommandsUpdate:
		for _, command := range update.AvailableCommands {
			if _, ok := command.(*acp.Skill); ok && (session == nil || session.Commands == nil || session.Commands.Skill == nil) {
				return fmt.Errorf("%w: session.commands.skill", acp.ErrNotSupported)
			}
		}
	}
	return nil
}
