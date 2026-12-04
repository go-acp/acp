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
