package client

import (
	"context"
	"fmt"

	"github.com/go-acp/acp"
)

// This file has the Client calls of the methods that only the unstable
// schema has. Each one needs its session capability: without it, the call
// returns acp.ErrNotSupported and sends nothing.

// SetSessionTitle sets the title of a session. It needs the session.title
// capability.
func (c *clientConn) SetSessionTitle(ctx context.Context, request *acp.SetSessionTitleRequest) (*acp.SetSessionTitleResponse, error) {
	if err := c.requireSessionCapability("session.title", func(capabilities *acp.SessionCapabilities) bool { return capabilities.Title != nil }); err != nil {
		return nil, err
	}
	response := new(acp.SetSessionTitleResponse)
	return response, c.call(ctx, acp.MethodSessionSetTitle, request, response)
}

// SessionStatus asks whether the Agent has a session in memory. It needs
// the session.status capability.
func (c *clientConn) SessionStatus(ctx context.Context, request *acp.SessionStatusRequest) (*acp.SessionStatusResponse, error) {
	if err := c.requireSessionCapability("session.status", func(capabilities *acp.SessionCapabilities) bool { return capabilities.Status != nil }); err != nil {
		return nil, err
	}
	response := new(acp.SessionStatusResponse)
	return response, c.call(ctx, acp.MethodSessionStatus, request, response)
}

// SessionOptions returns the config options that a session would start
// with. It needs the session.options capability.
func (c *clientConn) SessionOptions(ctx context.Context, request *acp.SessionOptionsRequest) (*acp.SessionOptionsResponse, error) {
	if err := c.requireSessionCapability("session.options", func(capabilities *acp.SessionCapabilities) bool { return capabilities.Options != nil }); err != nil {
		return nil, err
	}
	response := new(acp.SessionOptionsResponse)
	return response, c.call(ctx, acp.MethodSessionOptions, request, response)
}

// ArchiveSession hides a session from the default session/list results.
// It needs the session.archive capability.
func (c *clientConn) ArchiveSession(ctx context.Context, request *acp.ArchiveSessionRequest) (*acp.ArchiveSessionResponse, error) {
	if err := c.requireSessionCapability("session.archive", archiveSupported); err != nil {
		return nil, err
	}
	response := new(acp.ArchiveSessionResponse)
	return response, c.call(ctx, acp.MethodSessionArchive, request, response)
}

// UnarchiveSession returns an archived session to the default
// session/list results. It needs the session.archive capability.
func (c *clientConn) UnarchiveSession(ctx context.Context, request *acp.UnarchiveSessionRequest) (*acp.UnarchiveSessionResponse, error) {
	if err := c.requireSessionCapability("session.archive", archiveSupported); err != nil {
		return nil, err
	}
	response := new(acp.UnarchiveSessionResponse)
	return response, c.call(ctx, acp.MethodSessionUnarchive, request, response)
}

func archiveSupported(capabilities *acp.SessionCapabilities) bool {
	return capabilities.Archive != nil
}

// ForkSession creates a new session from the history of an existing one.
// It needs the session.fork capability.
func (c *clientConn) ForkSession(ctx context.Context, request *acp.ForkSessionRequest) (*acp.ForkSessionResponse, error) {
	initialized, err := c.ready(true)
	if err != nil {
		return nil, err
	}
	if sessionCapabilities(initialized).Fork == nil {
		return nil, fmt.Errorf("%w: session.fork", acp.ErrNotSupported)
	}
	if err := checkSetup(initialized, request.AdditionalDirectories, request.SystemPrompt, request.ConfigOptions); err != nil {
		return nil, err
	}
	response := new(acp.ForkSessionResponse)
	return response, c.call(ctx, acp.MethodSessionFork, request, response)
}

// requireSessionCapability checks that initialize completed and that the
// Agent advertised the session capability that supported reports.
func (c *clientConn) requireSessionCapability(name string, supported func(*acp.SessionCapabilities) bool) error {
	initialized, err := c.ready(true)
	if err != nil {
		return err
	}
	if !supported(sessionCapabilities(initialized)) {
		return fmt.Errorf("%w: %s", acp.ErrNotSupported, name)
	}
	return nil
}
