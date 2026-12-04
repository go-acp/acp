package client

import (
	"context"
	"fmt"

	"github.com/go-acp/acp"
)

func (c *clientConn) SetSessionTitle(ctx context.Context, request *acp.SetSessionTitleRequest) (*acp.SetSessionTitleResponse, error) {
	if err := c.requireSessionCapability("session.title", func(capabilities *acp.SessionCapabilities) bool { return capabilities.Title != nil }); err != nil {
		return nil, err
	}
	response := new(acp.SetSessionTitleResponse)
	return response, c.call(ctx, acp.MethodSessionSetTitle, request, response)
}

func (c *clientConn) SessionStatus(ctx context.Context, request *acp.SessionStatusRequest) (*acp.SessionStatusResponse, error) {
	if err := c.requireSessionCapability("session.status", func(capabilities *acp.SessionCapabilities) bool { return capabilities.Status != nil }); err != nil {
		return nil, err
	}
	response := new(acp.SessionStatusResponse)
	return response, c.call(ctx, acp.MethodSessionStatus, request, response)
}

func (c *clientConn) SessionOptions(ctx context.Context, request *acp.SessionOptionsRequest) (*acp.SessionOptionsResponse, error) {
	if err := c.requireSessionCapability("session.options", func(capabilities *acp.SessionCapabilities) bool { return capabilities.Options != nil }); err != nil {
		return nil, err
	}
	response := new(acp.SessionOptionsResponse)
	return response, c.call(ctx, acp.MethodSessionOptions, request, response)
}

func (c *clientConn) ArchiveSession(ctx context.Context, request *acp.ArchiveSessionRequest) (*acp.ArchiveSessionResponse, error) {
	if err := c.requireSessionCapability("session.archive", archiveSupported); err != nil {
		return nil, err
	}
	response := new(acp.ArchiveSessionResponse)
	return response, c.call(ctx, acp.MethodSessionArchive, request, response)
}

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
