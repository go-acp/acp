package agent

import (
	"context"
	"encoding/json/jsontext"
	"errors"
	"fmt"

	"github.com/go-acp/acp"
	"github.com/go-acp/acp/internal/acprpc"
	"github.com/go-acp/acp/internal/jsonrpc"
)

func (s *agentSession) CreateElicitation(ctx context.Context, request *acp.CreateElicitationRequest) (*acp.CreateElicitationResponse, error) {
	if err := s.conn.checkElicitationMode(request.Mode); err != nil {
		return nil, err
	}
	switch {
	case !request.RequestID.IsZero():
		return nil, errors.New("acp: a session elicitation cannot name a requestId")
	case request.SessionID == "":
		request.SessionID = s.id
	case request.SessionID != s.id:
		return nil, fmt.Errorf("acp: the elicitation names session %q, not this session %q", request.SessionID, s.id)
	}
	var reservation *urlElicitation
	if request.Mode == acp.ElicitationModeURL {
		var err error
		if reservation, err = s.conn.reserveURLElicitation(request.ElicitationID, s.id); err != nil {
			return nil, err
		}
	}
	response := new(acp.CreateElicitationResponse)
	err := s.call(ctx, acp.MethodElicitationCreate, request, response)
	if reservation != nil && (err != nil || response.Action != acp.ElicitationActionAccept) {

		s.conn.releaseURLElicitation(request.ElicitationID, reservation)
	}
	return response, err
}

func (c *agentConn) checkElicitationMode(mode acp.ElicitationMode) error {
	clientRequest := c.ClientInitialization()
	var elicitation *acp.ElicitationCapabilities
	if clientRequest != nil && clientRequest.Capabilities != nil {
		elicitation = clientRequest.Capabilities.Elicitation
	}
	switch {
	case elicitation == nil:
		return fmt.Errorf("%w: elicitation", acp.ErrNotSupported)
	case mode == acp.ElicitationModeForm:
		if elicitation.Form == nil {
			return fmt.Errorf("%w: elicitation.form", acp.ErrNotSupported)
		}
	case mode == acp.ElicitationModeURL:
		if elicitation.URL == nil {
			return fmt.Errorf("%w: elicitation.url", acp.ErrNotSupported)
		}
	default:

		return fmt.Errorf("%w: elicitation mode %q", acp.ErrNotSupported, mode)
	}
	return nil
}

func IncomingRequestID(ctx context.Context) (acp.RequestID, bool) {
	id, ok := jsonrpc.IncomingID(ctx)
	if !ok {
		return acp.RequestID{}, false
	}
	if number, ok := id.Number(); ok {
		return acp.NumberRequestID(number), true
	}
	if text, ok := id.Text(); ok {
		return acp.StringRequestID(text), true
	}
	return acp.RequestID{}, false
}

func (c *agentConn) CreateElicitation(ctx context.Context, request *acp.CreateElicitationRequest) (*acp.CreateElicitationResponse, error) {
	if jsonrpc.IsOrdered(ctx) {
		return nil, acp.ErrBlockingCall
	}
	if c.RPC == nil {
		return nil, acp.ErrNotInitialized
	}
	if err := c.checkElicitationMode(request.Mode); err != nil {
		return nil, err
	}
	incomingID, ok := IncomingRequestID(ctx)
	switch {
	case !ok:
		return nil, errors.New("acp: a request-scoped elicitation needs the context of a Client request's handler")
	case request.SessionID != "" || request.ToolCallID != "":
		return nil, errors.New("acp: a request-scoped elicitation cannot name a sessionId or toolCallId")
	case !request.RequestID.IsZero() && request.RequestID != incomingID:
		return nil, fmt.Errorf("acp: the elicitation names request %s, not the handler's request %s", request.RequestID, incomingID)
	}
	request.RequestID = incomingID
	encoded, err := acprpc.EncodeValue(request)
	if err != nil {
		return nil, fmt.Errorf("acp: %s: encode params: %w", acp.MethodElicitationCreate, err)
	}
	var reservation *urlElicitation
	if request.Mode == acp.ElicitationModeURL {
		if reservation, err = c.reserveURLElicitation(request.ElicitationID, ""); err != nil {
			return nil, err
		}
	}
	response := new(acp.CreateElicitationResponse)
	err = c.callFor(ctx, encoded, response)
	if reservation != nil && (err != nil || response.Action != acp.ElicitationActionAccept) {
		c.releaseURLElicitation(request.ElicitationID, reservation)
	}
	if err != nil {
		return nil, err
	}
	return response, nil
}

func (c *agentConn) callFor(ctx context.Context, params jsontext.Value, result *acp.CreateElicitationResponse) error {
	call, err := c.RPC.RequestFor(ctx, acp.MethodElicitationCreate, params)
	if errors.Is(err, jsonrpc.ErrRequestAnswered) {
		return errors.New("acp: the Client request of the elicitation is already answered")
	}
	if err != nil {
		return acprpc.FromRPCError(err)
	}
	raw, err := call.Await(ctx)
	if err != nil && ctx.Err() != nil && errors.Is(err, ctx.Err()) {

		call.Cancel()
		call.Abandon()
	}
	if err != nil {
		return acprpc.FromRPCError(err)
	}
	if err := c.Decode(raw, result); err != nil {
		return fmt.Errorf("acp: %s: decode result: %w", acp.MethodElicitationCreate, err)
	}
	return nil
}

func (c *agentConn) CompleteElicitation(ctx context.Context, notification *acp.CompleteElicitationNotification) error {
	encoded, err := acprpc.EncodeValue(notification)
	if err != nil {
		return fmt.Errorf("acp: elicitation/complete: %w", err)
	}
	if c.RPC == nil {
		return acp.ErrNotInitialized
	}
	c.mutex.Lock()
	wait, err := c.RPC.NotifyQueued(acp.MethodElicitationComplete, encoded)
	if reservation := c.urlElicitations[notification.ElicitationID]; err == nil && reservation != nil && reservation.sessionID == "" {
		delete(c.urlElicitations, notification.ElicitationID)
	}
	c.mutex.Unlock()
	if err != nil {
		return err
	}
	return waitQueued(ctx, wait)
}

type urlElicitation struct {
	sessionID acp.SessionID
}

func (c *agentConn) reserveURLElicitation(elicitationID acp.ElicitationID, sessionID acp.SessionID) (*urlElicitation, error) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	if _, inUse := c.urlElicitations[elicitationID]; inUse {
		return nil, fmt.Errorf("acp: elicitationId %q is in use by an outstanding URL elicitation", elicitationID)
	}
	reservation := &urlElicitation{sessionID: sessionID}
	c.urlElicitations[elicitationID] = reservation
	return reservation, nil
}

func (c *agentConn) releaseURLElicitation(elicitationID acp.ElicitationID, reservation *urlElicitation) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	if c.urlElicitations[elicitationID] == reservation {
		delete(c.urlElicitations, elicitationID)
	}
}

func (s *agentSession) CompleteElicitation(ctx context.Context, notification *acp.CompleteElicitationNotification) error {
	encoded, err := acprpc.EncodeValue(notification)
	if err != nil {
		return fmt.Errorf("acp: elicitation/complete: %w", err)
	}
	conn := s.conn
	if conn.RPC == nil {
		return acp.ErrNotInitialized
	}
	conn.mutex.Lock()
	if err := conn.canSendLocked(s.id); err != nil {
		conn.mutex.Unlock()
		return err
	}
	wait, err := conn.RPC.NotifyQueued(acp.MethodElicitationComplete, encoded)
	if reservation := conn.urlElicitations[notification.ElicitationID]; err == nil && reservation != nil && reservation.sessionID == s.id {
		delete(conn.urlElicitations, notification.ElicitationID)
	}
	conn.mutex.Unlock()
	if err != nil {
		return err
	}
	return waitQueued(ctx, wait)
}
