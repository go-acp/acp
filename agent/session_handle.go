package agent

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"

	"github.com/go-acp/acp"
	"github.com/go-acp/acp/internal/acprpc"
	"github.com/go-acp/acp/internal/jsonrpc"
)

type agentSession struct {
	conn    *agentConn
	id      acp.SessionID
	runtime *sessionRuntime

	holding bool
	held    []heldUpdate

	released chan struct{}
}

func (s *agentSession) ID() acp.SessionID {
	return s.id
}

func (s *agentSession) Conn() Conn {
	return s.conn
}

func (s *agentSession) Update(ctx context.Context, update acp.SessionUpdate) error {
	return s.UpdateWithMeta(ctx, update, nil)
}

func (s *agentSession) UpdateWithMeta(ctx context.Context, update acp.SessionUpdate, meta acp.Meta) error {
	if update == nil {
		return errors.New("acp: nil session update")
	}
	if err := s.conn.checkClientCapabilities(update); err != nil {
		return err
	}
	encoded, err := acprpc.EncodeValue(&acp.UpdateSessionNotification{SessionID: s.id, Update: update, Meta: meta})
	if err != nil {
		return fmt.Errorf("acp: session/update: %w", err)
	}
	conn := s.conn
	if conn.RPC == nil {
		return acp.ErrNotInitialized
	}
	if _, ok := update.(acp.StateUpdate); ok {
		return s.updateState(ctx, update, meta)
	}

	conn.mutex.Lock()
	wait, err := s.queueUpdateLocked(encoded, update, isResumeOutput(ctx))
	conn.mutex.Unlock()
	if err != nil {
		return err
	}
	return waitQueued(ctx, wait)
}

func waitQueued(ctx context.Context, wait func(context.Context) error) error {
	err := wait(ctx)
	if err != nil && ctx.Err() != nil && errors.Is(err, ctx.Err()) {
		return nil
	}
	return err
}

func (s *agentSession) RequestPermission(ctx context.Context, request *acp.RequestPermissionRequest) (*acp.RequestPermissionResponse, error) {
	request.SessionID = s.id
	if err := acprpc.CheckPermissionRequest(request, filepath.IsAbs); err != nil {
		return nil, err
	}
	response := new(acp.RequestPermissionResponse)
	return response, s.call(ctx, acp.MethodSessionRequestPermission, request, response)
}

func (s *agentSession) call(ctx context.Context, method string, params, result any) error {
	if jsonrpc.IsOrdered(ctx) {
		return acp.ErrBlockingCall
	}
	encoded, err := acprpc.EncodeValue(params)
	if err != nil {
		return fmt.Errorf("acp: %s: encode params: %w", method, err)
	}
	conn := s.conn
	if conn.RPC == nil {
		return acp.ErrNotInitialized
	}
	conn.mutex.Lock()
	for s.holding && !isResumeOutput(ctx) {

		released := s.released
		conn.mutex.Unlock()
		select {
		case <-released:
		case <-ctx.Done():
			return ctx.Err()
		}
		conn.mutex.Lock()
	}
	if err := conn.canSendLocked(s.id); err != nil {
		conn.mutex.Unlock()
		return err
	}
	call, err := conn.RPC.Request(ctx, method, encoded)
	if err == nil {
		if conn.pendingCalls[s.id] == nil {
			conn.pendingCalls[s.id] = map[*jsonrpc.Call]struct{}{}
		}
		conn.pendingCalls[s.id][call] = struct{}{}
	}
	conn.mutex.Unlock()
	if err != nil {
		return acprpc.FromRPCError(err)
	}
	defer func() {
		conn.mutex.Lock()
		delete(conn.pendingCalls[s.id], call)
		if len(conn.pendingCalls[s.id]) == 0 {
			delete(conn.pendingCalls, s.id)
		}
		conn.mutex.Unlock()
	}()
	raw, err := call.Await(ctx)
	if err != nil {
		if ctx.Err() != nil && errors.Is(err, ctx.Err()) {
			call.Cancel()
			call.Abandon()
		}
		return acprpc.FromRPCError(err)
	}
	if err := conn.Decode(raw, result); err != nil {
		return fmt.Errorf("acp: %s: decode result: %w", method, err)
	}
	return nil
}
