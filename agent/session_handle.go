package agent

import (
	"context"
	"errors"
	"fmt"

	"github.com/go-acp/acp"
	"github.com/go-acp/acp/internal/acprpc"
	"github.com/go-acp/acp/internal/jsonrpc"
)

// agentSession implements Session.
type agentSession struct {
	conn    *agentConn
	id      acp.SessionID
	runtime *sessionRuntime
	// holding and held are protected by conn.mutex: live updates wait in
	// held while a replay runs.
	holding bool
	held    []heldUpdate
	// released is closed when the hold ends. Requests of the Agent wait
	// for it.
	released chan struct{}
}

// ID returns the session ID.
func (s *agentSession) ID() acp.SessionID {
	return s.id
}

// Conn returns the connection.
func (s *agentSession) Conn() Conn {
	return s.conn
}

// Update sends a session/update notification. Updates are written in the
// order of the Update calls.
//
// An error means that the update was not and will not be written. Update
// queues the update, then waits until it is written, which gives
// backpressure when the Client reads slowly. When ctx ends during that
// wait, the update stays queued and Update returns nil: a retry would
// write it twice, which duplicates a chunk.
func (s *agentSession) Update(ctx context.Context, update acp.SessionUpdate) error {
	return s.UpdateWithMeta(ctx, update, nil)
}

// UpdateWithMeta sends a session/update notification with params._meta,
// which describes this notification rather than the entity it updates.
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
	// Queue under the lock so that an update queued before close is
	// written before the close response, and none is queued after it.
	conn.mutex.Lock()
	wait, err := s.queueUpdateLocked(encoded, update, isResumeOutput(ctx))
	conn.mutex.Unlock()
	if err != nil {
		return err
	}
	return waitQueued(ctx, wait)
}

// waitQueued waits until a queued message is written. When ctx ends first,
// the message is still written later, so this is not an error.
func waitQueued(ctx context.Context, wait func(context.Context) error) error {
	err := wait(ctx)
	if err != nil && ctx.Err() != nil && errors.Is(err, ctx.Err()) {
		return nil
	}
	return err
}

// RequestPermission asks the Client to authorize an operation and waits
// for the answer. When ctx ends first, it sends $/cancel_request and
// returns ctx.Err(), which the Agent treats as not approved; this is what
// the spec requires for the permission requests of cancelled work.
//
// The request's SessionID is set to this session.
func (s *agentSession) RequestPermission(ctx context.Context, request *acp.RequestPermissionRequest) (*acp.RequestPermissionResponse, error) {
	request.SessionID = s.id
	if err := acprpc.CheckPermissionRequest(request); err != nil {
		return nil, err
	}
	response := new(acp.RequestPermissionResponse)
	return response, s.call(ctx, acp.MethodSessionRequestPermission, request, response)
}

// call sends a request for the session. The check and the queueing happen
// under one lock, so a request is never queued after the close response.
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
		// Requests are not history: during a replay they wait until the
		// session's replay_complete, as the spec recommends.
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
