package agent

import (
	"cmp"
	"context"
	"slices"

	"github.com/go-acp/acp"
	"github.com/go-acp/acp/internal/acprpc"
	"github.com/go-acp/acp/internal/jsonrpc"
)

func (c *agentConn) startOrDefer(sessionID acp.SessionID, start func()) {
	c.mutex.Lock()
	if record := c.sessions[sessionID]; record != nil && record.waitsLocked() {
		record.afterSettle = append(record.afterSettle, start)
		c.mutex.Unlock()
		return
	}
	c.mutex.Unlock()
	start()
}

func (r *sessionRecord) waitsLocked() bool {
	return r.busy || r.draining || len(r.afterSettle) > 0
}

func (c *agentConn) joinClose(sessionID acp.SessionID, reply jsonrpc.Reply) bool {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	record := c.sessions[sessionID]
	if record == nil || record.state != sessionClosing || record.draining || len(record.afterSettle) > 0 {
		return false
	}
	record.closeReplies = append(record.closeReplies, reply)
	return true
}

func (c *agentConn) settle(sessionID acp.SessionID) {
	c.mutex.Lock()
	record := c.sessions[sessionID]
	if record == nil {
		c.mutex.Unlock()
		return
	}
	record.busy = false
	if record.draining {
		c.mutex.Unlock()
		return
	}
	record.draining = true
	for {
		if record.busy || len(record.afterSettle) == 0 {

			record.draining = false
			c.dropCreatedLocked(sessionID, record)
			c.mutex.Unlock()
			return
		}
		next := record.afterSettle[0]
		record.afterSettle = record.afterSettle[1:]
		c.mutex.Unlock()
		next()
		c.mutex.Lock()
	}
}

func (c *agentConn) dropCreatedLocked(sessionID acp.SessionID, record *sessionRecord) {
	if record.created && !record.busy && !record.draining && len(record.afterSettle) == 0 && record.state == sessionClosed {
		delete(c.sessions, sessionID)
	}
}

func (c *agentConn) resumeSession(ctx context.Context, params *acp.ResumeSessionRequest, reply jsonrpc.Reply) {
	replay := params.ReplayFrom != nil
	rollback := c.beginResume(params.SessionID, replay)
	handlerCtx := jsonrpc.WithoutOrdered(ctx)
	if replay {
		handlerCtx = context.WithValue(handlerCtx, resumeOutputKey{}, true)
	}
	c.RPC.Go(func() {
		defer c.settle(params.SessionID)
		response, err := c.agent.ResumeSession(handlerCtx, params)
		if err != nil {
			rollback()
			acprpc.LogHandlerError(c.Logger, err)
			_ = acprpc.ReplyWith(reply, nil, err)

			c.releaseReplayHold(params.SessionID)
			return
		}

		if replay {
			if err := c.finishReplay(handlerCtx, params.SessionID); err != nil {
				acprpc.LogHandlerError(c.Logger, err)
			}
		}
		c.releaseReplayHold(params.SessionID)
		var launch func()
		if c.activate(params.SessionID) {
			launch = c.prepareServing(params.SessionID)
		}
		_ = acprpc.ReplyWith(reply, response, nil)
		if launch != nil {
			launch()
		}
	})
}

func (c *agentConn) beginResume(sessionID acp.SessionID, replay bool) func() {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	record := c.sessions[sessionID]
	if record == nil {
		record = &sessionRecord{state: sessionClosed, prompts: map[*PromptCall]struct{}{}, created: true}
		c.sessions[sessionID] = record
	}
	record.busy = true

	for _, child := range c.children {
		if child.root == sessionID {
			child.cancel = false
		}
	}
	if replay {
		c.holdReplayLocked(sessionID)
	}
	if record.state != sessionClosed {
		return func() {}
	}
	record.state = sessionResuming
	var children []acp.SessionID
	for childID, root := range c.closedChildren {
		if root == sessionID {
			children = append(children, childID)
			delete(c.closedChildren, childID)
		}
	}
	return func() {
		c.mutex.Lock()
		defer c.mutex.Unlock()
		if record.state != sessionResuming {
			return
		}
		record.state = sessionClosed
		for _, childID := range children {
			c.closedChildren[childID] = sessionID
		}

		for childID, child := range c.children {
			if child.root == sessionID {
				delete(c.children, childID)
				c.closedChildren[childID] = sessionID
			}
		}
		for _, member := range c.replays[sessionID] {
			if member != sessionID {
				delete(c.children, member)
				c.closedChildren[member] = sessionID
			}
		}
	}
}

func (c *agentConn) holdReplayLocked(rootID acp.SessionID) {
	c.releaseReplayHoldLocked(rootID)
	c.addReplayMemberLocked(rootID, rootID)
	var known []acp.SessionID
	for childID, child := range c.children {
		if child.root == rootID {
			known = append(known, childID)
		}
	}
	for childID, root := range c.closedChildren {
		if root == rootID {
			known = append(known, childID)
		}
	}

	depth := func(sessionID acp.SessionID) int {
		count := 0
		for parent, ok := c.parents[sessionID]; ok && parent != rootID && count < len(c.parents); parent, ok = c.parents[parent] {
			count++
		}
		return count
	}
	slices.SortFunc(known, func(a, b acp.SessionID) int {
		return cmp.Or(cmp.Compare(depth(a), depth(b)), cmp.Compare(a, b))
	})
	for _, childID := range known {
		c.addReplayMemberLocked(rootID, childID)
	}
}

func (c *agentConn) addReplayMemberLocked(rootID, sessionID acp.SessionID) {
	if _, member := c.replayOf[sessionID]; member {
		return
	}
	c.replayOf[sessionID] = rootID
	c.replays[rootID] = append(c.replays[rootID], sessionID)
	c.sessionLocked(sessionID).holdLocked()
}

func (c *agentConn) markAnnouncedChildren(ctx context.Context, rootID acp.SessionID) error {
	for {
		c.mutex.Lock()
		var unmarked []acp.SessionID
		for _, member := range c.replays[rootID] {
			if member != rootID && c.replayAnnounced[member] && !c.replayMarked[member] {
				unmarked = append(unmarked, member)
			}
		}
		c.mutex.Unlock()
		if len(unmarked) == 0 {
			return nil
		}
		for _, childID := range unmarked {
			if err := c.session(childID).sendReplayed(ctx, &acp.ReplayComplete{}); err != nil {
				return err
			}
		}
	}
}

func (c *agentConn) finishReplay(ctx context.Context, rootID acp.SessionID) error {
	for {
		if err := c.markAnnouncedChildren(ctx, rootID); err != nil {
			return err
		}
		c.mutex.Lock()
		var holding *agentSession
		for _, member := range c.replays[rootID] {
			if session := c.sessionLocked(member); session.holding {
				holding = session
				break
			}
		}
		if holding == nil {
			c.mutex.Unlock()
			return nil
		}
		holding.releaseHoldLocked()
		c.mutex.Unlock()
	}
}

func (c *agentConn) releaseReplayHold(rootID acp.SessionID) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	c.releaseReplayHoldLocked(rootID)
}

func (c *agentConn) releaseReplayHoldLocked(rootID acp.SessionID) {
	members := c.replays[rootID]
	delete(c.replays, rootID)
	for _, member := range members {
		delete(c.replayOf, member)
		delete(c.replayAnnounced, member)
		delete(c.replayMarked, member)
	}
	for _, member := range members {
		c.sessionLocked(member).releaseHoldLocked()
	}
}

func (c *agentConn) activate(sessionID acp.SessionID) bool {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	if record := c.sessions[sessionID]; record != nil {
		if record.state != sessionResuming {
			return false
		}
		record.state, record.created = sessionActive, false
		return true
	}
	c.sessions[sessionID] = &sessionRecord{state: sessionActive, prompts: map[*PromptCall]struct{}{}}
	return true
}

type closeKind uint8

const (
	closeSession closeKind = iota
	deleteSession

	archiveSession
)

func (c *agentConn) closeFlow(ctx context.Context, sessionID acp.SessionID, reply jsonrpc.Reply, kind closeKind, handler func(context.Context) (any, error)) {
	c.mutex.Lock()
	record := c.sessions[sessionID]
	if record == nil || record.state != sessionActive {
		if kind == closeSession {
			c.mutex.Unlock()
			_ = acprpc.ReplyWith(reply, &acp.CloseSessionResponse{}, nil)
			return
		}
		if record == nil {
			record = &sessionRecord{state: sessionClosed, prompts: map[*PromptCall]struct{}{}, created: true}
			c.sessions[sessionID] = record
		}
		record.busy = true
		c.mutex.Unlock()
		c.RPC.Go(func() {
			defer c.settle(sessionID)
			response, err := handler(jsonrpc.WithoutOrdered(ctx))
			if err == nil && kind == deleteSession {
				c.forgetSession(sessionID)
			}
			acprpc.LogHandlerError(c.Logger, err)
			_ = acprpc.ReplyWith(reply, response, err)
		})
		return
	}
	record.state = sessionClosing
	record.busy = true
	c.mutex.Unlock()
	c.RPC.Go(func() {
		defer c.settle(sessionID)
		handlerCtx := jsonrpc.WithoutOrdered(ctx)

		for _, childID := range c.childrenOf(sessionID) {
			c.session(childID).cancelTurn()
		}
		c.stopServing(sessionID)
		response, err := handler(handlerCtx)
		if err != nil {

			if launch := c.prepareServing(sessionID); launch != nil {
				launch()
			}
		} else if c.server != nil {
			c.settleCommitted(sessionID, acprpc.ErrRequestCancelled)
		}
		c.mutex.Lock()
		replies := append([]jsonrpc.Reply{reply}, record.closeReplies...)
		record.closeReplies = nil
		if err != nil {
			record.state = sessionActive
			for _, closeReply := range replies {
				_ = acprpc.ReplyWith(closeReply, nil, err)
			}
			c.mutex.Unlock()
			return
		}
		c.finishCloseLocked(sessionID, record)
		c.mutex.Unlock()

		if kind == deleteSession {
			c.forgetSession(sessionID)
		}
		for _, closeReply := range replies {
			_ = acprpc.ReplyWith(closeReply, response, nil)
		}
	})
}

func (c *agentConn) forgetSession(sessionID acp.SessionID) {
	c.queue.Forget(sessionID)
	c.mutex.Lock()
	delete(c.handles, sessionID)
	c.mutex.Unlock()
	if forgetter, ok := c.options.Recorder.(Forgetter); ok {
		forgetter.Forget(sessionID)
	}
}

func (c *agentConn) childrenOf(rootID acp.SessionID) []acp.SessionID {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	var children []acp.SessionID
	for childID, child := range c.children {
		if child.root == rootID {
			children = append(children, childID)
		}
	}
	return children
}

func (c *agentConn) finishCloseLocked(sessionID acp.SessionID, record *sessionRecord) {
	record.state = sessionClosed

	closing := []acp.SessionID{sessionID}
	for childID, child := range c.children {
		if child.root == sessionID {
			closing = append(closing, childID)

			delete(c.children, childID)
			c.closedChildren[childID] = sessionID
		}
	}
	for _, closingID := range closing {
		for call := range c.pendingCalls[closingID] {
			call.Cancel()
		}
	}

	closingSet := make(map[acp.SessionID]struct{}, len(closing))
	for _, closingID := range closing {
		closingSet[closingID] = struct{}{}
	}
	for elicitationID, reservation := range c.urlElicitations {
		if _, closed := closingSet[reservation.sessionID]; closed {
			delete(c.urlElicitations, elicitationID)
		}
	}
	for call := range record.prompts {

		if call.state.CompareAndSwap(promptPending, promptAnswered) {
			delete(record.prompts, call)
			_ = acprpc.ReplyWith(call.reply, nil, acprpc.ErrRequestCancelled)
		}
	}
}

func (c *agentConn) runInOrder(ctx context.Context, sessionID acp.SessionID, reply jsonrpc.Reply, handler func(context.Context) (any, error)) {
	c.startOrDefer(sessionID, func() {
		c.mutex.Lock()
		record := c.sessions[sessionID]
		if record == nil {
			record = &sessionRecord{state: sessionClosed, prompts: map[*PromptCall]struct{}{}, created: true}
			c.sessions[sessionID] = record
		}
		record.busy = true
		c.mutex.Unlock()
		c.RPC.Go(func() {
			defer c.settle(sessionID)
			response, err := handler(jsonrpc.WithoutOrdered(ctx))
			acprpc.LogHandlerError(c.Logger, err)
			_ = acprpc.ReplyWith(reply, response, err)
		})
	})
}
