package agent

import (
	"cmp"
	"context"
	"slices"

	"github.com/go-acp/acp"
	"github.com/go-acp/acp/internal/acprpc"
	"github.com/go-acp/acp/internal/jsonrpc"
)

// The lifecycle requests of one session (session/resume, session/close,
// session/delete, and the unstable session/archive and session/unarchive)
// run one at a time, in receive order: a request that arrives while
// another one runs waits in afterSettle. A request that does not answer at
// once starts with a synchronous step, under the connection's lock, that
// marks the session busy, and ends with settle,
// which clears busy and starts the next waiting request. Only the running
// request clears busy, so a later request cannot start before it ends.

// startOrDefer runs start now, or queues it when another lifecycle request
// of the session runs or waits. It runs on the ordered goroutine.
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

// waitsLocked reports whether a new lifecycle request must wait.
func (r *sessionRecord) waitsLocked() bool {
	return r.busy || r.draining || len(r.afterSettle) > 0
}

// joinClose adds a session/close that arrives while the session is
// closing, with nothing else waiting, to that close: it gets the outcome
// of the first one, not an early success.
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

// settle ends a lifecycle request: it clears busy and starts the waiting
// requests one at a time, until one of them keeps the session busy or
// closing.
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
			// The request that runs now calls settle when it ends.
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

// dropCreatedLocked removes a record that a request for an unknown session
// made, when nothing runs or waits and the session is closed.
func (c *agentConn) dropCreatedLocked(sessionID acp.SessionID, record *sessionRecord) {
	if record.created && !record.busy && !record.draining && len(record.afterSettle) == 0 && record.state == sessionClosed {
		delete(c.sessions, sessionID)
	}
}

// resumeSession runs session/resume.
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
			// The error response comes first: for a session that stays
			// active, held live updates do not enter the replay.
			c.releaseReplayHold(params.SessionID)
			return
		}
		// What is still held is sent before the response, also when the
		// handler sent no replay_complete, and each child announced
		// during the request gets its marker after its announcement.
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

// beginResume marks a session busy while a session/resume runs, and lets a
// closed or unknown session, and its children, send the replay and the
// state snapshot. With replay, it holds the live updates of the session
// and its children. It returns a function that restores the earlier state
// when the resume fails.
func (c *agentConn) beginResume(sessionID acp.SessionID, replay bool) func() {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	record := c.sessions[sessionID]
	if record == nil {
		record = &sessionRecord{state: sessionClosed, prompts: map[*PromptCall]struct{}{}, created: true}
		c.sessions[sessionID] = record
	}
	record.busy = true
	// The Client discards the capabilities of the children on resume.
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
		// Children announced during the failed resume end too, also those
		// whose announcement is still held.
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

// holdReplayLocked starts a replay of a root session: the live updates of
// the root and of its known children wait until their replay_complete.
// The mutex must be held.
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
	// Parents before children: a release sends a parent's held
	// announcements before the updates of its children.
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

// addReplayMemberLocked adds a session to the replay of a root and holds
// its live updates. A session that takes part in a replay already is left
// as it is. The mutex must be held.
func (c *agentConn) addReplayMemberLocked(rootID, sessionID acp.SessionID) {
	if _, member := c.replayOf[sessionID]; member {
		return
	}
	c.replayOf[sessionID] = rootID
	c.replays[rootID] = append(c.replays[rootID], sessionID)
	c.sessionLocked(sessionID).holdLocked()
}

// markAnnouncedChildren sends replay_complete for each child whose
// announcement was written during the replay of a root session and that
// has no marker yet. A marker releases the child's held updates, which can
// announce more children, so it repeats until none is left.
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

// finishReplay ends the replay of a successful resume: it releases the
// members that still hold, in order, and after each release sends the
// markers of the children whose announcement that release wrote.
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

// releaseReplayHold ends the replay of a root session: what its members
// still hold is sent, the root's first, then each child's in announcement
// order.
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

// activate makes a new or resumed session active, and reports whether it
// did. A session that is already active stays as it is.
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

// closeKind is the request that closeFlow runs.
type closeKind uint8

const (
	closeSession closeKind = iota
	deleteSession
	// archiveSession is the unstable session/archive.
	archiveSession
)

// closeFlow runs session/close, session/delete or session/archive. For an
// active session, the session stops taking prompts, its turns and those of
// its children are cancelled, the handler (CloseSession, DeleteSession or
// ArchiveSession) stops its work, and then, under one lock, the SDK
// cancels the session's pending requests, answers the prompts the Agent
// left, and queues the response. No session message can be queued after
// it. For a session that is not active, close answers success without the
// handler (closing is idempotent), and delete and archive run their
// handler alone (they must still delete or archive). Only a delete makes
// the SDK forget the session.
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
		// The turns of the children are cancelled first: the root's
		// ServeSession may wait for them. Then the root's turn ends, with
		// its final updates.
		for _, childID := range c.childrenOf(sessionID) {
			c.session(childID).cancelTurn()
		}
		c.stopServing(sessionID)
		response, err := handler(handlerCtx)
		if err != nil {
			// The session stays active: serve it again.
			if launch := c.prepareServing(sessionID); launch != nil {
				launch()
			}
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
		// The session is closed, so nothing more is sent for it. A delete
		// forgets it before the response, so that a Client that reads the
		// response sees the recorder without it.
		if kind == deleteSession {
			c.forgetSession(sessionID)
		}
		for _, closeReply := range replies {
			_ = acprpc.ReplyWith(closeReply, response, nil)
		}
	})
}

// forgetSession drops what the connection keeps for a deleted session: its
// handle and its prompt queue, with the idempotency keys. A Recorder that
// implements Forgetter forgets the session too.
func (c *agentConn) forgetSession(sessionID acp.SessionID) {
	c.queue.Forget(sessionID)
	c.mutex.Lock()
	delete(c.handles, sessionID)
	c.mutex.Unlock()
	if forgetter, ok := c.options.Recorder.(Forgetter); ok {
		forgetter.Forget(sessionID)
	}
}

// childrenOf returns the announced children of a root session.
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

// finishCloseLocked marks a session closed after its handler returned. The
// mutex must be held, and the close response is queued after it.
func (c *agentConn) finishCloseLocked(sessionID acp.SessionID, record *sessionRecord) {
	record.state = sessionClosed
	// The session's pending requests, and those of its children, are
	// cancelled before the response, as the spec requires.
	closing := []acp.SessionID{sessionID}
	for childID, child := range c.children {
		if child.root == sessionID {
			closing = append(closing, childID)
			// The child can no longer be named, and the Agent can no longer
			// send for it.
			delete(c.children, childID)
			c.closedChildren[childID] = sessionID
		}
	}
	for _, closingID := range closing {
		for call := range c.pendingCalls[closingID] {
			call.Cancel()
		}
	}
	// The URL elicitations of the closed sessions end with them.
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
		// A committed prompt is being inserted: the Agent answers it with its
		// messageId, which may follow the close response. Only a pending call
		// is answered here, in one step that Commit cannot race with.
		if call.state.CompareAndSwap(promptPending, promptAnswered) {
			delete(record.prompts, call)
			_ = acprpc.ReplyWith(call.reply, nil, acprpc.ErrRequestCancelled)
		}
	}
}

// runInOrder runs a request that waits for the other lifecycle requests of
// the session, as they wait for it, but does not change the session's
// state: the unstable session/unarchive. The session does not have to be
// active.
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
