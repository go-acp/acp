package agent

import (
	"errors"
	"fmt"

	"github.com/go-acp/acp"
	"github.com/go-acp/acp/internal/acprpc"
	"github.com/go-acp/acp/internal/jsonrpc"
)

// recordChildLocked registers a child session from a subagent_update sent
// on its parent, and applies the capabilities patch. The mutex must be
// held.
func (c *agentConn) recordChildLocked(parent acp.SessionID, update *acp.SubagentUpdate, history bool) {
	root := parent
	if parentChild := c.children[parent]; parentChild != nil {
		root = parentChild.root
	}
	child := c.children[update.SessionID]
	if child == nil {
		child = &childRecord{root: root}
		c.children[update.SessionID] = child
	}
	c.parents[update.SessionID] = parent
	switch {
	case history:
		// Replayed capabilities are historical, not current.
	case update.Capabilities.IsNull():
		child.cancel = false
	case update.Capabilities.IsSet():
		capabilities, _ := update.Capabilities.Get()
		child.cancel = capabilities.Cancel != nil
	}
}

// checkChildLocked checks a subagent_update before it is sent. The spec
// says that it cannot name its own outer session, create a cycle, move a
// child to another parent, or reuse the ID of an unrelated session. The
// mutex must be held.
func (c *agentConn) checkChildLocked(parent, childID acp.SessionID) error {
	if childID == "" {
		return errors.New("acp: subagent_update needs a sessionId")
	}
	for ancestor, ok := parent, true; ok; ancestor, ok = c.parents[ancestor] {
		if ancestor == childID {
			return fmt.Errorf("acp: subagent_update on %q names %q, which is that session or one of its parents", parent, childID)
		}
	}
	if current, announced := c.parents[childID]; announced && current != parent {
		return fmt.Errorf("acp: child %q belongs to %q and cannot move to %q", childID, current, parent)
	}
	if _, isRoot := c.sessions[childID]; isRoot {
		if _, isChild := c.children[childID]; !isChild {
			return fmt.Errorf("acp: subagent_update names %q, which is a root session", childID)
		}
	}
	return nil
}

// rootOf returns the root session of a child session, announced or
// closed with its root.
func (c *agentConn) rootOf(sessionID acp.SessionID) (acp.SessionID, bool) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	if child := c.children[sessionID]; child != nil && child.root != sessionID {
		return child.root, true
	}
	if rootID, closed := c.closedChildren[sessionID]; closed {
		return rootID, true
	}
	return "", false
}

// child returns a copy of the record of an announced child session.
func (c *agentConn) child(sessionID acp.SessionID) (childRecord, bool) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	record := c.children[sessionID]
	if record == nil {
		return childRecord{}, false
	}
	return *record, true
}

// isChild reports whether sessionID names an announced child session,
// also one of a closed root: the spec does not let the Client name a
// child in session/resume, session/close or session/delete.
func (c *agentConn) isChild(sessionID acp.SessionID) bool {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	_, live := c.children[sessionID]
	_, closed := c.closedChildren[sessionID]
	return live || closed
}

// requireActiveOrChild accepts an active session or an announced child of
// an active root, as tool_call/cancel and terminal/cancel do. Any other
// session gets -32002.
func (c *agentConn) requireActiveOrChild(sessionID acp.SessionID, reply jsonrpc.Reply) bool {
	if _, ok := c.child(sessionID); ok || c.sessionState(sessionID) == sessionActive {
		return true
	}
	_ = acprpc.ReplyWith(reply, nil, acp.SessionNotFoundError(sessionID))
	return false
}

func (c *agentConn) sessionState(sessionID acp.SessionID) sessionState {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	if record := c.sessions[sessionID]; record != nil {
		return record.state
	}
	return 0
}
