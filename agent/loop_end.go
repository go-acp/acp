package agent

import (
	"log/slog"
	"time"

	"github.com/go-acp/acp"
)

const defaultCommittedPromptGrace = 5 * time.Second

var errLoopEnded = &acp.Error{Code: acp.ErrorCodeInternalError, Message: "Internal error"}

func (c *agentConn) failSession(session *agentSession, err error) {
	attrs := []any{slog.String("session", string(session.id))}
	if err != nil {
		attrs = append(attrs, slog.String("error", err.Error()))
	}
	c.Logger.Error("acp: ServeSession returned while the session is active; its prompts get -32603", attrs...)
	c.queue.fail(session.id)
	session.reportLoopEnd()
	c.settleCommitted(session.id, errLoopEnded)
}

func (s *agentSession) reportLoopEnd() {
	runtime := s.runtime
	runtime.mutex.Lock()
	if runtime.reported == foregroundIdle || runtime.turnCancel != nil {
		runtime.mutex.Unlock()
		return
	}
	idle := &acp.IdleStateUpdate{
		StopReason: acp.StopReasonError,
		Error:      &acp.Error{Code: acp.ErrorCodeInternalError, Message: "Internal error"},
		Background: s.backgroundLocked(),
	}
	runtime.reported = foregroundIdle
	runtime.lastStopReason, runtime.lastError = idle.StopReason, idle.Error
	wait, err := s.queueState(idle, nil)
	runtime.mutex.Unlock()
	if err == nil {
		err = waitQueued(s.sendContext(), wait)
	}
	if err != nil {
		s.conn.Logger.Warn("acp: could not report idle after ServeSession returned", slog.String("session", string(s.id)), slog.String("error", err.Error()))
	}
}

func (c *agentConn) settleCommitted(sessionID acp.SessionID, miss error) {
	prompts := c.queue.takeCommitted(sessionID)
	var open []*QueuedPrompt
	for _, prompt := range prompts {
		if !c.settleByKey(sessionID, prompt, miss) {
			open = append(open, prompt)
		}
	}
	if len(open) > 0 {
		c.RPC.Go(func() { c.awaitCommitted(sessionID, open) })
	}
}

func (c *agentConn) settleByKey(sessionID acp.SessionID, prompt *QueuedPrompt, miss error) bool {
	key := prompt.call.request.IdempotencyKey
	lookup := c.queue.LookupKey
	if key == "" || lookup == nil {
		return false
	}
	ctx := c.RPC.Context()
	messageID, found, err := lookup(ctx, sessionID, key)
	if err != nil || found && messageID == "" {
		attrs := []any{slog.String("session", string(sessionID)), slog.String("idempotencyKey", string(key))}
		if err != nil {
			attrs = append(attrs, slog.String("error", err.Error()))
		}
		c.Logger.Warn("acp: the lookup of a committed prompt's key gave no answer; waiting for the Agent", attrs...)
		return false
	}
	if found {
		_ = prompt.Insert(ctx, messageID)
		return true
	}
	_ = prompt.Reject(miss)
	return true
}

func (c *agentConn) awaitCommitted(sessionID acp.SessionID, prompts []*QueuedPrompt) {
	grace := c.options.CommittedPromptGrace
	if grace <= 0 {
		grace = defaultCommittedPromptGrace
	}
	timer := time.NewTimer(grace)
	defer timer.Stop()
	done := c.RPC.Context().Done()
	for index, prompt := range prompts {
		select {
		case <-prompt.settled:
		case <-done:
			return
		case <-timer.C:
			c.endForOpenPrompts(sessionID, prompts[index:])
			return
		}
	}
}

func (c *agentConn) endForOpenPrompts(sessionID acp.SessionID, prompts []*QueuedPrompt) {
	open := false
	for _, prompt := range prompts {
		select {
		case <-prompt.settled:
			continue
		default:
		}
		open = true
		c.Logger.Error("acp: a committed prompt was neither inserted nor rejected in time; ending the connection",
			slog.String("session", string(sessionID)), slog.String("idempotencyKey", string(prompt.call.request.IdempotencyKey)))
	}
	if open {
		_ = c.Close()
	}
}
