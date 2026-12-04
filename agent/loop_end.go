package agent

import (
	"log/slog"

	"github.com/go-acp/acp"
)

var errLoopEnded = &acp.Error{Code: acp.ErrorCodeInternalError, Message: "Internal error"}

func (c *agentConn) failSession(session *agentSession, err error) {
	attrs := []any{slog.String("session", string(session.id))}
	if err != nil {
		attrs = append(attrs, slog.String("error", err.Error()))
	}
	c.Logger.Error("acp: ServeSession returned while the session is active; its prompts get -32603", attrs...)
	c.queue.fail(session.id)
	session.reportLoopEnd()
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
	wait, err := s.queueState(idle, nil)
	runtime.mutex.Unlock()
	if err == nil {
		err = waitQueued(s.sendContext(), wait)
	}
	if err != nil {
		s.conn.Logger.Warn("acp: could not report idle after ServeSession returned", slog.String("session", string(s.id)), slog.String("error", err.Error()))
	}
}
