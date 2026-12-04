package agent

import (
	"context"
	"encoding/json/jsontext"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"

	"github.com/go-acp/acp"
	"github.com/go-acp/acp/internal/acprpc"
)

type sessionRuntime struct {
	mutex sync.Mutex

	ctx    context.Context
	cancel context.CancelFunc

	serveDone chan struct{}
	stopping  bool

	turnCancel context.CancelFunc
	turnDone   chan struct{}

	cancelledByClient bool

	background    []acp.BackgroundWork
	backgroundSet bool

	reported      foregroundState
	reportedOther acp.SessionUpdate

	lastStopReason acp.StopReason
	lastError      *acp.Error

	inserts       uint64
	lastInserted  uint64
	cancelledUpTo uint64
	consumedUpTo  uint64
}

type foregroundState uint8

const (
	foregroundIdle foregroundState = iota
	foregroundRunning
	foregroundRequiresAction
	foregroundUnknown
	foregroundOther
)

type resumeOutputKey struct{}

func isResumeOutput(ctx context.Context) bool {
	marked, _ := ctx.Value(resumeOutputKey{}).(bool)
	return marked
}

type heldUpdate struct {
	encoded jsontext.Value
	update  acp.SessionUpdate
}

func (s *agentSession) Context() context.Context {
	s.runtime.mutex.Lock()
	ctx := s.runtime.ctx
	s.runtime.mutex.Unlock()
	if ctx != nil {
		return ctx
	}
	if rootID, ok := s.conn.rootOf(s.id); ok {
		return s.conn.session(rootID).Context()
	}
	if s.conn.RPC == nil {
		return context.Background()
	}
	return s.conn.RPC.Context()
}

func (s *agentSession) NextPrompt(ctx context.Context) (*QueuedPrompt, error) {
	if s.conn.server == nil {
		return nil, errors.New("acp: NextPrompt needs an Agent served with Serve")
	}
	return s.conn.queue.Next(ctx, s.id)
}

func (s *agentSession) TryNextPrompt() (*QueuedPrompt, bool) {
	if s.conn.server == nil {
		return nil, false
	}
	return s.conn.queue.TryNext(s.id)
}

func (s *agentSession) sendContext() context.Context {
	if s.conn.RPC == nil {
		return context.Background()
	}
	return s.conn.RPC.Context()
}

func (s *agentSession) RunTurn(ctx context.Context, work func(ctx context.Context) (acp.StopReason, error)) error {
	turnCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	runtime := s.runtime
	runtime.mutex.Lock()
	if runtime.turnCancel != nil {
		runtime.mutex.Unlock()
		return errors.New("acp: a turn is already running in this session")
	}

	cancelledEarly := runtime.lastInserted > runtime.consumedUpTo && runtime.lastInserted <= runtime.cancelledUpTo
	runtime.consumedUpTo = runtime.lastInserted
	previous := runtime.reported
	runtime.turnCancel, runtime.cancelledByClient, runtime.reported = cancel, cancelledEarly, foregroundRunning
	turnDone := make(chan struct{})
	runtime.turnDone = turnDone
	defer close(turnDone)

	wait, err := s.queueState(&acp.RunningStateUpdate{Background: s.backgroundLocked()}, nil)
	if err != nil {
		runtime.turnCancel, runtime.turnDone, runtime.reported = nil, nil, previous
		runtime.mutex.Unlock()
		return err
	}
	runtime.mutex.Unlock()
	if err := waitQueued(s.sendContext(), wait); err != nil {
		return err
	}

	var stopReason acp.StopReason
	var workErr error
	if !cancelledEarly {
		stopReason, workErr = work(turnCtx)
	}

	if workErr == nil && stopReason != "" && !stopReason.Known() && !strings.HasPrefix(string(stopReason), "_") {
		s.conn.Logger.WarnContext(ctx, "acp: the stop reason is not in the pinned schema and does not begin with \"_\"; sending it as it is",
			slog.String("session", string(s.id)), slog.String("stopReason", string(stopReason)))
	}

	runtime.mutex.Lock()
	idle := &acp.IdleStateUpdate{StopReason: stopReason, Background: s.backgroundLocked()}

	cancelledByCaller := ctx.Err() != nil && (workErr == nil && stopReason == "" || errors.Is(workErr, context.Canceled))
	switch {
	case runtime.cancelledByClient || cancelledByCaller:
		idle.StopReason, idle.Error = acp.StopReasonCancelled, nil
	case workErr != nil:
		idle.StopReason = acp.StopReasonError
		idle.Error = &acp.Error{Code: acp.ErrorCodeInternalError, Message: "Internal error"}
		if acpError, ok := errors.AsType[*acp.Error](workErr); ok {
			idle.Error = acpError
		}
	case idle.StopReason == "":
		idle.StopReason = acp.StopReasonEndTurn
	}
	runtime.turnCancel, runtime.turnDone, runtime.reported = nil, nil, foregroundIdle
	runtime.lastStopReason, runtime.lastError = idle.StopReason, idle.Error

	runtime.consumedUpTo = runtime.lastInserted
	wait, err = s.queueState(idle, nil)
	runtime.mutex.Unlock()
	if err != nil {
		return errors.Join(workErr, err)
	}
	if err := waitQueued(s.sendContext(), wait); err != nil {
		return errors.Join(workErr, err)
	}
	return workErr
}

func (s *agentSession) SetBackground(ctx context.Context, items []acp.BackgroundWork) error {
	runtime := s.runtime
	runtime.mutex.Lock()
	runtime.background = append([]acp.BackgroundWork{}, items...)
	runtime.backgroundSet = true
	wait, err := s.queueState(s.currentStateLocked(), nil)
	runtime.mutex.Unlock()
	if err != nil {
		return err
	}
	return waitQueued(ctx, wait)
}

func (s *agentSession) SyncState(ctx context.Context) error {
	runtime := s.runtime
	runtime.mutex.Lock()
	wait, err := s.queueState(s.currentStateLocked(), nil)
	if err == nil {
		var waitCurrent func(context.Context) error
		waitCurrent, err = s.queueCurrent()
		if waitCurrent != nil {

			wait = waitCurrent
		}
	}
	runtime.mutex.Unlock()
	if err != nil {
		return err
	}
	return waitQueued(ctx, wait)
}

func (s *agentSession) queueCurrent() (func(context.Context) error, error) {
	source, ok := s.conn.options.Recorder.(CurrentSource)
	if !ok {
		return nil, nil
	}
	s.conn.mutex.Lock()
	defer s.conn.mutex.Unlock()
	var wait func(context.Context) error
	for _, update := range source.Current(s.id) {
		encoded, err := acprpc.EncodeValue(&acp.UpdateSessionNotification{SessionID: s.id, Update: update})
		if err != nil {
			return nil, fmt.Errorf("acp: session/update: %w", err)
		}
		if wait, err = s.queueUpdateLocked(encoded, update, false); err != nil {
			return nil, err
		}
	}
	return wait, nil
}

func (s *agentSession) currentStateLocked() acp.SessionUpdate {
	switch s.runtime.reported {
	case foregroundRunning:
		return &acp.RunningStateUpdate{Background: s.backgroundLocked()}
	case foregroundRequiresAction:
		return &acp.RequiresActionStateUpdate{Background: s.backgroundLocked()}
	case foregroundUnknown:
		return &acp.UnknownStateUpdate{Background: s.backgroundLocked()}
	case foregroundOther:

		return s.runtime.reportedOther
	}
	return &acp.IdleStateUpdate{StopReason: s.runtime.lastStopReason, Error: s.runtime.lastError, Background: s.backgroundLocked()}
}

func (s *agentSession) RestoreState(update acp.StateUpdate) error {
	if update == nil {
		return nil
	}
	runtime := s.runtime
	runtime.mutex.Lock()
	defer runtime.mutex.Unlock()
	if runtime.turnCancel != nil {
		return errors.New("acp: RestoreState while a turn runs in this session")
	}
	switch runtime.reported {
	case foregroundRunning, foregroundRequiresAction, foregroundOther:
		return errors.New("acp: RestoreState while the session is active")
	}
	runtime.lastStopReason, runtime.lastError = "", nil
	switch state := update.(type) {
	case *acp.IdleStateUpdate:
		runtime.reported = foregroundIdle
		runtime.lastStopReason, runtime.lastError = state.StopReason, state.Error
	case *acp.RunningStateUpdate:
		runtime.reported = foregroundRunning
	case *acp.RequiresActionStateUpdate:
		runtime.reported = foregroundRequiresAction
	case *acp.UnknownStateUpdate:
		runtime.reported = foregroundUnknown
	case *acp.OtherStateUpdate:
		runtime.reported, runtime.reportedOther = foregroundOther, state
	}
	if background := backgroundOf(update); background != nil {
		runtime.background = append([]acp.BackgroundWork{}, background...)
		runtime.backgroundSet = true
	}
	return nil
}

func backgroundOf(update acp.StateUpdate) []acp.BackgroundWork {
	switch update := update.(type) {
	case *acp.IdleStateUpdate:
		return update.Background
	case *acp.RunningStateUpdate:
		return update.Background
	case *acp.RequiresActionStateUpdate:
		return update.Background
	case *acp.UnknownStateUpdate:
		return update.Background
	}
	return nil
}

func (s *agentSession) queueState(update acp.SessionUpdate, meta acp.Meta) (func(context.Context) error, error) {
	encoded, err := acprpc.EncodeValue(&acp.UpdateSessionNotification{SessionID: s.id, Update: update, Meta: meta})
	if err != nil {
		return nil, fmt.Errorf("acp: session/update: %w", err)
	}
	if s.conn.RPC == nil {
		return nil, acp.ErrNotInitialized
	}
	s.conn.mutex.Lock()
	defer s.conn.mutex.Unlock()
	return s.queueUpdateLocked(encoded, update, false)
}

func (s *agentSession) backgroundLocked() []acp.BackgroundWork {
	if !s.runtime.backgroundSet {
		return nil
	}
	return append([]acp.BackgroundWork{}, s.runtime.background...)
}

func (s *agentSession) cancelTurn() {
	runtime := s.runtime
	runtime.mutex.Lock()
	defer runtime.mutex.Unlock()
	runtime.cancelledUpTo = runtime.inserts
	if runtime.turnCancel != nil {
		runtime.cancelledByClient = true
		runtime.turnCancel()
	}
}

func (s *agentSession) cancelTurnAndWait() {
	s.cancelTurn()
	runtime := s.runtime
	runtime.mutex.Lock()
	done := runtime.turnDone
	runtime.mutex.Unlock()
	if done != nil {
		<-done
	}
}

func (s *agentSession) beginInsert() uint64 {
	runtime := s.runtime
	runtime.mutex.Lock()
	defer runtime.mutex.Unlock()
	runtime.inserts++
	return runtime.inserts
}

func (s *agentSession) finishInsert(number uint64) {
	runtime := s.runtime
	runtime.mutex.Lock()
	defer runtime.mutex.Unlock()
	runtime.lastInserted = max(runtime.lastInserted, number)
}

func (s *agentSession) updateState(ctx context.Context, update acp.SessionUpdate, meta acp.Meta) error {
	runtime := s.runtime
	runtime.mutex.Lock()

	fill := func(background []acp.BackgroundWork) ([]acp.BackgroundWork, bool) {
		if background != nil {
			runtime.background = append([]acp.BackgroundWork{}, background...)
			runtime.backgroundSet = true
			return background, false
		}
		return s.backgroundLocked(), runtime.backgroundSet
	}
	switch state := update.(type) {
	case *acp.RunningStateUpdate:
		runtime.reported = foregroundRunning
		if background, filled := fill(state.Background); filled {
			copied := *state
			copied.Background = background
			update = &copied
		}
	case *acp.RequiresActionStateUpdate:
		runtime.reported = foregroundRequiresAction
		if background, filled := fill(state.Background); filled {
			copied := *state
			copied.Background = background
			update = &copied
		}
	case *acp.IdleStateUpdate:
		runtime.reported = foregroundIdle
		runtime.lastStopReason, runtime.lastError = state.StopReason, state.Error
		if background, filled := fill(state.Background); filled {
			copied := *state
			copied.Background = background
			update = &copied
		}
	case *acp.UnknownStateUpdate:
		runtime.reported = foregroundUnknown
		if background, filled := fill(state.Background); filled {
			copied := *state
			copied.Background = background
			update = &copied
		}
	case *acp.OtherStateUpdate:
		runtime.reported, runtime.reportedOther = foregroundOther, state
	}
	encoded, err := acprpc.EncodeValue(&acp.UpdateSessionNotification{SessionID: s.id, Update: update, Meta: meta})
	if err != nil {
		runtime.mutex.Unlock()
		return fmt.Errorf("acp: session/update: %w", err)
	}
	s.conn.mutex.Lock()
	wait, err := s.queueUpdateLocked(encoded, update, isResumeOutput(ctx))
	s.conn.mutex.Unlock()
	runtime.mutex.Unlock()
	if err != nil {
		return err
	}
	return waitQueued(ctx, wait)
}

func (s *agentSession) queueUpdateLocked(encoded jsontext.Value, update acp.SessionUpdate, resumeOutput bool) (func(context.Context) error, error) {
	conn := s.conn
	if err := conn.canSendLocked(s.id); err != nil {
		return nil, err
	}
	subagent, announces := update.(*acp.SubagentUpdate)
	if announces {
		if err := conn.checkChildLocked(s.id, subagent.SessionID); err != nil {
			return nil, err
		}

		if rootID, member := conn.replayOf[s.id]; member {
			conn.addReplayMemberLocked(rootID, subagent.SessionID)
		}
	}
	if s.holding && !resumeOutput {
		s.held = append(s.held, heldUpdate{encoded: encoded, update: update})
		return func(context.Context) error { return nil }, nil
	}
	wait, err := conn.RPC.NotifyQueued(acp.MethodSessionUpdate, encoded)
	if err != nil {
		return nil, err
	}
	history := s.holding && resumeOutput
	if announces {
		conn.recordChildLocked(s.id, subagent, history)
		if _, member := conn.replayOf[s.id]; member {

			conn.replayAnnounced[subagent.SessionID] = true
		}
	}
	if recorder := conn.options.Recorder; recorder != nil && !history {
		recorder.Apply(s.id, update)
	}
	if _, ok := update.(*acp.ReplayComplete); ok {
		if _, member := conn.replayOf[s.id]; member {
			conn.replayMarked[s.id] = true
		}

		s.releaseHoldLocked()
	}
	return wait, nil
}

func (s *agentSession) holdLocked() {
	if !s.holding {
		s.holding = true
		s.released = make(chan struct{})
	}
}

func (s *agentSession) releaseHoldLocked() {
	if !s.holding {
		return
	}
	s.holding = false
	close(s.released)
	held := s.held
	s.held = nil
	for _, item := range held {
		if _, err := s.queueUpdateLocked(item.encoded, item.update, false); err != nil {
			s.conn.Logger.Warn("acp: dropped a held update", slog.String("session", string(s.id)), slog.String("error", err.Error()))
		}
	}
}

func (s *agentSession) Replay(ctx context.Context, history []acp.SessionUpdate) error {
	if err := s.replay(ctx, history, map[acp.SessionID]bool{s.id: true}); err != nil {
		return err
	}

	return s.conn.markAnnouncedChildren(ctx, s.id)
}

func (s *agentSession) replay(ctx context.Context, history []acp.SessionUpdate, visited map[acp.SessionID]bool) error {
	var children []acp.SessionID
	for _, update := range history {
		switch update := update.(type) {
		case acp.StateUpdate, *acp.Notice, *acp.ReplayComplete, *acp.PromptSuggestionsUpdate,
			*acp.UsageUpdate, *acp.SessionInfoUpdate, *acp.ConfigOptionUpdate, *acp.AvailableCommandsUpdate:

			continue
		case *acp.SubagentUpdate:

			s.conn.mutex.Lock()
			invalid := s.conn.checkChildLocked(s.id, update.SessionID)
			s.conn.mutex.Unlock()
			if invalid != nil {
				s.conn.Logger.WarnContext(ctx, "acp: left an invalid subagent_update out of the replay", slog.String("error", invalid.Error()))
				continue
			}

			if !visited[update.SessionID] {
				visited[update.SessionID] = true
				children = append(children, update.SessionID)
			}
		}
		if err := s.sendReplayed(ctx, update); err != nil {
			return err
		}
	}
	for _, childID := range children {
		var childHistory []acp.SessionUpdate
		if source, ok := s.conn.options.Recorder.(HistorySource); ok {
			childHistory = source.History(childID)
		}
		if err := s.conn.session(childID).replay(ctx, childHistory, visited); err != nil {
			return err
		}
	}

	return s.sendReplayed(ctx, &acp.ReplayComplete{})
}

func (s *agentSession) sendReplayed(ctx context.Context, update acp.SessionUpdate) error {
	encoded, err := acprpc.EncodeValue(&acp.UpdateSessionNotification{SessionID: s.id, Update: update})
	if err != nil {
		return fmt.Errorf("acp: session/update: %w", err)
	}
	if s.conn.RPC == nil {
		return acp.ErrNotInitialized
	}
	s.conn.mutex.Lock()
	wait, err := s.queueUpdateLocked(encoded, update, true)
	s.conn.mutex.Unlock()
	if err != nil {
		return err
	}
	return waitQueued(ctx, wait)
}

func (c *agentConn) prepareServing(sessionID acp.SessionID) func() {
	server := c.server
	if server == nil {
		return nil
	}
	session := c.session(sessionID)
	runtime := session.runtime
	runtime.mutex.Lock()
	if runtime.serveDone != nil {
		runtime.mutex.Unlock()
		return nil
	}
	ctx, cancel := context.WithCancel(c.RPC.Context())
	done := make(chan struct{})
	runtime.ctx, runtime.cancel, runtime.serveDone, runtime.stopping = ctx, cancel, done, false
	runtime.mutex.Unlock()
	c.queue.Reopen(sessionID)
	return func() {
		c.RPC.Go(func() {
			defer close(done)
			err := server.ServeSession(ctx, session)
			if session.loopEndedEarly(ctx) {
				c.failSession(session, err)
			}
		})
	}
}

func (s *agentSession) loopEndedEarly(ctx context.Context) bool {
	s.runtime.mutex.Lock()
	defer s.runtime.mutex.Unlock()
	return !s.runtime.stopping && ctx.Err() == nil
}

func (c *agentConn) stopServing(sessionID acp.SessionID) {
	if c.server == nil {

		c.session(sessionID).cancelTurnAndWait()
		return
	}
	session := c.session(sessionID)
	runtime := session.runtime
	runtime.mutex.Lock()
	runtime.stopping = true
	runtime.mutex.Unlock()
	c.queue.Close(sessionID)
	session.cancelTurn()
	runtime.mutex.Lock()
	cancel, done := runtime.cancel, runtime.serveDone
	runtime.mutex.Unlock()
	if cancel == nil {
		return
	}
	cancel()

	<-done
	runtime.mutex.Lock()
	if runtime.serveDone == done {

		runtime.cancel, runtime.serveDone = nil, nil
	}
	runtime.mutex.Unlock()
}
