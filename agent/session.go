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

// Lock order: sessionRuntime.mutex, then Conn.mutex, then the
// recorder's lock and the JSON-RPC connection's locks. Waits for writes
// happen after every lock is released.

// sessionRuntime is the part of an Session that the SDK keeps for the
// session's lifetime on the connection: its context, its serve loop, the
// turn that runs in RunTurn, and its background list. Its fields are
// protected by mutex.
type sessionRuntime struct {
	mutex sync.Mutex
	// ctx ends when the session closes or the connection ends.
	ctx    context.Context
	cancel context.CancelFunc
	// serveDone is closed when ServeSession returns; nil when it does not
	// run.
	serveDone chan struct{}
	// turnCancel cancels the turn that runs in RunTurn, if any, and
	// turnDone is closed after that turn queued its final idle state.
	turnCancel context.CancelFunc
	turnDone   chan struct{}
	// cancelledByClient is set when session/cancel or session/close stopped
	// the running turn: it ends with the cancelled stop reason.
	cancelledByClient bool
	// background is the list that every state update carries once it was
	// set.
	background    []acp.BackgroundWork
	backgroundSet bool
	// reported is the last foreground state that the session sent, from
	// RunTurn or from the Agent: SetBackground and SyncState repeat it.
	// reportedOther is that state when it is a custom or future one.
	reported      foregroundState
	reportedOther acp.SessionUpdate
	// Insertions are numbered when they begin. inserts is the number of
	// the last one that began, lastInserted that of the last one that
	// succeeded, cancelledUpTo the last number that a session/cancel
	// covered, and consumedUpTo the last number that a turn took. A turn
	// starts cancelled when the last successful insertion is new and a
	// cancel covered it: the cancel came after its insertion began.
	inserts       uint64
	lastInserted  uint64
	cancelledUpTo uint64
	consumedUpTo  uint64
}

// foregroundState is a foreground state that a session reported. The zero
// value is idle: a session that reported nothing is idle.
type foregroundState uint8

const (
	foregroundIdle foregroundState = iota
	foregroundRunning
	foregroundRequiresAction
	foregroundUnknown
	foregroundOther
)

// resumeOutputKey marks the context of a ResumeSession handler that
// replays history: what it sends is the resume's own output (history,
// replay_complete, current state), not a live update to hold.
type resumeOutputKey struct{}

// isResumeOutput reports whether ctx is the context of a ResumeSession
// handler that replays history.
func isResumeOutput(ctx context.Context) bool {
	marked, _ := ctx.Value(resumeOutputKey{}).(bool)
	return marked
}

// heldUpdate is a live update that waits for the end of a replay.
type heldUpdate struct {
	encoded jsontext.Value
	update  acp.SessionUpdate
}

// Context returns a context that ends when the session closes, is
// deleted, or the connection ends. After the session closed, it returns
// the ended context until a resume serves the session again. A child
// session gets the context of its root session. For a session that the
// SDK does not serve, it ends with the connection.
//
// A delete makes the SDK forget the session. Use the handle that the
// Agent had before the delete: a handle that [Conn.Session] returns
// after the delete is new, and its context ends with the connection.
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

// NextPrompt waits for the session's next prompt, in receive order. It is
// for an Agent served with Serve. It returns an error when
// ctx ends or the session closes.
func (s *agentSession) NextPrompt(ctx context.Context) (*QueuedPrompt, error) {
	if s.conn.server == nil {
		return nil, errors.New("acp: NextPrompt needs an Agent served with Serve")
	}
	return s.conn.queue.Next(ctx, s.id)
}

// TryNextPrompt returns the session's next prompt without waiting. An Agent
// that steers its running turn with new input uses it.
func (s *agentSession) TryNextPrompt() (*QueuedPrompt, bool) {
	if s.conn.server == nil {
		return nil, false
	}
	return s.conn.queue.TryNext(s.id)
}

// sendContext returns the context for the final updates of a turn: it is
// not cancelled with the turn, so that the updates are sent after
// cancellation, but it ends with the connection, so that a Client that
// stopped reading cannot block the Agent's shutdown.
func (s *agentSession) sendContext() context.Context {
	if s.conn.RPC == nil {
		return context.Background()
	}
	return s.conn.RPC.Context()
}

// RunTurn runs foreground work with the state updates the spec requires:
// running before work, and idle after it, with the stop reason that work
// returns (end_turn when it returns ""). The background list set with
// SetBackground is on both.
//
// session/cancel and session/close cancel the context of work. A turn
// stopped that way ends with the cancelled stop reason, whatever work
// returns. A turn whose ctx ends, for example a child turn that its
// parent's cancellation stops, ends with the cancelled stop reason too
// when work returns context.Canceled or nothing.
//
// A session/cancel that arrives after a prompt's insertion began, and
// before the next RunTurn, makes that RunTurn start cancelled: the SDK
// takes the next turn to be the prompt's turn. An Agent that inserts a
// prompt and runs no turn for it should not start a turn of its own
// before the next prompt, or that turn can start cancelled.
//
// A turn whose work returns an error ends with the error stop reason; the
// error is returned too. A stop reason that the pinned schema does not
// define and that does not begin with "_" is sent as it is, because it can
// be a value of a newer schema, and the SDK logs a warning.
//
// Run one turn at a time per session.
func (s *agentSession) RunTurn(ctx context.Context, work func(ctx context.Context) (acp.StopReason, error)) error {
	turnCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	runtime := s.runtime
	runtime.mutex.Lock()
	if runtime.turnCancel != nil {
		runtime.mutex.Unlock()
		return errors.New("acp: a turn is already running in this session")
	}
	// A session/cancel that arrived after the prompt was inserted, and
	// before this turn started, cancels this turn.
	cancelledEarly := runtime.lastInserted > runtime.consumedUpTo && runtime.lastInserted <= runtime.cancelledUpTo
	runtime.consumedUpTo = runtime.lastInserted
	previous := runtime.reported
	runtime.turnCancel, runtime.cancelledByClient, runtime.reported = cancel, cancelledEarly, foregroundRunning
	turnDone := make(chan struct{})
	runtime.turnDone = turnDone
	defer close(turnDone)
	// The state is queued under the runtime lock, so that state snapshots
	// reach the wire in the order of the changes they report.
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
	// The spec requires custom stop reasons to begin with "_". Another
	// value that the pinned schema does not define can be a typo or a
	// value of a newer schema, which the SDK cannot tell apart: it is
	// sent as it is, with a warning (decision D7).
	if workErr == nil && stopReason != "" && !stopReason.Known() && !strings.HasPrefix(string(stopReason), "_") {
		s.conn.Logger.WarnContext(ctx, "acp: the stop reason is not in the pinned schema and does not begin with \"_\"; sending it as it is",
			slog.String("session", string(s.id)), slog.String("stopReason", string(stopReason)))
	}

	runtime.mutex.Lock()
	idle := &acp.IdleStateUpdate{StopReason: stopReason, Background: s.backgroundLocked()}
	// Cancellation by the Client, or by the caller's context (for example
	// a parent's cancel that stops a child's turn), ends with the
	// cancelled stop reason, not with an error.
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
	// Prompts inserted during the turn belong to it.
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

// SetBackground sets the session's background list and sends the current
// state with it, as the spec asks when background work starts or ends. The
// list is on every later state update. An Agent that reports background
// work must report it on every state update, so set it, even to an empty
// list, before the first turn.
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

// SyncState sends the session's current state with the background list:
// the last foreground state that RunTurn or the Agent sent (running,
// requires_action, idle, unknown, or a custom state), and idle when there
// was none. Every resume sends it before its response, with or without
// replay. When Options.Recorder is a CurrentSource, it then sends the
// session's current info and usage from the recorder, in order with live
// updates.
func (s *agentSession) SyncState(ctx context.Context) error {
	runtime := s.runtime
	runtime.mutex.Lock()
	wait, err := s.queueState(s.currentStateLocked(), nil)
	if err == nil {
		var waitCurrent func(context.Context) error
		waitCurrent, err = s.queueCurrent()
		if waitCurrent != nil {
			// The last write is in order after the others.
			wait = waitCurrent
		}
	}
	runtime.mutex.Unlock()
	if err != nil {
		return err
	}
	return waitQueued(ctx, wait)
}

// queueCurrent queues the current values from a CurrentSource recorder. It
// reads them under the connection's lock, which also orders the live
// updates that the recorder sees, so a newer live value is never followed
// by an older one. It returns a nil wait when it queued nothing.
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

// currentStateLocked returns the current state snapshot. The runtime
// mutex must be held.
func (s *agentSession) currentStateLocked() acp.SessionUpdate {
	switch s.runtime.reported {
	case foregroundRunning:
		return &acp.RunningStateUpdate{Background: s.backgroundLocked()}
	case foregroundRequiresAction:
		return &acp.RequiresActionStateUpdate{Background: s.backgroundLocked()}
	case foregroundUnknown:
		return &acp.UnknownStateUpdate{Background: s.backgroundLocked()}
	case foregroundOther:
		// A custom state cannot carry the list: repeat it as it was.
		return s.runtime.reportedOther
	}
	return &acp.IdleStateUpdate{Background: s.backgroundLocked()}
}

// queueState queues a state update. The runtime mutex is held by the
// caller; queueState takes the connection's lock.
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

// backgroundLocked returns a copy of the background list, or nil when it
// was never set. The runtime mutex must be held.
func (s *agentSession) backgroundLocked() []acp.BackgroundWork {
	if !s.runtime.backgroundSet {
		return nil
	}
	return append([]acp.BackgroundWork{}, s.runtime.background...)
}

// cancelTurn cancels the turn that runs in RunTurn, for session/cancel or
// session/close. A prompt whose insertion began before the cancel, and
// whose turn did not start yet, gets a turn that starts cancelled.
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

// cancelTurnAndWait cancels the turn in RunTurn, if any, and waits until
// it queued its final idle state.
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

// beginInsert numbers an insertion before it happens, so that a
// session/cancel that follows it cancels the turn of that prompt.
func (s *agentSession) beginInsert() uint64 {
	runtime := s.runtime
	runtime.mutex.Lock()
	defer runtime.mutex.Unlock()
	runtime.inserts++
	return runtime.inserts
}

// finishInsert records a successful insertion.
func (s *agentSession) finishInsert(number uint64) {
	runtime := s.runtime
	runtime.mutex.Lock()
	defer runtime.mutex.Unlock()
	runtime.lastInserted = max(runtime.lastInserted, number)
}

// updateState sends a state update from the Agent. It is queued under the
// runtime lock, in order with the snapshots of RunTurn, SetBackground and
// SyncState. The state is remembered for SetBackground and SyncState. A
// background list on the update replaces the stored one. When the update
// has no list and one was set, it gets that list.
func (s *agentSession) updateState(ctx context.Context, update acp.SessionUpdate, meta acp.Meta) error {
	runtime := s.runtime
	runtime.mutex.Lock()
	// fill returns the list to send: the update's own list, which is
	// stored, or the stored list.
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

// queueUpdateLocked queues an update for the session. From the receipt of
// a resume with replay until replay_complete, a live update is held and
// sent after replay_complete; the resume's own output (resumeOutput) is
// not held, and while the hold lasts it is history, which is not recorded
// again. The connection's mutex must be held.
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
		// A child announced during a replay takes part in it: its live
		// updates wait for its own replay_complete.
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
			// Written, not held: the child's marker can follow now.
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
		// The replay of this session ended: send what was held.
		s.releaseHoldLocked()
	}
	return wait, nil
}

// holdLocked starts holding live updates until releaseHoldLocked, for the
// time between the receipt of a resume with replay and its
// replay_complete. The connection's mutex must be held.
func (s *agentSession) holdLocked() {
	if !s.holding {
		s.holding = true
		s.released = make(chan struct{})
	}
}

// releaseHoldLocked stops holding live updates and queues the held ones,
// in order. The connection's mutex must be held.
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

// Replay sends retained history for a session/resume with replayFrom:
// each update, then replay_complete. From the receipt of that resume until
// replay_complete, the SDK holds the live updates of the session and of
// its children, and sends them after it, as the spec requires. History
// leaves out state updates, notices, and the past values of usage,
// session info, config options and available commands. Replayed updates
// are not recorded again. Each child session that the history announces,
// once per replay, gets its own
// replay too: its history when Options.Recorder can give it (a
// *state.Store can), then its replay_complete. After Replay, a resume
// sends the current state with SyncState, after updates that announce the
// listed background items, and SyncState also sends the current info and
// usage from a [CurrentSource].
//
// With a *state.Store as Options.Recorder, the history is
// store.History(id).
func (s *agentSession) Replay(ctx context.Context, history []acp.SessionUpdate) error {
	if err := s.replay(ctx, history, map[acp.SessionID]bool{s.id: true}); err != nil {
		return err
	}
	// A child that the Agent announced during the resume, outside the
	// history, also gets its replay_complete, after its announcement.
	return s.conn.markAnnouncedChildren(ctx, s.id)
}

// replay sends one session's replay. visited holds the sessions of this
// replay, so that a history that announces an ancestor does not loop.
func (s *agentSession) replay(ctx context.Context, history []acp.SessionUpdate, visited map[acp.SessionID]bool) error {
	var children []acp.SessionID
	for _, update := range history {
		switch update := update.(type) {
		case acp.StateUpdate, *acp.Notice, *acp.ReplayComplete, *acp.PromptSuggestionsUpdate,
			*acp.UsageUpdate, *acp.SessionInfoUpdate, *acp.ConfigOptionUpdate, *acp.AvailableCommandsUpdate:
			// Past values and live-only updates are not history.
			continue
		case *acp.SubagentUpdate:
			// A stored announcement that the spec forbids, such as one
			// that names an ancestor, is left out of the replay.
			s.conn.mutex.Lock()
			invalid := s.conn.checkChildLocked(s.id, update.SessionID)
			s.conn.mutex.Unlock()
			if invalid != nil {
				s.conn.Logger.WarnContext(ctx, "acp: left an invalid subagent_update out of the replay", slog.String("error", invalid.Error()))
				continue
			}
			// One replay per child, also when history announces it twice.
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
	// Queueing replay_complete releases the held live updates.
	return s.sendReplayed(ctx, &acp.ReplayComplete{})
}

// sendReplayed sends one update of a replay, as the resume's output.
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

// prepareServing installs the runtime of a session that is about to become
// active, and opens its prompt queue, before its setup response is sent:
// a prompt can follow the response at once. It returns the function that
// starts ServeSession, to call after the response, or nil when nothing is
// to start.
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
	runtime.ctx, runtime.cancel, runtime.serveDone = ctx, cancel, done
	runtime.mutex.Unlock()
	c.queue.Reopen(sessionID)
	return func() {
		c.RPC.Go(func() {
			defer close(done)
			if err := server.ServeSession(ctx, session); err != nil && ctx.Err() == nil {
				c.Logger.Warn("acp: ServeSession returned while the session is active", slog.String("session", string(sessionID)), slog.String("error", err.Error()))
			}
		})
	}
}

// stopServing ends a served session for session/close or session/delete:
// it withdraws the held prompts, cancels the running turn and the session
// context, and waits until ServeSession returns, so that the turn's final
// updates are sent before the response.
func (c *agentConn) stopServing(sessionID acp.SessionID) {
	if c.server == nil {
		// A PromptHandler runs its turns itself. Cancel the one in RunTurn
		// and wait for its final idle state, which must come before the
		// close response.
		c.session(sessionID).cancelTurnAndWait()
		return
	}
	c.queue.Close(sessionID)
	session := c.session(sessionID)
	session.cancelTurn()
	runtime := session.runtime
	runtime.mutex.Lock()
	cancel, done := runtime.cancel, runtime.serveDone
	runtime.mutex.Unlock()
	if cancel == nil {
		return
	}
	cancel()
	// ServeSession returns when its context ends. The connection's end
	// cancels it too, so this wait ends.
	<-done
	runtime.mutex.Lock()
	if runtime.serveDone == done {
		// Keep the ended context: Context reports the close.
		runtime.cancel, runtime.serveDone = nil, nil
	}
	runtime.mutex.Unlock()
}
