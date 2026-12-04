// Package state keeps a Client's projection of ACP sessions: it applies
// session updates to messages, tool calls, terminals, plans, compactions,
// child sessions and the foreground state, as the spec defines.
//
// It is optional and separate from the connection. A Store is a
// client.Observer: the connection shows it every update, request and
// result in receive order.
//
//	store := new(state.Store)
//	conn := client.New(transport, handler, &client.Options{Observer: store})
//	session, _ := conn.NewSession(ctx, request)
//	final, _ := store.Wait(ctx, session.SessionID, func(s *state.Session) bool { return s.Completions > 0 })
//
// The rules it implements, from the prompt lifecycle and extensibility
// pages:
//
//   - Entities are keyed by type and ID. The first update or chunk for an
//     ID creates the entity with its defaults and fixes its position in
//     the timeline.
//   - Upserts patch fields: an omitted field stays, null clears it, a value
//     replaces it. `_meta` is patched one top-level key at a time.
//   - Chunks append to the current content. A plain text chunk (no
//     annotations, no `_meta` on the block) joins the plain text block
//     that earlier chunks built, because adjacent text blocks read as one
//     text. A streamed message keeps one block, and its memory stays near
//     the size of its text.
//   - state_update is a snapshot: a repeated snapshot is not a new
//     completion. A concrete background list replaces the previous one;
//     an omitted one means the background is not reported.
//   - Setup responses and list updates replace configOptions and
//     availableCommands.
//   - Unstable: cursor_update upserts a session cursor, and its first
//     anchor is fixed. A resume with replay discards the cursors, because
//     the replay announces them again. prompt_suggestions_update replaces
//     the list of suggestions, which is not history.
//   - A session/resume discards the capabilities and state of the
//     session's children at any depth. During a resume with replay, each
//     announced child has its own replay, and an announcement before its
//     parent's replay_complete does not set current capabilities or
//     state. A failed resume discards the child state it brought.
//   - A successful session/close or session/delete (or a -32002 answer to
//     one) stops the session's listed background work and ends its
//     children at any depth. See [Store.ObserveResult].
package state

import (
	"context"
	"errors"
	"slices"
	"sync"

	"github.com/go-acp/acp"
)

// Store holds the sessions of one connection. The zero value is ready to
// use. It is safe for concurrent use.
type Store struct {
	// DiscardHistoryOnReplay drops the entities of a session before a
	// session/resume with replay rebuilds them. Replayed IDs are not
	// guaranteed to match the IDs seen live, so a Client that rebuilds its
	// view from a full replay sets it.
	DiscardHistoryOnReplay bool

	// MaxTerminalOutput, when positive, bounds the output that the Store
	// keeps for each terminal: it keeps the last MaxTerminalOutput bytes
	// and counts the others in Terminal.DroppedOutput. The spec lets a
	// Client bound terminal output. A bound also bounds a replay from the
	// Store, which sends the output of a terminal in one message. Set it
	// before the first Apply.
	MaxTerminalOutput int

	// MaxNotices bounds the notices that the Store keeps for each session
	// in Session.Notices. When positive, it keeps the last MaxNotices
	// notices; when negative, it keeps none. Zero keeps all. Notices are
	// not history, so an Agent that uses the Store only as its Recorder
	// sets it to -1. Set it before the first Apply.
	MaxNotices int

	mutex    sync.Mutex
	sessions map[acp.SessionID]*Session
	// changed is closed and replaced on every change.
	changed chan struct{}
	// resumes are the session/resume requests in flight, by the session
	// they name. resumeOf maps each session that takes part in one (the
	// named session and the children announced during it) to that root.
	resumes  map[acp.SessionID]*resumeRequest
	resumeOf map[acp.SessionID]acp.SessionID
	// latestResume is the params of the latest session/resume of each
	// session: the outcome of an earlier one is ignored, also after the
	// latest one ended.
	latestResume map[acp.SessionID]any
	// parents maps each announced child to the session that announced it.
	parents map[acp.SessionID]acp.SessionID
}

// resumeRequest is a session/resume request in flight.
type resumeRequest struct {
	// request identifies the request, so that the late outcome of a
	// request that a later one replaced is ignored.
	request        any
	replay         bool
	discardHistory bool
	// members are the named session and the children announced during
	// the request, in announcement order.
	members []acp.SessionID
}

func (s *Store) sessionLocked(sessionID acp.SessionID) *Session {
	if s.sessions == nil {
		s.sessions = map[acp.SessionID]*Session{}
	}
	session := s.sessions[sessionID]
	if session == nil {
		session = newSession(sessionID)
		s.sessions[sessionID] = session
	}
	session.maxTerminalOutput = s.MaxTerminalOutput
	session.maxNotices = s.MaxNotices
	return session
}

func (s *Store) notifyLocked() {
	if s.changed != nil {
		close(s.changed)
	}
	s.changed = make(chan struct{})
}

func (s *Store) changedLocked() <-chan struct{} {
	if s.changed == nil {
		s.changed = make(chan struct{})
	}
	return s.changed
}

// Apply applies one session update to a session.
func (s *Store) Apply(sessionID acp.SessionID, update acp.SessionUpdate) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	session := s.sessionLocked(sessionID)
	switch subagent := update.(type) {
	case *acp.SubagentUpdate:
		_, known := s.sessions[subagent.SessionID]
		known = known || session.Children[subagent.SessionID] != nil
		subagent = s.resumeSubagentLocked(session, subagent)
		session.apply(subagent)
		if s.parents == nil {
			s.parents = map[acp.SessionID]acp.SessionID{}
		}
		s.parents[subagent.SessionID] = sessionID
		s.applyChildStateLocked(subagent, !known)
	case acp.StateUpdate:
		session.apply(update)
		s.syncChildLocked(session)
	default:
		session.apply(update)
	}
	s.notifyLocked()
}

// applyChildStateLocked applies the state of a subagent_update to the
// child's own Session, which holds the one state of the child. A new child
// announced without a state is unconfirmed until a state arrives.
func (s *Store) applyChildStateLocked(update *acp.SubagentUpdate, isNew bool) {
	child := s.sessionLocked(update.SessionID)
	switch {
	case update.State.IsNull():
		child.discardState()
	case update.State.IsSet():
		state, _ := update.State.Get()
		child.applyMirror(state)
	case isNew:
		child.StateUnconfirmed = true
	}
	s.syncChildLocked(child)
}

// syncChildLocked copies the state of a child session to its entry in the
// parent's Children.
func (s *Store) syncChildLocked(session *Session) {
	parentID, ok := s.parents[session.ID]
	if !ok {
		return
	}
	if parent := s.sessions[parentID]; parent != nil {
		if child := parent.Children[session.ID]; child != nil {
			child.State = session.State
			child.StateUnconfirmed = session.StateUnconfirmed
		}
	}
}

// resumeSubagentLocked applies the resume rules to a subagent_update on
// parent: during a resume with replay, the announced child takes part in
// the replay, and before the parent's replay_complete the update's
// capabilities and state are historical, so they are left out.
func (s *Store) resumeSubagentLocked(parent *Session, update *acp.SubagentUpdate) *acp.SubagentUpdate {
	root, ok := s.resumeOf[parent.ID]
	if !ok {
		return update
	}
	request := s.resumes[root]
	if !request.replay {
		return update
	}
	if _, member := s.resumeOf[update.SessionID]; !member {
		s.resumeOf[update.SessionID] = root
		request.members = append(request.members, update.SessionID)
		child := s.sessionLocked(update.SessionID)
		child.Replay = ReplayInProgress
		if request.discardHistory {
			child.resetEntities()
		}
	}
	if parent.Replay != ReplayInProgress {
		return update
	}
	historical := *update
	historical.Capabilities = acp.Patch[acp.SubagentSessionCapabilities]{}
	historical.State = acp.Patch[acp.StateUpdate]{}
	return &historical
}

// descendantsLocked returns the children of a session at any depth.
func (s *Store) descendantsLocked(sessionID acp.SessionID) []*Child {
	var descendants []*Child
	seen := map[acp.SessionID]bool{sessionID: true}
	pending := []acp.SessionID{sessionID}
	for len(pending) > 0 {
		session := s.sessions[pending[0]]
		pending = pending[1:]
		if session == nil {
			continue
		}
		for childID, child := range session.Children {
			if seen[childID] {
				continue
			}
			seen[childID] = true
			descendants = append(descendants, child)
			pending = append(pending, childID)
		}
	}
	return descendants
}

// discardChildStateLocked discards the capabilities and state of a
// session's children at any depth: the state mirrored on the parent, and
// the state of the child session itself, which becomes unconfirmed.
func (s *Store) discardChildStateLocked(sessionID acp.SessionID) {
	for _, child := range s.descendantsLocked(sessionID) {
		child.Capabilities = nil
		session := s.sessionLocked(child.ID)
		session.discardState()
		s.syncChildLocked(session)
	}
}

// endResumeLocked ends the tracking of a resume and the replay of each
// session that took part in it.
func (s *Store) endResumeLocked(root acp.SessionID, succeeded bool) {
	request := s.resumes[root]
	if request == nil {
		return
	}
	delete(s.resumes, root)
	for _, member := range request.members {
		delete(s.resumeOf, member)
		session := s.sessionLocked(member)
		session.Replay = endReplay(session.Replay, succeeded)
	}
}

// applyPermissionRequest applies the tool call of a permission request
// with a tool_call subject, as the spec says: like a tool_call_update.
func (s *Store) applyPermissionRequest(request *acp.RequestPermissionRequest) {
	subject, ok := request.Subject.(*acp.ToolCallPermissionSubject)
	if !ok {
		return
	}
	s.Apply(request.SessionID, &subject.ToolCall)
}

// applyNewSession applies a session/new response: it replaces the lists the
// Store holds for the session. It does not change the foreground state,
// which an update may already have reported.
func (s *Store) applyNewSession(response *acp.NewSessionResponse) {
	s.applySetup(response.SessionID, response.ConfigOptions, response.AvailableCommands)
}

// applyResumeSession applies a successful session/resume response. request
// is the request's params, as ObserveCall saw them.
func (s *Store) applyResumeSession(sessionID acp.SessionID, request any, response *acp.ResumeSessionResponse) {
	s.mutex.Lock()
	if s.latestResume[sessionID] != request {
		// A later resume replaced this one.
		s.mutex.Unlock()
		return
	}
	session := s.sessionLocked(sessionID)
	if s.resumes[sessionID] == nil {
		session.Replay = endReplay(session.Replay, true)
	}
	s.endResumeLocked(sessionID, true)
	s.mutex.Unlock()
	s.applySetup(sessionID, response.ConfigOptions, response.AvailableCommands)
}

// applySetConfigOption applies a session/set_config_option response.
func (s *Store) applySetConfigOption(sessionID acp.SessionID, response *acp.SetSessionConfigOptionResponse) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	s.sessionLocked(sessionID).ConfigOptions = slices.Clone(response.ConfigOptions)
	s.notifyLocked()
}

func (s *Store) applySetup(sessionID acp.SessionID, options []acp.SessionConfigOption, commands []acp.AvailableCommand) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	session := s.sessionLocked(sessionID)
	// The response replaces the lists, including lists from updates that
	// arrived before it. Omitted means none.
	// Copies: the caller of the request gets the same lists.
	session.ConfigOptions = slices.Clone(options)
	session.AvailableCommands = slices.Clone(commands)
	session.Lifecycle = LifecycleOpen
	s.notifyLocked()
}

// closeSession applies a successful session/close or session/delete.
//
// The session's listed background work stops: see [Session.stopBackground].
// The Store then records an empty background list, because closing stops
// all of it. The foreground state stays: the Agent reports the idle of
// cancelled foreground work before it answers.
//
// The Client can no longer name the session's children at any depth, so
// their capabilities are discarded. Their work stopped, but the Agent need
// not send a final update for them: the listed background work of each
// child session stops as above, and its state becomes unconfirmed, as
// after a resume. History stays.
//
// The session's Lifecycle becomes closed, or deleted for a delete. Its
// descendants become closed. A deleted session stays deleted.
func (s *Store) closeSession(sessionID acp.SessionID, deleted bool) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	session := s.sessions[sessionID]
	if session == nil {
		return
	}
	switch {
	case deleted:
		session.Lifecycle = LifecycleDeleted
	case session.Lifecycle != LifecycleDeleted:
		session.Lifecycle = LifecycleClosed
	}
	session.stopBackground()
	session.Background = []acp.BackgroundWork{}
	session.BackgroundReported = true
	for _, child := range s.descendantsLocked(sessionID) {
		child.Capabilities = nil
		childSession := s.sessionLocked(child.ID)
		childSession.stopBackground()
		childSession.discardState()
		if childSession.Lifecycle != LifecycleDeleted {
			childSession.Lifecycle = LifecycleClosed
		}
		s.syncChildLocked(childSession)
	}
	s.notifyLocked()
}

// resumeOptions configures beginResume.
type resumeOptions struct {
	// Replay is set when the request has a replayFrom cursor.
	Replay bool
	// DiscardHistory drops the entities the Store holds before a replay
	// rebuilds them, for the session and for each child the replay
	// announces.
	DiscardHistory bool
	// Request identifies the request: its params as ObserveCall saw them.
	Request any
}

// beginResume prepares a session for session/resume. Call it before the
// request is sent. It discards the state and capabilities of the session's
// children at any depth, as the spec requires, and marks the start of a
// replay. Until the response, the children that the Agent announces take
// part in the replay, each with its own replay_complete.
func (s *Store) beginResume(sessionID acp.SessionID, options resumeOptions) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	session := s.sessionLocked(sessionID)
	s.discardChildStateLocked(sessionID)
	if options.DiscardHistory {
		session.resetEntities()
	}
	if options.Replay {
		session.Replay = ReplayInProgress
		// A full replay announces the cursors again.
		session.Cursors = map[acp.CursorID]*Cursor{}
	}
	if s.resumes == nil {
		s.resumes = map[acp.SessionID]*resumeRequest{}
		s.resumeOf = map[acp.SessionID]acp.SessionID{}
		s.latestResume = map[acp.SessionID]any{}
	}
	s.latestResume[sessionID] = options.Request
	// A second resume of the same session replaces the first one.
	if s.resumes[sessionID] != nil {
		s.endResumeLocked(sessionID, false)
		if options.Replay {
			session.Replay = ReplayInProgress
		}
	}
	s.resumes[sessionID] = &resumeRequest{
		request:        options.Request,
		replay:         options.Replay,
		discardHistory: options.DiscardHistory,
		members:        []acp.SessionID{sessionID},
	}
	s.resumeOf[sessionID] = sessionID
	s.notifyLocked()
}

// failResume records that a session/resume failed or the connection ended
// before its response. A replay without replay_complete is truncated, and
// the child state and capabilities received during the request are
// discarded, as the spec requires.
func (s *Store) failResume(sessionID acp.SessionID, request any) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	if s.latestResume[sessionID] != request {
		// A later resume replaced this one.
		return
	}
	session := s.sessionLocked(sessionID)
	if s.resumes[sessionID] == nil {
		session.Replay = endReplay(session.Replay, false)
	}
	s.endResumeLocked(sessionID, false)
	s.discardChildStateLocked(sessionID)
	s.notifyLocked()
}

func endReplay(current ReplayState, succeeded bool) ReplayState {
	switch current {
	case ReplayInProgress:
		if succeeded {
			// A success without replay_complete is a protocol violation, but
			// the response still confirms the replay finished.
			return ReplayComplete
		}
		return ReplayTruncated
	case ReplayMarked:
		return ReplayComplete
	}
	return current
}

// Forget drops a session and its children at any depth from the Store,
// with their state and history. The Store keeps a session after
// session/close and session/delete; a Client or Agent calls Forget when
// it no longer needs that history, for example after a delete. A later
// update or Wait for the session starts again from an empty state.
func (s *Store) Forget(sessionID acp.SessionID) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	for _, child := range s.descendantsLocked(sessionID) {
		s.forgetLocked(child.ID)
	}
	s.forgetLocked(sessionID)
	s.notifyLocked()
}

func (s *Store) forgetLocked(sessionID acp.SessionID) {
	// A forgotten child stays the child of a parent that still lists it.
	for childID, parentID := range s.parents {
		if parentID == sessionID {
			delete(s.parents, childID)
		}
	}
	if parent := s.sessions[s.parents[sessionID]]; parent == nil || parent.Children[sessionID] == nil {
		delete(s.parents, sessionID)
	}
	delete(s.sessions, sessionID)
	delete(s.resumes, sessionID)
	delete(s.resumeOf, sessionID)
	delete(s.latestResume, sessionID)
}

// History returns the retained history of a session, as
// [Session.History] does, or nil when the Store has seen nothing for it.
// It makes a Store an agent.HistorySource for agent.Session.Replay.
func (s *Store) History(sessionID acp.SessionID) []acp.SessionUpdate {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	session := s.sessions[sessionID]
	if session == nil {
		return nil
	}
	return session.History()
}

// Current returns the session's current values as [Session.Current]
// does, or nil when the Store has seen nothing for it. It makes a Store an
// agent.CurrentSource, so that agent.Session.SyncState sends them.
func (s *Store) Current(sessionID acp.SessionID) []acp.SessionUpdate {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	session := s.sessions[sessionID]
	if session == nil {
		return nil
	}
	return session.Current()
}

// Session returns a snapshot of the session's state, or nil when the Store
// has seen nothing for it. The Store does not change the snapshot later,
// but the snapshot shares content, raw JSON and pointers with the Store:
// treat it as read-only. Each call copies the maps of the session, so its
// cost grows with the number of entities, not with their size.
func (s *Store) Session(sessionID acp.SessionID) *Session {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	session := s.sessions[sessionID]
	if session == nil {
		return nil
	}
	return session.clone()
}

// Changed returns a channel that is closed at the next change of the
// Store, for any session. A change is an update, a permission request's
// tool call, or the outcome of a call that changes a session (session/new,
// session/resume, session/set_config_option, session/close,
// session/delete), also one that no caller waits for. Several changes can
// close the same channel.
//
// To follow the Store, get the channel, read the state, then wait for the
// channel, and repeat. A change between the read and the wait closes the
// channel, so none is missed.
func (s *Store) Changed() <-chan struct{} {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	return s.changedLocked()
}

// Wait waits until condition returns true for the session's state, and
// returns that state. condition runs with the Store locked and must not
// block or call the Store.
func (s *Store) Wait(ctx context.Context, sessionID acp.SessionID, condition func(*Session) bool) (*Session, error) {
	for {
		s.mutex.Lock()
		session := s.sessions[sessionID]
		if session == nil {
			// An unknown session is tested as empty, but the Store does not
			// keep it: Session still returns nil for it.
			session = newSession(sessionID)
		}
		if condition(session) {
			result := session.clone()
			s.mutex.Unlock()
			return result, nil
		}
		changed := s.changedLocked()
		s.mutex.Unlock()
		select {
		case <-changed:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

// ObserveUpdate implements client.Observer.
func (s *Store) ObserveUpdate(notification *acp.UpdateSessionNotification) {
	s.Apply(notification.SessionID, notification.Update)
}

// ObserveRequest implements client.Observer: it applies a permission
// request's tool call in order with the updates around it.
func (s *Store) ObserveRequest(_ string, params any) {
	if request, ok := params.(*acp.RequestPermissionRequest); ok {
		s.applyPermissionRequest(request)
	}
}

// ObserveCall implements client.Observer: before a session/resume is
// sent, it discards the children's state, as the spec requires, and marks
// the start of a replay.
func (s *Store) ObserveCall(_ string, params any) {
	if request, ok := params.(*acp.ResumeSessionRequest); ok {
		s.beginResume(request.SessionID, resumeOptions{
			Replay:         request.ReplayFrom != nil,
			DiscardHistory: request.ReplayFrom != nil && s.DiscardHistoryOnReplay,
			Request:        request,
		})
	}
}

// ObserveResult implements client.Observer: setup and set_config_option
// responses replace the lists the Store holds, and the outcome of a resume
// tells whether its replay was complete.
//
// A successful session/close stops the session's listed background work
// and ends its children, and the session's Lifecycle becomes closed. A
// -32002 answer counts as success, as the spec says. A failed close changes nothing: the session
// stays active.
//
// A successful session/delete does the same, because the Agent closes an
// active session before it deletes it. The Store keeps the deleted
// session's state and history, as it does for a closed session, so that
// the Client can still show what it held.
//
// Unstable: a successful session/archive of an open session closes it as
// session/close does. A session/fork response opens the new session as a
// session/new response does. A session/set_title response sets the title
// of a session the Store holds.
func (s *Store) ObserveResult(_ string, params, result any, err error) {
	switch params := params.(type) {
	case *acp.CloseSessionRequest:
		if err == nil || errors.Is(err, acp.ErrorCodeResourceNotFound) {
			s.closeSession(params.SessionID, false)
		}
	case *acp.DeleteSessionRequest:
		if err == nil || errors.Is(err, acp.ErrorCodeResourceNotFound) {
			s.closeSession(params.SessionID, true)
		}
	case *acp.NewSessionRequest:
		if response, ok := result.(*acp.NewSessionResponse); ok && err == nil {
			s.applyNewSession(response)
		}
	case *acp.ResumeSessionRequest:
		if response, ok := result.(*acp.ResumeSessionResponse); ok && err == nil {
			s.applyResumeSession(params.SessionID, params, response)
			return
		}
		s.failResume(params.SessionID, params)
	case *acp.SetSessionConfigOptionRequest:
		if response, ok := result.(*acp.SetSessionConfigOptionResponse); ok && err == nil {
			s.applySetConfigOption(params.SessionID, response)
		}
	case *acp.ForkSessionRequest:
		if response, ok := result.(*acp.ForkSessionResponse); ok && err == nil {
			s.applySetup(response.SessionID, response.ConfigOptions, response.AvailableCommands)
		}
	case *acp.ArchiveSessionRequest:
		if err == nil && s.isOpen(params.SessionID) {
			s.closeSession(params.SessionID, false)
		}
	case *acp.SetSessionTitleRequest:
		if response, ok := result.(*acp.SetSessionTitleResponse); ok && err == nil && s.knows(params.SessionID) {
			s.Apply(params.SessionID, &acp.SessionInfoUpdate{Title: acp.PatchValue(response.Title)})
		}
	}
}

// isOpen reports whether the Store holds the session as open.
func (s *Store) isOpen(sessionID acp.SessionID) bool {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	session := s.sessions[sessionID]
	return session != nil && session.Lifecycle == LifecycleOpen
}

// knows reports whether the Store holds the session.
func (s *Store) knows(sessionID acp.SessionID) bool {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	return s.sessions[sessionID] != nil
}
