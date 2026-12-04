package state

import (
	"context"
	"errors"
	"slices"
	"sync"

	"github.com/go-acp/acp"
)

type Store struct {
	DiscardHistoryOnReplay bool

	MaxTerminalOutput int

	MaxNotices int

	mutex    sync.Mutex
	sessions map[acp.SessionID]*Session

	changed chan struct{}

	resumes  map[acp.SessionID]*resumeRequest
	resumeOf map[acp.SessionID]acp.SessionID

	latestResume map[acp.SessionID]any

	parents map[acp.SessionID]acp.SessionID

	opensWith map[acp.SessionID]acp.SessionID
}

type resumeRequest struct {
	request        any
	replay         bool
	discardHistory bool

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
		s.openChildLocked(sessionID, subagent.SessionID)
	case acp.StateUpdate:
		session.apply(update)
		s.syncChildLocked(session)
	default:
		session.apply(update)
	}
	s.notifyLocked()
}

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

func (s *Store) rootLocked(sessionID acp.SessionID) acp.SessionID {
	seen := map[acp.SessionID]bool{sessionID: true}
	for {
		parentID, ok := s.parents[sessionID]
		if !ok || seen[parentID] {
			return sessionID
		}
		seen[parentID] = true
		sessionID = parentID
	}
}

func (s *Store) openChildLocked(parentID, childID acp.SessionID) {
	child := s.sessionLocked(childID)
	child.Parent = parentID
	if child.Lifecycle == LifecycleDeleted {
		return
	}
	rootID := s.rootLocked(childID)
	root := s.sessions[rootID]
	resuming := s.resumes[rootID] != nil
	switch {
	case root != nil && root.Lifecycle == LifecycleOpen && !resuming:
		child.Lifecycle = LifecycleOpen
		delete(s.opensWith, childID)
		return
	case !resuming && root != nil && root.Lifecycle != LifecycleUnknown:
		child.Lifecycle = LifecycleClosed
		return
	}
	if s.opensWith == nil {
		s.opensWith = map[acp.SessionID]acp.SessionID{}
	}
	s.opensWith[childID] = rootID
}

func (s *Store) takeWaitingLocked(rootID acp.SessionID) []acp.SessionID {
	var waiting []acp.SessionID
	for childID, waitsFor := range s.opensWith {
		if waitsFor == rootID {
			delete(s.opensWith, childID)
			waiting = append(waiting, childID)
		}
	}
	return waiting
}

func (s *Store) settleChildrenLocked(rootID acp.SessionID, opened bool) {
	for _, childID := range s.takeWaitingLocked(rootID) {
		child := s.sessions[childID]
		switch {
		case child == nil || child.Lifecycle == LifecycleDeleted:
		case opened:
			child.Lifecycle = LifecycleOpen
		case child.Lifecycle != LifecycleOpen:
			child.Lifecycle = LifecycleClosed
		}
	}
}

func (s *Store) syncChildLocked(session *Session) {
	parentID, ok := s.parents[session.ID]
	if !ok {
		return
	}
	if parent := s.sessions[parentID]; parent != nil {
		if child := parent.Children[session.ID]; child != nil {
			child.State = session.State
			child.StateUnconfirmed = session.StateUnconfirmed
			child.LastKnownState = session.LastKnownState
			child.LastKnownBackground = slices.Clone(session.LastKnownBackground)
		}
	}
}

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

func (s *Store) discardChildStateLocked(sessionID acp.SessionID) {
	for _, child := range s.descendantsLocked(sessionID) {
		child.Capabilities = nil
		session := s.sessionLocked(child.ID)
		session.discardState()
		s.syncChildLocked(session)
	}
}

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

func (s *Store) applyPermissionRequest(request *acp.RequestPermissionRequest) {
	subject, ok := request.Subject.(*acp.ToolCallPermissionSubject)
	if !ok {
		return
	}
	s.Apply(request.SessionID, &subject.ToolCall)
}

func (s *Store) applyNewSession(response *acp.NewSessionResponse) {
	s.applySetup(response.SessionID, response.ConfigOptions, response.AvailableCommands)
}

func (s *Store) applyResumeSession(sessionID acp.SessionID, request any, response *acp.ResumeSessionResponse) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	if s.latestResume[sessionID] != request {
		return
	}
	session := s.sessionLocked(sessionID)
	if s.resumes[sessionID] == nil {
		session.Replay = endReplay(session.Replay, true)
	}
	s.endResumeLocked(sessionID, true)
	s.applySetupLocked(sessionID, response.ConfigOptions, response.AvailableCommands)
}

func (s *Store) applySetConfigOption(sessionID acp.SessionID, response *acp.SetSessionConfigOptionResponse) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	s.sessionLocked(sessionID).ConfigOptions = slices.Clone(response.ConfigOptions)
	s.notifyLocked()
}

func (s *Store) applySetup(sessionID acp.SessionID, options []acp.SessionConfigOption, commands []acp.AvailableCommand) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	s.applySetupLocked(sessionID, options, commands)
}

func (s *Store) applySetupLocked(sessionID acp.SessionID, options []acp.SessionConfigOption, commands []acp.AvailableCommand) {
	session := s.sessionLocked(sessionID)

	session.ConfigOptions = slices.Clone(options)
	session.AvailableCommands = slices.Clone(commands)
	session.Lifecycle = LifecycleOpen
	s.settleChildrenLocked(sessionID, true)
	s.notifyLocked()
}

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
	s.settleChildrenLocked(sessionID, false)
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

type resumeOptions struct {
	Replay bool

	DiscardHistory bool

	Request any
}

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

		session.Cursors = map[acp.CursorID]*Cursor{}
	}
	if s.resumes == nil {
		s.resumes = map[acp.SessionID]*resumeRequest{}
		s.resumeOf = map[acp.SessionID]acp.SessionID{}
		s.latestResume = map[acp.SessionID]any{}
	}
	s.latestResume[sessionID] = options.Request
	s.takeWaitingLocked(sessionID)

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

func (s *Store) failResume(sessionID acp.SessionID, request any) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	if s.latestResume[sessionID] != request {

		return
	}
	session := s.sessionLocked(sessionID)
	if s.resumes[sessionID] == nil {
		session.Replay = endReplay(session.Replay, false)
	}
	s.endResumeLocked(sessionID, false)
	s.discardChildStateLocked(sessionID)
	s.settleChildrenLocked(sessionID, session.Lifecycle == LifecycleOpen)
	s.notifyLocked()
}

func endReplay(current ReplayState, succeeded bool) ReplayState {
	switch current {
	case ReplayInProgress:
		if succeeded {

			return ReplayComplete
		}
		return ReplayTruncated
	case ReplayMarked:
		return ReplayComplete
	}
	return current
}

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
	delete(s.opensWith, sessionID)
	s.takeWaitingLocked(sessionID)
}

func (s *Store) History(sessionID acp.SessionID) []acp.SessionUpdate {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	session := s.sessions[sessionID]
	if session == nil {
		return nil
	}
	return session.History()
}

func (s *Store) Current(sessionID acp.SessionID) []acp.SessionUpdate {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	session := s.sessions[sessionID]
	if session == nil {
		return nil
	}
	return session.Current()
}

func (s *Store) Session(sessionID acp.SessionID) *Session {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	session := s.sessions[sessionID]
	if session == nil {
		return nil
	}
	return session.clone()
}

func (s *Store) Changed() <-chan struct{} {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	return s.changedLocked()
}

func (s *Store) Wait(ctx context.Context, sessionID acp.SessionID, condition func(*Session) bool) (*Session, error) {
	for {
		s.mutex.Lock()
		session := s.sessions[sessionID]
		if session == nil {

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

func (s *Store) ObserveUpdate(notification *acp.UpdateSessionNotification) {
	s.Apply(notification.SessionID, notification.Update)
}

func (s *Store) ObserveRequest(_ string, params any) {
	if request, ok := params.(*acp.RequestPermissionRequest); ok {
		s.applyPermissionRequest(request)
	}
}

func (s *Store) ObserveCall(_ string, params any) {
	if request, ok := params.(*acp.ResumeSessionRequest); ok {
		s.beginResume(request.SessionID, resumeOptions{
			Replay:         request.ReplayFrom != nil,
			DiscardHistory: request.ReplayFrom != nil && s.DiscardHistoryOnReplay,
			Request:        request,
		})
	}
}

func (s *Store) ObserveResult(_ string, params, result any, err error) {
	switch params := params.(type) {
	case *acp.CloseSessionRequest:
		if closeDone(err) {
			s.closeSession(params.SessionID, false)
		}
	case *acp.DeleteSessionRequest:
		if closeDone(err) {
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

func (s *Store) ObserveDisconnect(error) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	for root := range s.resumes {
		s.endResumeLocked(root, false)
	}
	clear(s.opensWith)
	var open []*Session
	for _, session := range s.sessions {
		if session.Lifecycle == LifecycleOpen || session.Lifecycle == LifecycleUnknown {
			open = append(open, session)
		}
	}
	for _, session := range open {
		session.Lifecycle = LifecycleClosed
		session.discardState()
		s.syncChildLocked(session)
		for _, child := range s.descendantsLocked(session.ID) {
			child.Capabilities = nil
			childSession := s.sessionLocked(child.ID)
			childSession.discardState()
			if childSession.Lifecycle != LifecycleDeleted {
				childSession.Lifecycle = LifecycleClosed
			}
			s.syncChildLocked(childSession)
		}
	}
	s.notifyLocked()
}

func closeDone(err error) bool {
	return err == nil || errors.Is(err, acp.ErrorCodeResourceNotFound) || errors.Is(err, acp.ErrInvalidResponse)
}

func (s *Store) isOpen(sessionID acp.SessionID) bool {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	session := s.sessions[sessionID]
	return session != nil && session.Lifecycle == LifecycleOpen
}

func (s *Store) knows(sessionID acp.SessionID) bool {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	return s.sessions[sessionID] != nil
}
