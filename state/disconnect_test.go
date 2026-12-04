package state

import (
	"errors"
	"slices"
	"testing"

	"github.com/go-acp/acp"
	"github.com/go-acp/acp/client"
)

var _ client.DisconnectObserver = (*Store)(nil)

func TestStoreObservesDisconnect(t *testing.T) {
	t.Parallel()
	var store Store
	store.ObserveResult(acp.MethodSessionNew, &acp.NewSessionRequest{Cwd: "/w"}, &acp.NewSessionResponse{SessionID: sessionID}, nil)
	store.Apply(sessionID, &acp.RunningStateUpdate{})
	store.Apply(sessionID, &acp.IdleStateUpdate{StopReason: acp.StopReasonEndTurn})
	store.Apply(sessionID, &acp.RunningStateUpdate{Background: []acp.BackgroundWork{&acp.BackgroundToolCall{ToolCallID: "call_1"}}})
	store.Apply(sessionID, &acp.AgentMessageChunk{MessageID: "m1", Content: acp.Text("partial")})
	store.Apply(sessionID, &acp.ToolCallUpdate{ToolCallID: "call_1", Status: acp.PatchValue(acp.ToolCallStatusInProgress)})
	store.Apply(sessionID, &acp.SubagentUpdate{
		SessionID:    "child",
		Capabilities: acp.PatchValue(acp.SubagentSessionCapabilities{Cancel: &acp.SessionCancelCapabilities{}}),
		State:        acp.PatchValue[acp.StateUpdate](&acp.RunningStateUpdate{}),
	})
	resume := &acp.ResumeSessionRequest{SessionID: "s2", Cwd: "/w", ReplayFrom: &acp.ReplayFromStart{}}
	store.ObserveCall(acp.MethodSessionResume, resume)
	store.Apply("other", &acp.RunningStateUpdate{})
	before := store.Session(sessionID)
	changed := store.Changed()

	store.ObserveDisconnect(errors.New("the agent crashed"))

	select {
	case <-changed:
	default:
		t.Fatal("ObserveDisconnect did not close the Changed channel")
	}
	session := store.Session(sessionID)
	if session.Lifecycle != LifecycleClosed {
		t.Errorf("lifecycle: got %v, want closed", session.Lifecycle)
	}
	if got := session.Activity(); got != ActivityUnconfirmed {
		t.Errorf("activity: got %v, want unconfirmed", got)
	}
	if session.BackgroundReported || session.Background != nil {
		t.Errorf("background: got %v (reported %v), want none and not reported", session.Background, session.BackgroundReported)
	}
	if session.Completions != before.Completions || session.LastStopReason != acp.StopReasonEndTurn {
		t.Errorf("outcomes: got %d and %q, want %d and end_turn", session.Completions, session.LastStopReason, before.Completions)
	}
	if !slices.Equal(session.Timeline, before.Timeline) || len(store.History(sessionID)) == 0 {
		t.Errorf("history: got %v, want %v", session.Timeline, before.Timeline)
	}
	if status := session.ToolCalls["call_1"].Status; status != acp.ToolCallStatusInProgress {
		t.Errorf("tool call status: got %q, want in_progress", status)
	}
	child := session.Children["child"]
	if child.Capabilities != nil || child.Activity() != ActivityUnconfirmed {
		t.Errorf("child: capabilities %v and activity %v, want none and unconfirmed", child.Capabilities, child.Activity())
	}
	if childSession := store.Session("child"); childSession.Lifecycle != LifecycleClosed || childSession.Activity() != ActivityUnconfirmed {
		t.Errorf("child session: %v and %v, want closed and unconfirmed", childSession.Lifecycle, childSession.Activity())
	}
	if replay := store.Session("s2").Replay; replay != ReplayTruncated {
		t.Errorf("resume in progress: replay %v, want truncated", replay)
	}
	if other := store.Session("other"); other.Lifecycle != LifecycleClosed || other.Activity() != ActivityUnconfirmed {
		t.Errorf("a session seen only through updates: %v and %v, want closed and unconfirmed", other.Lifecycle, other.Activity())
	}
}

func TestDisconnectKeepsLastKnownState(t *testing.T) {
	t.Parallel()
	var store Store
	store.ObserveResult(acp.MethodSessionNew, &acp.NewSessionRequest{Cwd: "/w"}, &acp.NewSessionResponse{SessionID: sessionID}, nil)
	store.Apply(sessionID, &acp.RunningStateUpdate{})
	store.Apply(sessionID, &acp.IdleStateUpdate{StopReason: acp.StopReasonEndTurn})
	store.Apply(sessionID, &acp.ToolCallUpdate{ToolCallID: "call_1", Status: acp.PatchValue(acp.ToolCallStatusInProgress)})
	store.Apply(sessionID, &acp.SubagentUpdate{SessionID: "child", State: acp.PatchValue[acp.StateUpdate](&acp.RunningStateUpdate{})})
	background := []acp.BackgroundWork{&acp.BackgroundToolCall{ToolCallID: "call_1"}}
	store.Apply(sessionID, &acp.RequiresActionStateUpdate{Background: background})
	before := store.Session(sessionID)

	store.ObserveDisconnect(errors.New("the agent crashed"))

	session := store.Session(sessionID)
	if session.State != nil || session.Activity() != ActivityUnconfirmed || session.IsActive() {
		t.Errorf("state: got %T (activity %v, active %v), want none, unconfirmed, not active", session.State, session.Activity(), session.IsActive())
	}
	if _, ok := session.LastKnownState.(*acp.RequiresActionStateUpdate); !ok {
		t.Errorf("last known state: got %T, want requires_action", session.LastKnownState)
	}
	if len(session.LastKnownBackground) != 1 {
		t.Errorf("last known background: got %v, want call_1", session.LastKnownBackground)
	}
	if session.Completions != before.Completions || !slices.Equal(session.Timeline, before.Timeline) {
		t.Errorf("history: completions %d and timeline %v, want %d and %v", session.Completions, session.Timeline, before.Completions, before.Timeline)
	}
	child := store.Session("child")
	if _, ok := child.LastKnownState.(*acp.RunningStateUpdate); !ok || child.State != nil {
		t.Errorf("child: state %T and last known %T, want none and running", child.State, child.LastKnownState)
	}
	if entry := session.Children["child"]; entry.State != nil || entry.LastKnownState == nil {
		t.Errorf("child entry: state %T and last known %T, want none and running", entry.State, entry.LastKnownState)
	}

	store.ObserveDisconnect(nil)
	if _, ok := store.Session(sessionID).LastKnownState.(*acp.RequiresActionStateUpdate); !ok {
		t.Error("a second disconnect dropped the last known state")
	}

	resume := &acp.ResumeSessionRequest{SessionID: sessionID, Cwd: "/w"}
	store.ObserveCall(acp.MethodSessionResume, resume)
	store.Apply(sessionID, &acp.IdleStateUpdate{StopReason: acp.StopReasonEndTurn, Background: []acp.BackgroundWork{}})
	store.ObserveResult(acp.MethodSessionResume, resume, &acp.ResumeSessionResponse{}, nil)
	session = store.Session(sessionID)
	if session.Completions != before.Completions {
		t.Errorf("resume snapshot: completions %d, want %d", session.Completions, before.Completions)
	}
	if session.LastKnownState != nil || session.LastKnownBackground != nil {
		t.Errorf("resume snapshot: last known %T and %v, want none", session.LastKnownState, session.LastKnownBackground)
	}
}

func TestLastKnownBackgroundIsNotAliased(t *testing.T) {
	t.Parallel()
	var store Store
	store.ObserveResult(acp.MethodSessionNew, &acp.NewSessionRequest{Cwd: "/w"}, &acp.NewSessionResponse{SessionID: sessionID}, nil)
	store.Apply(sessionID, &acp.SubagentUpdate{SessionID: "child"})
	store.Apply("child", &acp.RunningStateUpdate{Background: []acp.BackgroundWork{&acp.BackgroundToolCall{ToolCallID: "call_1"}}})
	store.ObserveDisconnect(nil)

	other := &acp.BackgroundToolCall{ToolCallID: "other"}
	store.Session(sessionID).Children["child"].LastKnownBackground[0] = other
	store.Session("child").LastKnownBackground[0] = other

	for name, background := range map[string][]acp.BackgroundWork{
		"child entry":   store.Session(sessionID).Children["child"].LastKnownBackground,
		"child session": store.Session("child").LastKnownBackground,
	} {
		if len(background) != 1 || background[0].(*acp.BackgroundToolCall).ToolCallID != "call_1" {
			t.Errorf("%s: got %v, want call_1", name, background)
		}
	}
}
