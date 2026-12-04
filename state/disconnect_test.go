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
