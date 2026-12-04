package state

import (
	"testing"

	"github.com/go-acp/acp"
)

func TestCursors(t *testing.T) {
	t.Parallel()
	var store Store
	fork := acp.CursorCapabilities{Fork: &acp.CursorForkCapabilities{}}
	store.Apply("s", &acp.UserMessage{MessageID: "u1", Content: acp.PatchValue([]acp.ContentBlock{acp.Text("hi")})})
	store.Apply("s", &acp.CursorUpdate{
		CursorID:     "c1",
		Anchor:       acp.PatchValue[acp.CursorAnchor](&acp.CursorUserMessageAnchor{MessageID: "u1", Position: acp.CursorAnchorPositionBefore}),
		Capabilities: acp.PatchValue(fork),
	})
	store.Apply("s", &acp.AgentMessage{MessageID: "a1", Content: acp.PatchValue([]acp.ContentBlock{acp.Text("hello")})})
	// A later anchor does not move the cursor.
	store.Apply("s", &acp.CursorUpdate{CursorID: "c1", Anchor: acp.PatchValue[acp.CursorAnchor](&acp.CursorAgentMessageAnchor{MessageID: "a1"})})
	// A cursor that no method accepts, and one on an unknown entity, are
	// not replayed.
	store.Apply("s", &acp.CursorUpdate{CursorID: "c2", Anchor: acp.PatchValue[acp.CursorAnchor](&acp.CursorAgentMessageAnchor{MessageID: "a1", Position: acp.CursorAnchorPositionAfter})})
	store.Apply("s", &acp.CursorUpdate{CursorID: "c3", Anchor: acp.PatchValue[acp.CursorAnchor](&acp.CursorToolCallAnchor{ToolCallID: "gone"}), Capabilities: acp.PatchValue(fork)})

	session := store.Session("s")
	ref, position, ok := session.Cursors["c1"].Entity()
	if !ok || ref != (EntityRef{Kind: KindUserMessage, ID: "u1"}) || position != acp.CursorAnchorPositionBefore {
		t.Errorf("c1 at %v %q %v; want before u1", ref, position, ok)
	}
	history := store.History("s")
	if len(history) != 3 {
		t.Fatalf("history %d updates, want the user message, c1, the agent message", len(history))
	}
	cursor, ok := history[1].(*acp.CursorUpdate)
	if !ok || cursor.CursorID != "c1" || !cursor.Anchor.IsSet() || !cursor.Capabilities.IsSet() {
		t.Errorf("history[1] = %+v, want c1 with its anchor and capabilities", history[1])
	}

	// A full replay discards the cursors.
	store.beginResume("s", resumeOptions{Replay: true})
	if got := len(store.Session("s").Cursors); got != 0 {
		t.Errorf("%d cursors after the start of a replay, want 0", got)
	}
}

func TestPromptSuggestions(t *testing.T) {
	t.Parallel()
	var store Store
	suggestions := []acp.PromptSuggestion{{Prompt: []acp.ContentBlock{acp.Text("run the tests")}}}
	store.Apply("s", &acp.PromptSuggestionsUpdate{Suggestions: suggestions})
	suggestions[0].Prompt = nil
	session := store.Session("s")
	if len(session.PromptSuggestions) != 1 || len(session.PromptSuggestions[0].Prompt) != 1 {
		t.Fatalf("suggestions %+v", session.PromptSuggestions)
	}
	store.Apply("s", &acp.PromptSuggestionsUpdate{Suggestions: []acp.PromptSuggestion{}})
	if got := store.Session("s").PromptSuggestions; len(got) != 0 {
		t.Errorf("suggestions %+v after an empty update", got)
	}
	if got := len(store.History("s")); got != 0 {
		t.Errorf("history has %d updates, want none", got)
	}
}

func TestUnstableSessionResults(t *testing.T) {
	t.Parallel()
	var store Store
	store.ObserveResult(acp.MethodSessionNew, &acp.NewSessionRequest{Cwd: "/w"}, &acp.NewSessionResponse{SessionID: "s"}, nil)
	store.ObserveResult(acp.MethodSessionSetTitle, &acp.SetSessionTitleRequest{SessionID: "s", Title: "Fix tests"}, &acp.SetSessionTitleResponse{Title: "Fix tests"}, nil)
	if got := store.Session("s").Title; got != "Fix tests" {
		t.Errorf("title %q after set_title", got)
	}
	// A title for a session the Store does not hold creates nothing.
	store.ObserveResult(acp.MethodSessionSetTitle, &acp.SetSessionTitleRequest{SessionID: "other", Title: "x"}, &acp.SetSessionTitleResponse{Title: "x"}, nil)
	if store.Session("other") != nil {
		t.Error("set_title created a session")
	}
	store.ObserveResult(acp.MethodSessionArchive, &acp.ArchiveSessionRequest{SessionID: "s"}, &acp.ArchiveSessionResponse{}, nil)
	if got := store.Session("s").Lifecycle; got != LifecycleClosed {
		t.Errorf("lifecycle %v after archive, want closed", got)
	}
	store.ObserveResult(acp.MethodSessionFork, &acp.ForkSessionRequest{SessionID: "s", Cwd: "/w"}, &acp.ForkSessionResponse{SessionID: "f"}, nil)
	if got := store.Session("f"); got == nil || got.Lifecycle != LifecycleOpen {
		t.Errorf("forked session %+v, want open", got)
	}
}
