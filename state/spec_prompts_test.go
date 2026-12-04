package state

// Edge cases of the prompt lifecycle page for the Client's projection.
// Tests marked "Regression" cover a gap that
// the spec review of 2026-12-02 found and fixed, and quote the rule.

import (
	"encoding/json/v2"
	"testing"

	"github.com/go-acp/acp"
)

// Regression (spec review 2026-12-02). Before the fix: a state that the Store does not recognize, between running and
// idle, makes the Store lose the end of the work: the idle that follows is
// not counted as a completion, and IsActive is false during the custom
// state although the spec says to show it as busy. Store.Wait on
// Completions then never returns.
//
// prompt-lifecycle.mdx: "A Client that receives a state it doesn't
// recognize MUST NOT treat it as idle or present the previous state as
// confirmed, and shows a generic busy state until a known state arrives."
// "When foreground work ends, the Agent MUST report idle".
func TestSpecCustomStateThenIdleIsCompletion(t *testing.T) {
	t.Parallel()
	var store Store
	session := apply(t, &store,
		`{"sessionUpdate":"state_update","state":"running"}`,
		`{"sessionUpdate":"state_update","state":"_com.example/paused"}`,
	)
	if session.IsQuiet() {
		t.Fatal("a custom state is quiet")
	}
	session = apply(t, &store, `{"sessionUpdate":"state_update","state":"idle","stopReason":"end_turn"}`)
	if session.Completions != 1 || session.LastStopReason != acp.StopReasonEndTurn {
		t.Fatalf("running, custom, idle: completions %d, last stop reason %q; want 1, end_turn", session.Completions, session.LastStopReason)
	}
}

// TestSpecUnknownStateRestoreIsNotCompletion: unknown stops presenting
// running as live, and a later idle restores a known state without a
// completion.
//
// prompt-lifecycle.mdx: "Clients MUST stop presenting a prior running or
// requires_action as confirmed live activity" and "A later current-state
// snapshot restores a known state without implying that work started or
// ended while it was unobservable."
func TestSpecUnknownStateRestoreIsNotCompletion(t *testing.T) {
	t.Parallel()
	var store Store
	session := apply(t, &store,
		`{"sessionUpdate":"state_update","state":"running","background":[]}`,
		`{"sessionUpdate":"state_update","state":"unknown","background":[]}`,
	)
	if session.IsActive() || session.IsQuiet() {
		t.Fatalf("unknown: active %v, quiet %v; want neither", session.IsActive(), session.IsQuiet())
	}
	if !session.BackgroundReported {
		t.Fatal("the unknown state's background list was not applied")
	}
	session = apply(t, &store, `{"sessionUpdate":"state_update","state":"idle","stopReason":"end_turn","background":[]}`)
	if session.Completions != 0 || !session.IsQuiet() {
		t.Fatalf("unknown then idle: completions %d, quiet %v", session.Completions, session.IsQuiet())
	}
}

// TestSpecBlockedWorkCompletions: requires_action is active; work that
// starts blocked and ends counts once; a repeated running is one interval.
//
// prompt-lifecycle.mdx, lifecycle examples: "Foreground work starts
// blocked: requires_action -> running when progress resumes -> idle when
// work ends." "Repeated snapshot: running, running or idle, idle has one
// logical state".
func TestSpecBlockedWorkCompletions(t *testing.T) {
	t.Parallel()
	var store Store
	session := apply(t, &store, `{"sessionUpdate":"state_update","state":"requires_action"}`)
	if !session.IsActive() {
		t.Fatal("requires_action is not active")
	}
	session = apply(t, &store,
		`{"sessionUpdate":"state_update","state":"running"}`,
		`{"sessionUpdate":"state_update","state":"running"}`,
		`{"sessionUpdate":"state_update","state":"idle","stopReason":"cancelled"}`,
		`{"sessionUpdate":"state_update","state":"idle","stopReason":"end_turn"}`,
	)
	if session.Completions != 1 || session.LastStopReason != acp.StopReasonCancelled {
		t.Fatalf("completions %d, last %q; a repeated idle with another stop reason is not a new completion", session.Completions, session.LastStopReason)
	}
	// An idle without a stop reason still ends the work.
	session = apply(t, &store,
		`{"sessionUpdate":"state_update","state":"running"}`,
		`{"sessionUpdate":"state_update","state":"idle"}`,
	)
	if session.Completions != 2 || session.LastStopReason != "" {
		t.Fatalf("completions %d, last %q", session.Completions, session.LastStopReason)
	}
}

// TestSpecBackgroundUnknownItemsCount: an item of an unknown type keeps the
// list non-empty, and a later omitted list is not reported.
//
// prompt-lifecycle.mdx: "An item with an unknown type does not invalidate
// the list. It still means background work is running." "If a later
// snapshot omits it, the Client treats background work as unknown".
func TestSpecBackgroundUnknownItemsCount(t *testing.T) {
	t.Parallel()
	var store Store
	session := apply(t, &store, `{"sessionUpdate":"state_update","state":"idle","background":[{"type":"_com.example/cron","id":"c1"}]}`)
	if !session.BackgroundReported || len(session.Background) != 1 || session.IsQuiet() {
		t.Fatalf("reported %v, items %d, quiet %v", session.BackgroundReported, len(session.Background), session.IsQuiet())
	}
	if _, ok := session.Background[0].(*acp.OtherBackgroundWork); !ok {
		t.Fatalf("item %T", session.Background[0])
	}
	session = apply(t, &store, `{"sessionUpdate":"state_update","state":"idle","background":null}`)
	if session.BackgroundReported || session.IsQuiet() {
		t.Fatal("background null means not reported")
	}
}

// TestSpecMessageMetaAndChunkMeta: a message update's _meta patches by
// top-level key, also when it replaces content; a chunk's _meta is scoped
// to the chunk; user messages follow the same rules as Agent messages.
//
// prompt-lifecycle.mdx: "A message update's top-level _meta patches the
// message's stored metadata by top-level key, even when the same update
// replaces content [...]. A chunk's _meta, when present, is chunk-scoped."
func TestSpecMessageMetaAndChunkMeta(t *testing.T) {
	t.Parallel()
	var store Store
	session := apply(t, &store,
		`{"sessionUpdate":"user_message_chunk","messageId":"u","content":{"type":"text","text":"A"},"_meta":{"chunk":1}}`,
		`{"sessionUpdate":"user_message","messageId":"u","_meta":{"a":1,"b":{"x":1}}}`,
		`{"sessionUpdate":"user_message_chunk","messageId":"u","content":{"type":"text","text":"B"},"_meta":{"chunk":2}}`,
	)
	message := session.UserMessages["u"]
	// The chunk metadata is on the update, not the blocks, so the text
	// joins.
	if got := texts(message.Content); got != "AB" {
		t.Fatalf("content %q", got)
	}
	if got := metaJSON(t, message.Meta); got != `{"a":1,"b":{"x":1}}` {
		t.Fatalf("meta %s: chunk metadata patched the message", got)
	}
	session = apply(t, &store, `{"sessionUpdate":"user_message","messageId":"u","content":[{"type":"text","text":"C"}],"_meta":{"a":null,"b":{"y":2}}}`)
	message = session.UserMessages["u"]
	if got := texts(message.Content); got != "C" {
		t.Fatalf("content %q", got)
	}
	if got := metaJSON(t, message.Meta); got != `{"b":{"y":2}}` {
		t.Fatalf("meta %s", got)
	}
	// session_message: participants and content follow the patch rules.
	session = apply(t, &store,
		`{"sessionUpdate":"session_message_chunk","messageId":"s","content":{"type":"text","text":"x"}}`,
		`{"sessionUpdate":"session_message","messageId":"s","senderSessionId":"parent","recipientSessionId":"child"}`,
		`{"sessionUpdate":"session_message","messageId":"s","recipientSessionId":null,"content":[]}`,
	)
	sessionMessage := session.SessionMessages["s"]
	if sessionMessage.SenderSessionID != "parent" || sessionMessage.RecipientSessionID != "" || len(sessionMessage.Content) != 0 {
		t.Fatalf("%+v", sessionMessage)
	}
}

func metaJSON(t *testing.T, meta acp.Meta) string {
	t.Helper()
	encoded, err := json.Marshal(meta, json.Deterministic(true))
	if err != nil {
		t.Fatal(err)
	}
	return string(encoded)
}

// TestCustomStateIsBusy: a custom state is active, and an idle after it is
// a completion also when no running came before it. The unknown state is
// different: see TestSpecUnknownStateRestoreIsNotCompletion.
//
// prompt-lifecycle.mdx: "A Client that receives a state it doesn't
// recognize MUST NOT treat it as idle [...] and shows a generic busy state
// until a known state arrives."
func TestCustomStateIsBusy(t *testing.T) {
	t.Parallel()
	var store Store
	session := apply(t, &store,
		`{"sessionUpdate":"state_update","state":"idle","stopReason":"end_turn"}`,
		`{"sessionUpdate":"state_update","state":"_com.example/paused"}`,
	)
	if !session.IsActive() {
		t.Fatal("a custom state is not active")
	}
	session = apply(t, &store,
		`{"sessionUpdate":"state_update","state":"idle","stopReason":"cancelled"}`,
		`{"sessionUpdate":"state_update","state":"idle","stopReason":"end_turn"}`,
	)
	if session.Completions != 1 || session.LastStopReason != acp.StopReasonCancelled {
		t.Fatalf("idle, custom, idle, idle: completions %d, last stop reason %q; want 1, cancelled", session.Completions, session.LastStopReason)
	}
}
