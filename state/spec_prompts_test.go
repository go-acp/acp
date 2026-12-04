package state

import (
	"encoding/json/v2"
	"testing"

	"github.com/go-acp/acp"
)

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
	if session.Completions != 1 || session.LastStopReason != acp.StopReasonEndTurn {
		t.Fatalf("completions %d, last %q; a repeated idle with another stop reason is not a new completion", session.Completions, session.LastStopReason)
	}

	session = apply(t, &store,
		`{"sessionUpdate":"state_update","state":"running"}`,
		`{"sessionUpdate":"state_update","state":"idle"}`,
	)
	if session.Completions != 2 || session.LastStopReason != "" {
		t.Fatalf("completions %d, last %q", session.Completions, session.LastStopReason)
	}
}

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

func TestSpecMessageMetaAndChunkMeta(t *testing.T) {
	t.Parallel()
	var store Store
	session := apply(t, &store,
		`{"sessionUpdate":"user_message_chunk","messageId":"u","content":{"type":"text","text":"A"},"_meta":{"chunk":1}}`,
		`{"sessionUpdate":"user_message","messageId":"u","_meta":{"a":1,"b":{"x":1}}}`,
		`{"sessionUpdate":"user_message_chunk","messageId":"u","content":{"type":"text","text":"B"},"_meta":{"chunk":2}}`,
	)
	message := session.UserMessages["u"]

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
	if session.Completions != 1 || session.LastStopReason != acp.StopReasonEndTurn {
		t.Fatalf("idle, custom, idle, idle: completions %d, last stop reason %q; want 1, end_turn", session.Completions, session.LastStopReason)
	}
}

func TestIdleSnapshotStopReason(t *testing.T) {
	t.Parallel()
	var store Store
	store.Apply(sessionID, &acp.IdleStateUpdate{StopReason: acp.StopReasonEndTurn})
	store.Apply(sessionID, &acp.IdleStateUpdate{StopReason: acp.StopReasonEndTurn})
	session := store.Session(sessionID)
	if session.LastStopReason != acp.StopReasonEndTurn || session.Completions != 0 {
		t.Fatalf("idle snapshots: last stop reason %q, completions %d; want end_turn, 0", session.LastStopReason, session.Completions)
	}
	store.Apply(sessionID, &acp.IdleStateUpdate{Background: []acp.BackgroundWork{}})
	if session := store.Session(sessionID); session.LastStopReason != acp.StopReasonEndTurn || session.Completions != 0 {
		t.Fatalf("repeated idle without a reason: last stop reason %q, completions %d; want end_turn, 0", session.LastStopReason, session.Completions)
	}
	store.Apply(sessionID, &acp.RunningStateUpdate{})
	store.Apply(sessionID, &acp.IdleStateUpdate{})
	if session := store.Session(sessionID); session.LastStopReason != "" || session.Completions != 1 {
		t.Fatalf("transition to idle without a reason: last stop reason %q, completions %d; want empty, 1", session.LastStopReason, session.Completions)
	}
	store.Apply(sessionID, &acp.IdleStateUpdate{StopReason: acp.StopReasonMaxTokens})
	if session := store.Session(sessionID); session.LastStopReason != acp.StopReasonMaxTokens || session.Completions != 1 {
		t.Fatalf("idle snapshot after an outcome without a reason: last stop reason %q, completions %d; want max_tokens, 1", session.LastStopReason, session.Completions)
	}
}

func TestIdleAfterUnknownSetsStopReason(t *testing.T) {
	t.Parallel()
	var store Store
	store.Apply(sessionID, &acp.RunningStateUpdate{})
	store.Apply(sessionID, &acp.IdleStateUpdate{StopReason: acp.StopReasonEndTurn})
	store.Apply(sessionID, &acp.RunningStateUpdate{})
	store.Apply(sessionID, &acp.UnknownStateUpdate{})
	store.Apply(sessionID, &acp.IdleStateUpdate{StopReason: acp.StopReasonCancelled})
	if session := store.Session(sessionID); session.LastStopReason != acp.StopReasonCancelled || session.Completions != 1 {
		t.Fatalf("running, idle, running, unknown, idle: last stop reason %q, completions %d; want cancelled, 1", session.LastStopReason, session.Completions)
	}
}

func TestResumeSnapshotSetsStopReason(t *testing.T) {
	t.Parallel()
	var store Store
	store.ObserveResult(acp.MethodSessionNew, &acp.NewSessionRequest{Cwd: "/w"}, &acp.NewSessionResponse{SessionID: sessionID}, nil)
	store.Apply(sessionID, &acp.RunningStateUpdate{})
	store.Apply(sessionID, &acp.IdleStateUpdate{StopReason: acp.StopReasonEndTurn})
	store.Apply(sessionID, &acp.RunningStateUpdate{})
	store.ObserveDisconnect(nil)
	resume := &acp.ResumeSessionRequest{SessionID: sessionID, Cwd: "/w"}
	store.ObserveCall(acp.MethodSessionResume, resume)
	store.Apply(sessionID, &acp.IdleStateUpdate{StopReason: acp.StopReasonError, Error: &acp.Error{Code: acp.ErrorCodeInternalError, Message: "Internal error"}})
	store.ObserveResult(acp.MethodSessionResume, resume, &acp.ResumeSessionResponse{}, nil)
	if session := store.Session(sessionID); session.LastStopReason != acp.StopReasonError || session.Completions != 1 {
		t.Fatalf("root resume snapshot: last stop reason %q, completions %d; want error, 1", session.LastStopReason, session.Completions)
	}

	store.Apply(sessionID, &acp.SubagentUpdate{SessionID: "child", State: acp.PatchValue[acp.StateUpdate](&acp.RunningStateUpdate{})})
	store.Apply("child", &acp.IdleStateUpdate{StopReason: acp.StopReasonEndTurn})
	store.Apply("child", &acp.RunningStateUpdate{})
	resume = &acp.ResumeSessionRequest{SessionID: sessionID, Cwd: "/w"}
	store.ObserveCall(acp.MethodSessionResume, resume)
	store.Apply(sessionID, &acp.SubagentUpdate{SessionID: "child", State: acp.PatchValue[acp.StateUpdate](&acp.IdleStateUpdate{StopReason: acp.StopReasonError})})
	store.ObserveResult(acp.MethodSessionResume, resume, &acp.ResumeSessionResponse{}, nil)
	if child := store.Session("child"); child.LastStopReason != acp.StopReasonError || child.Completions != 1 {
		t.Fatalf("child resume snapshot: last stop reason %q, completions %d; want error, 1", child.LastStopReason, child.Completions)
	}
}
