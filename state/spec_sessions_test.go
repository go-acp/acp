package state

import (
	"strings"
	"testing"

	"github.com/go-acp/acp"
)

func TestSpecCloseEndsChildCapabilities(t *testing.T) {
	t.Parallel()
	var store Store
	apply(t, &store, `{"sessionUpdate":"subagent_update","sessionId":"child","capabilities":{"cancel":{}}}`)
	request := &acp.CloseSessionRequest{SessionID: sessionID}
	store.ObserveCall(acp.MethodSessionClose, request)
	store.ObserveResult(acp.MethodSessionClose, request, &acp.CloseSessionResponse{}, nil)
	if child := store.Session(sessionID).Children["child"]; child.Capabilities != nil {
		t.Errorf("a child of a closed root keeps capabilities %+v", child.Capabilities)
	}
}

func TestSpecCloseCancelsListedToolCalls(t *testing.T) {
	t.Parallel()
	var store Store
	apply(t, &store,
		`{"sessionUpdate":"tool_call_update","toolCallId":"call_1","status":"in_progress"}`,
		`{"sessionUpdate":"state_update","state":"idle","stopReason":"end_turn","background":[{"type":"tool_call","toolCallId":"call_1"}]}`,
	)
	request := &acp.CloseSessionRequest{SessionID: sessionID}
	store.ObserveCall(acp.MethodSessionClose, request)
	store.ObserveResult(acp.MethodSessionClose, request, &acp.CloseSessionResponse{}, nil)
	if status := store.Session(sessionID).ToolCalls["call_1"].Status; status != acp.ToolCallStatusCancelled {
		t.Errorf("a listed tool call after the close: status %q, want cancelled", status)
	}
}

func TestSpecFailedCloseKeepsChildCapabilities(t *testing.T) {
	t.Parallel()
	var store Store
	apply(t, &store, `{"sessionUpdate":"subagent_update","sessionId":"child","capabilities":{"cancel":{}}}`)
	request := &acp.CloseSessionRequest{SessionID: sessionID}
	store.ObserveCall(acp.MethodSessionClose, request)
	store.ObserveResult(acp.MethodSessionClose, request, nil, acp.NewError(acp.ErrorCodeInternalError, "Internal error"))
	if child := store.Session(sessionID).Children["child"]; child.Capabilities == nil {
		t.Error("a failed close discarded the child's capabilities")
	}
}

func TestSpecSubagentPatchRules(t *testing.T) {
	t.Parallel()
	var store Store
	session := apply(t, &store,
		`{"sessionUpdate":"subagent_update","sessionId":"child","title":"Worker","capabilities":{"cancel":{}},"cwd":"/w/tree"}`,
		`{"sessionUpdate":"subagent_update","sessionId":"child","capabilities":{}}`,
	)
	child := session.Children["child"]
	if child.Capabilities == nil || child.Capabilities.Cancel != nil {
		t.Errorf("capabilities {} must replace the whole object and permit nothing: %+v", child.Capabilities)
	}
	if child.Title != "Worker" || child.Cwd != "/w/tree" {
		t.Errorf("omitted fields changed: %+v", child)
	}
	session = apply(t, &store, `{"sessionUpdate":"subagent_update","sessionId":"child","cwd":null,"capabilities":null}`)
	child = session.Children["child"]
	if child.Cwd != "" || child.Capabilities != nil {
		t.Errorf("null must clear cwd (inherit) and capabilities: %+v", child)
	}
}

func TestCloseStopsListedTerminals(t *testing.T) {
	t.Parallel()
	var store Store
	apply(t, &store,
		`{"sessionUpdate":"terminal_update","terminalId":"t1","command":"make"}`,
		`{"sessionUpdate":"terminal_update","terminalId":"t2","command":"done","exitStatus":{"exitCode":0}}`,
		`{"sessionUpdate":"tool_call_update","toolCallId":"uses_t1","status":"in_progress","content":[{"type":"terminal","terminalId":"t1"}]}`,
		`{"sessionUpdate":"tool_call_update","toolCallId":"finished","status":"completed"}`,
		`{"sessionUpdate":"tool_call_update","toolCallId":"unlisted","status":"in_progress"}`,
		`{"sessionUpdate":"state_update","state":"idle","background":[{"type":"terminal","terminalId":"t1"},{"type":"terminal","terminalId":"t2"},{"type":"tool_call","toolCallId":"finished"},{"type":"tool_call","toolCallId":"never_announced"}]}`,
	)
	request := &acp.CloseSessionRequest{SessionID: sessionID}
	store.ObserveCall(acp.MethodSessionClose, request)
	store.ObserveResult(acp.MethodSessionClose, request, &acp.CloseSessionResponse{}, nil)
	session := store.Session(sessionID)
	if exit := session.Terminals["t1"].ExitStatus; exit == nil || exit.ExitCode != nil || exit.Signal != "" {
		t.Errorf("listed terminal t1: exit status %+v, want exited with no known status", exit)
	}
	if exit := session.Terminals["t2"].ExitStatus; exit == nil || exit.ExitCode == nil || *exit.ExitCode != 0 {
		t.Errorf("listed terminal t2 lost its exit status: %+v", exit)
	}
	if status := session.ToolCalls["uses_t1"].Status; status != acp.ToolCallStatusCancelled {
		t.Errorf("a tool call that references a listed terminal: status %q, want cancelled", status)
	}
	if status := session.ToolCalls["finished"].Status; status != acp.ToolCallStatusCompleted {
		t.Errorf("a final status changed: %q", status)
	}
	if status := session.ToolCalls["unlisted"].Status; status != acp.ToolCallStatusInProgress {
		t.Errorf("an unlisted tool call changed: %q", status)
	}
	if _, created := session.ToolCalls["never_announced"]; created {
		t.Error("the close created a tool call that was never announced")
	}
	if !session.IsQuiet() {
		t.Errorf("an idle session after the close is not quiet: background %v, reported %v", session.Background, session.BackgroundReported)
	}
}

func TestCloseEndsDescendants(t *testing.T) {
	t.Parallel()
	var store Store
	apply(t, &store, `{"sessionUpdate":"subagent_update","sessionId":"child","capabilities":{"cancel":{}},"state":{"state":"running"}}`)
	store.Apply("child", decode(t, `{"sessionUpdate":"subagent_update","sessionId":"grandchild","capabilities":{"cancel":{}}}`))
	store.Apply("child", decode(t, `{"sessionUpdate":"tool_call_update","toolCallId":"work","status":"in_progress"}`))
	store.Apply("child", decode(t, `{"sessionUpdate":"state_update","state":"running","background":[{"type":"tool_call","toolCallId":"work"}]}`))
	request := &acp.CloseSessionRequest{SessionID: sessionID}
	store.ObserveCall(acp.MethodSessionClose, request)
	store.ObserveResult(acp.MethodSessionClose, request, nil, acp.NewError(acp.ErrorCodeResourceNotFound, "Resource not found"))
	child := store.Session(sessionID).Children["child"]
	if child.Capabilities != nil || child.State != nil {
		t.Errorf("child after the close: capabilities %+v, state %T", child.Capabilities, child.State)
	}
	childSession := store.Session("child")
	if grandchild := childSession.Children["grandchild"]; grandchild.Capabilities != nil {
		t.Errorf("a grandchild keeps capabilities %+v", grandchild.Capabilities)
	}
	if status := childSession.ToolCalls["work"].Status; status != acp.ToolCallStatusCancelled {
		t.Errorf("a listed tool call of a child: status %q, want cancelled", status)
	}
	if !childSession.StateUnconfirmed || childSession.IsActive() {
		t.Errorf("child session state: unconfirmed %v, active %v", childSession.StateUnconfirmed, childSession.IsActive())
	}
}

func TestDeleteActsAsClose(t *testing.T) {
	t.Parallel()
	var store Store
	apply(t, &store,
		`{"sessionUpdate":"subagent_update","sessionId":"child","capabilities":{"cancel":{}}}`,
		`{"sessionUpdate":"tool_call_update","toolCallId":"call_1","status":"in_progress"}`,
		`{"sessionUpdate":"state_update","state":"idle","background":[{"type":"tool_call","toolCallId":"call_1"}]}`,
	)
	request := &acp.DeleteSessionRequest{SessionID: sessionID}
	store.ObserveCall(acp.MethodSessionDelete, request)
	store.ObserveResult(acp.MethodSessionDelete, request, nil, acp.NewError(acp.ErrorCodeInternalError, "Internal error"))
	session := store.Session(sessionID)
	if session.Children["child"].Capabilities == nil || session.ToolCalls["call_1"].Status != acp.ToolCallStatusInProgress {
		t.Fatal("a failed delete changed the session")
	}
	store.ObserveResult(acp.MethodSessionDelete, request, &acp.DeleteSessionResponse{}, nil)
	session = store.Session(sessionID)
	if session == nil {
		t.Fatal("the Store forgot the deleted session")
	}
	if session.Children["child"].Capabilities != nil {
		t.Error("a child of a deleted session keeps capabilities")
	}
	if status := session.ToolCalls["call_1"].Status; status != acp.ToolCallStatusCancelled {
		t.Errorf("a listed tool call after the delete: status %q, want cancelled", status)
	}
}

func TestForgetDropsSessionAndChildren(t *testing.T) {
	t.Parallel()
	store := new(Store)
	store.Apply("root", &acp.AgentMessageChunk{MessageID: "m", Content: acp.Text("hi")})
	store.Apply("root", &acp.SubagentUpdate{SessionID: "child"})
	store.Apply("child", &acp.AgentMessageChunk{MessageID: "c", Content: acp.Text("child")})
	store.Apply("other", &acp.AgentMessageChunk{MessageID: "o", Content: acp.Text("other")})
	store.Forget("root")
	if store.Session("root") != nil || store.History("root") != nil {
		t.Error("the forgotten session is still in the Store")
	}
	if store.Session("child") != nil {
		t.Error("the child of the forgotten session is still in the Store")
	}
	if store.Session("other") == nil {
		t.Error("Forget dropped an unrelated session")
	}
}

func TestSessionLifecycle(t *testing.T) {
	t.Parallel()
	var store Store
	if got := (&Session{}).Lifecycle; got != LifecycleUnknown {
		t.Fatalf("zero value: %v", got)
	}
	newRequest := &acp.NewSessionRequest{Cwd: "/w"}
	store.ObserveResult(acp.MethodSessionNew, newRequest, &acp.NewSessionResponse{SessionID: sessionID}, nil)
	apply(t, &store, `{"sessionUpdate":"subagent_update","sessionId":"child"}`)
	store.Apply("child", &acp.AgentMessageChunk{MessageID: "m", Content: acp.Text("hi")})
	if got := store.Session(sessionID).Lifecycle; got != LifecycleOpen {
		t.Fatalf("after session/new: %v, want open", got)
	}
	if got := store.Session("child").Lifecycle; got != LifecycleOpen {
		t.Fatalf("a live child: %v, want open", got)
	}

	closeRequest := &acp.CloseSessionRequest{SessionID: sessionID}
	store.ObserveResult(acp.MethodSessionClose, closeRequest, nil, acp.NewError(acp.ErrorCodeInternalError, "Internal error"))
	if got := store.Session(sessionID).Lifecycle; got != LifecycleOpen {
		t.Fatalf("after a failed close: %v, want open", got)
	}
	store.ObserveResult(acp.MethodSessionClose, closeRequest, nil, acp.NewError(acp.ErrorCodeResourceNotFound, "Resource not found"))
	if got := store.Session(sessionID).Lifecycle; got != LifecycleClosed {
		t.Fatalf("after close answered with -32002: %v, want closed", got)
	}
	if got := store.Session("child").Lifecycle; got != LifecycleClosed {
		t.Fatalf("a child of a closed root: %v, want closed", got)
	}

	resumeRequest := &acp.ResumeSessionRequest{SessionID: sessionID, Cwd: "/w"}
	store.ObserveCall(acp.MethodSessionResume, resumeRequest)
	store.ObserveResult(acp.MethodSessionResume, resumeRequest, nil, acp.NewError(acp.ErrorCodeInternalError, "Internal error"))
	if got := store.Session(sessionID).Lifecycle; got != LifecycleClosed {
		t.Fatalf("after a failed resume: %v, want closed", got)
	}
	resumeRequest = &acp.ResumeSessionRequest{SessionID: sessionID, Cwd: "/w"}
	store.ObserveCall(acp.MethodSessionResume, resumeRequest)
	store.ObserveResult(acp.MethodSessionResume, resumeRequest, &acp.ResumeSessionResponse{}, nil)
	if got := store.Session(sessionID).Lifecycle; got != LifecycleOpen {
		t.Fatalf("after a resume: %v, want open", got)
	}

	deleteRequest := &acp.DeleteSessionRequest{SessionID: sessionID}
	store.ObserveResult(acp.MethodSessionDelete, deleteRequest, &acp.DeleteSessionResponse{}, nil)
	if got := store.Session(sessionID).Lifecycle; got != LifecycleDeleted {
		t.Fatalf("after a delete: %v, want deleted", got)
	}
	store.ObserveResult(acp.MethodSessionClose, closeRequest, nil, acp.NewError(acp.ErrorCodeResourceNotFound, "Resource not found"))
	if got := store.Session(sessionID).Lifecycle; got != LifecycleDeleted {
		t.Fatalf("a close after the delete: %v, want deleted", got)
	}
}

func TestChildLifecycle(t *testing.T) {
	t.Parallel()
	var store Store
	lifecycles := func() string {
		var parts []string
		for _, id := range []acp.SessionID{sessionID, "a", "b", "a1", "c"} {
			lifecycle := "none"
			if session := store.Session(id); session != nil {
				lifecycle = session.Lifecycle.String()
			}
			parts = append(parts, string(id)+"="+lifecycle)
		}
		return strings.Join(parts, " ")
	}
	expect := func(step, want string) {
		t.Helper()
		if got := lifecycles(); got != want {
			t.Fatalf("%s: got %s, want %s", step, got, want)
		}
	}
	announce := func(parent, child acp.SessionID) {
		store.Apply(parent, &acp.SubagentUpdate{SessionID: child})
	}

	announce(sessionID, "a")
	announce(sessionID, "b")
	announce("a", "a1")
	expect("before the root opens", "s1=unknown a=unknown b=unknown a1=unknown c=none")
	store.ObserveResult(acp.MethodSessionNew, &acp.NewSessionRequest{Cwd: "/w"}, &acp.NewSessionResponse{SessionID: sessionID}, nil)
	expect("after session/new", "s1=open a=open b=open a1=open c=none")
	if parent := store.Session("a1").Parent; parent != "a" {
		t.Fatalf("a1 parent: got %q, want a", parent)
	}
	if parent := store.Session(sessionID).Parent; parent != "" {
		t.Fatalf("root parent: got %q, want none", parent)
	}

	store.Apply("a", &acp.IdleStateUpdate{StopReason: acp.StopReasonCancelled})
	store.Apply("a1", &acp.UnknownStateUpdate{})
	store.Apply(sessionID, &acp.SubagentUpdate{SessionID: "b", State: acp.PatchValue[acp.StateUpdate](&acp.IdleStateUpdate{})})
	expect("after idle, cancel and unknown", "s1=open a=open b=open a1=open c=none")

	store.ObserveResult(acp.MethodSessionClose, &acp.CloseSessionRequest{SessionID: sessionID}, &acp.CloseSessionResponse{}, nil)
	expect("after the root close", "s1=closed a=closed b=closed a1=closed c=none")
	announce(sessionID, "b")
	announce(sessionID, "late")
	expect("a late announcement after the close", "s1=closed a=closed b=closed a1=closed c=none")
	if got := store.Session("late").Lifecycle; got != LifecycleClosed {
		t.Fatalf("a new child announced after the close: %v, want closed", got)
	}

	resume := &acp.ResumeSessionRequest{SessionID: sessionID, Cwd: "/w", ReplayFrom: &acp.ReplayFromStart{}}
	store.ObserveCall(acp.MethodSessionResume, resume)
	announce(sessionID, "c")
	expect("during the resume", "s1=closed a=closed b=closed a1=closed c=unknown")
	store.ObserveResult(acp.MethodSessionResume, resume, nil, acp.NewError(acp.ErrorCodeInternalError, "Internal error"))
	expect("after a failed resume", "s1=closed a=closed b=closed a1=closed c=closed")

	resume = &acp.ResumeSessionRequest{SessionID: sessionID, Cwd: "/w", ReplayFrom: &acp.ReplayFromStart{}}
	store.ObserveCall(acp.MethodSessionResume, resume)
	announce(sessionID, "a")
	store.ObserveResult(acp.MethodSessionResume, resume, &acp.ResumeSessionResponse{}, nil)
	expect("after a resume that names a", "s1=open a=open b=closed a1=closed c=closed")
	announce("a", "a1")
	expect("after a live announcement of a1", "s1=open a=open b=closed a1=open c=closed")

	store.ObserveDisconnect(nil)
	expect("after the disconnect", "s1=closed a=closed b=closed a1=closed c=closed")
}

func TestFailedResumeOfOpenRootKeepsNewChild(t *testing.T) {
	t.Parallel()
	var store Store
	store.ObserveResult(acp.MethodSessionNew, &acp.NewSessionRequest{Cwd: "/w"}, &acp.NewSessionResponse{SessionID: sessionID}, nil)
	resume := &acp.ResumeSessionRequest{SessionID: sessionID, Cwd: "/w"}
	store.ObserveCall(acp.MethodSessionResume, resume)
	store.Apply(sessionID, &acp.SubagentUpdate{SessionID: "new"})
	if got := store.Session("new").Lifecycle; got != LifecycleUnknown {
		t.Fatalf("a child announced during the resume: %v, want unknown", got)
	}
	store.ObserveResult(acp.MethodSessionResume, resume, nil, acp.NewError(acp.ErrorCodeInternalError, "Internal error"))
	if got := store.Session(sessionID).Lifecycle; got != LifecycleOpen {
		t.Fatalf("root after the failed resume: %v, want open", got)
	}
	if got := store.Session("new").Lifecycle; got != LifecycleOpen {
		t.Fatalf("a child of an open root after a failed resume: %v, want open", got)
	}
}

func TestChangedCoversCallResults(t *testing.T) {
	t.Parallel()
	var store Store
	changed := store.Changed()
	select {
	case <-changed:
		t.Fatal("closed before any change")
	default:
	}
	store.ObserveResult(acp.MethodSessionNew, &acp.NewSessionRequest{Cwd: "/w"}, &acp.NewSessionResponse{SessionID: sessionID}, nil)
	select {
	case <-changed:
	default:
		t.Fatal("session/new did not close the channel")
	}
	changed = store.Changed()
	store.ObserveResult(acp.MethodSessionClose, &acp.CloseSessionRequest{SessionID: sessionID}, &acp.CloseSessionResponse{}, nil)
	select {
	case <-changed:
	default:
		t.Fatal("session/close did not close the channel")
	}
}
