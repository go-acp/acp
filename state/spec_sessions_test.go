package state

import (
	"testing"

	"github.com/go-acp/acp"
)

// Regression (spec review 2026-12-02). Before the fix: the Store ignores a successful session/close. A child of the closed
// root keeps its cancel capability, so a Client that reads
// Child.Capabilities offers session/cancel for a child it can no longer
// name.
//
// subagents.mdx, Closing the parent: "After the close response, the Client
// can no longer name the closed session's descendants in requests on that
// connection." Restricted methods: "The Client can name a child in these
// requests from the child's announcement until the child's root session
// stops being active on the connection."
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

// Regression (spec review 2026-12-02). Before the fix: after a successful session/close, a tool call in the
// latest background list that reported no final status stays in_progress.
//
// session-setup.mdx, Closing active sessions: "After a successful close,
// the Client SHOULD treat every listed tool call, and every tool call that
// references a listed terminal, that has not reported a final status as
// cancelled, and every listed terminal without exitStatus as exited with
// no known exit status."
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

// TestSpecFailedCloseKeepsChildCapabilities: a failed session/close leaves
// the children as they were; the session stays active.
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

// TestSpecSubagentPatchRules: capabilities are replaced whole (an empty
// object and null both permit nothing), an omitted field stays, and a
// later update does not move the child to another parent.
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

// TestCloseStopsListedTerminals: after a successful close, a listed
// terminal without an exit status has exited with no known exit status, a
// tool call that references it is cancelled, a final status stays, and
// the session holds an empty background list.
//
// session-setup.mdx, Closing active sessions: "every tool call that
// references a listed terminal, that has not reported a final status as
// cancelled, and every listed terminal without exitStatus as exited with
// no known exit status."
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

// TestCloseEndsDescendants: a close ends the children at any depth: their
// capabilities and mirrored state are discarded, the listed work of a
// child session stops, and its state becomes unconfirmed. A -32002 answer
// counts as a successful close.
//
// subagents.mdx, Closing the parent: "session/close on a session stops the
// work of all its descendants, background children included".
// session-setup.mdx: "Clients SHOULD treat a -32002 response to
// session/close as a successful close."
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

// TestDeleteActsAsClose: a successful session/delete ends the children and
// stops the listed work, as a close does, and the Store keeps the
// session's history. A failed delete changes nothing.
//
// session-delete.mdx: "If the session is active on any connection, it does
// so as if session/close had been called."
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

// Forget drops a session and its children, with their history.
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

// The Store tells whether a session is open: session/new and a successful
// session/resume open it, a successful close (or -32002) closes it and its
// descendants, a delete marks it deleted, and a later close keeps it
// deleted. A failed close or resume changes nothing.
//
// session-delete.mdx: a deleted session cannot be resumed, so a Client
// must tell it from a closed one.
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
	if got := store.Session("child").Lifecycle; got != LifecycleUnknown {
		t.Fatalf("a live child: %v, want unknown", got)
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

// Changed is closed by a change that comes from a call result, with no
// session update: session/new and session/close.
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
