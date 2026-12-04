package agent

import (
	"bufio"
	"context"
	"encoding/json/jsontext"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-acp/acp"
	"github.com/go-acp/acp/client"
	"github.com/go-acp/acp/transport"
)

// Tests of the session lifecycle and child session rules of the v2 spec
// pages session-setup, session-list, session-delete,
// session-config-options and subagents. A test whose comment starts with
// Regression (spec review 2026-12-02). Before the fix: it shows a conformance gap.

// specAgentSessions is a PromptHandler Agent that records the requests that reach
// it. Hooks replace the default answers.
type specAgentSessions struct {
	conn Conn

	mutex  sync.Mutex
	nextID int
	calls  []string

	resume    func(ctx context.Context, request *acp.ResumeSessionRequest) (*acp.ResumeSessionResponse, error)
	list      func(ctx context.Context, request *acp.ListSessionsRequest) (*acp.ListSessionsResponse, error)
	setConfig func(ctx context.Context, request *acp.SetSessionConfigOptionRequest) (*acp.SetSessionConfigOptionResponse, error)
	closeHook func(ctx context.Context, request *acp.CloseSessionRequest)
	prompt    func(ctx context.Context, call *PromptCall)
}

func (a *specAgentSessions) record(method string, sessionID acp.SessionID) {
	a.mutex.Lock()
	defer a.mutex.Unlock()
	a.calls = append(a.calls, method+":"+string(sessionID))
}

// called reports whether a request for method and sessionID reached the
// Agent.
func (a *specAgentSessions) called(method string, sessionID acp.SessionID) bool {
	a.mutex.Lock()
	defer a.mutex.Unlock()
	for _, call := range a.calls {
		if call == method+":"+string(sessionID) {
			return true
		}
	}
	return false
}

func (a *specAgentSessions) NewSession(context.Context, *acp.NewSessionRequest) (*acp.NewSessionResponse, error) {
	a.mutex.Lock()
	a.nextID++
	sessionID := acp.SessionID(fmt.Sprintf("s%d", a.nextID))
	a.mutex.Unlock()
	a.record(acp.MethodSessionNew, sessionID)
	return &acp.NewSessionResponse{SessionID: sessionID}, nil
}

func (a *specAgentSessions) ResumeSession(ctx context.Context, request *acp.ResumeSessionRequest) (*acp.ResumeSessionResponse, error) {
	a.record(acp.MethodSessionResume, request.SessionID)
	if a.resume != nil {
		return a.resume(ctx, request)
	}
	if err := a.conn.Session(request.SessionID).SyncState(ctx); err != nil {
		return nil, err
	}
	return &acp.ResumeSessionResponse{}, nil
}

func (a *specAgentSessions) ListSessions(ctx context.Context, request *acp.ListSessionsRequest) (*acp.ListSessionsResponse, error) {
	a.record(acp.MethodSessionList, "")
	if a.list != nil {
		return a.list(ctx, request)
	}
	return &acp.ListSessionsResponse{Sessions: []acp.SessionInfo{}}, nil
}

func (a *specAgentSessions) CloseSession(ctx context.Context, request *acp.CloseSessionRequest) (*acp.CloseSessionResponse, error) {
	a.record(acp.MethodSessionClose, request.SessionID)
	if a.closeHook != nil {
		a.closeHook(ctx, request)
	}
	return &acp.CloseSessionResponse{}, nil
}

func (a *specAgentSessions) DeleteSession(_ context.Context, request *acp.DeleteSessionRequest) (*acp.DeleteSessionResponse, error) {
	a.record(acp.MethodSessionDelete, request.SessionID)
	return &acp.DeleteSessionResponse{}, nil
}

func (a *specAgentSessions) SetConfigOption(ctx context.Context, request *acp.SetSessionConfigOptionRequest) (*acp.SetSessionConfigOptionResponse, error) {
	a.record(acp.MethodSessionSetConfigOption, request.SessionID)
	if a.setConfig != nil {
		return a.setConfig(ctx, request)
	}
	return &acp.SetSessionConfigOptionResponse{ConfigOptions: []acp.SessionConfigOption{}}, nil
}

func (a *specAgentSessions) CancelToolCall(_ context.Context, request *acp.CancelToolCallRequest) (*acp.CancelToolCallResponse, error) {
	a.record(acp.MethodToolCallCancel, request.SessionID)
	return &acp.CancelToolCallResponse{}, nil
}

func (a *specAgentSessions) CancelTerminal(_ context.Context, request *acp.CancelTerminalRequest) (*acp.CancelTerminalResponse, error) {
	a.record(acp.MethodTerminalCancel, request.SessionID)
	return &acp.CancelTerminalResponse{}, nil
}

// Prompt inserts each prompt at once, unless a hook is set.
func (a *specAgentSessions) Prompt(ctx context.Context, call *PromptCall) {
	if a.prompt != nil {
		a.prompt(ctx, call)
		return
	}
	a.mutex.Lock()
	a.nextID++
	messageID := acp.MessageID(fmt.Sprintf("m%d", a.nextID))
	a.mutex.Unlock()
	_ = call.Insert(messageID)
}

func (a *specAgentSessions) Cancel(_ context.Context, notification *acp.CancelSessionNotification) {
	a.record(acp.MethodSessionCancel, notification.SessionID)
}

var deleteCapabilities = acp.AgentCapabilities{Session: &acp.SessionCapabilities{Delete: &acp.SessionDeleteCapabilities{}}}

func newSpecHarness(t *testing.T, options *Options, clientOptions *client.Options) (*specAgentSessions, client.Conn, *recorder) {
	t.Helper()
	agent := &specAgentSessions{}
	_, clientConn, recorder := newAgentHarness(t, agent, func(conn Conn) { agent.conn = conn }, options, clientOptions)
	return agent, clientConn, recorder
}

// newSpecRawClientSessions drives a specAgentSessions with raw lines.
func newSpecRawClientSessions(t *testing.T, agent *specAgentSessions, options *Options) *rawClient {
	t.Helper()
	clientTransport, agentTransport := newPipeTransports()
	if options == nil {
		options = &Options{}
	}
	options.Info = acp.Implementation{Name: "a", Version: "1"}
	agent.conn = New(transport.NewStream(agentTransport, nil), options)
	served := make(chan error, 1)
	go func() { served <- serveHandler(agent.conn, agent) }()
	t.Cleanup(func() {
		_ = clientTransport.Close()
		if err := <-served; err != nil {
			t.Errorf("Serve: %v", err)
		}
	})
	scanner := bufio.NewScanner(clientTransport)
	scanner.Buffer(nil, 1<<20)
	clientConn := &rawClient{t: t, writer: io.Writer(clientTransport), scanner: scanner}
	if got := clientConn.roundTrip(initializeV2); !strings.Contains(got, `"result"`) {
		t.Fatalf("initialize: %s", got)
	}
	return clientConn
}

// newRootWithChild creates a root session and announces a child on it.
func newRootWithChild(t *testing.T, agent *specAgentSessions, clientConn client.Conn, childID acp.SessionID, capabilities *acp.SubagentSessionCapabilities) acp.SessionID {
	t.Helper()
	ctx := testContext(t)
	session, err := clientConn.NewSession(ctx, &acp.NewSessionRequest{Cwd: "/w"})
	if err != nil {
		t.Fatal(err)
	}
	update := &acp.SubagentUpdate{SessionID: childID}
	if capabilities != nil {
		update.Capabilities = acp.PatchValue(*capabilities)
	}
	if err := agent.conn.Session(session.SessionID).Update(ctx, update); err != nil {
		t.Fatal(err)
	}
	return session.SessionID
}

// Regression (spec review 2026-12-02). Before the fix: tool_call/cancel and terminal/cancel reach the Agent for a session
// that is not active, without -32002.
//
// error.mdx, Unknown sessions: "If a session-scoped request names a session
// that does not exist or is not active on the connection, the Agent MUST
// respond with -32002 and set data.sessionId to the requested ID. ... This
// applies to session/prompt, session/set_config_option, tool_call/cancel,
// and terminal/cancel".
func TestSpecItemCancelNeedsActiveSession(t *testing.T) {
	t.Parallel()
	agent, clientConn, _ := newSpecHarness(t, nil, nil)
	ctx := testContext(t)
	if _, err := clientConn.CancelToolCall(ctx, &acp.CancelToolCallRequest{SessionID: "unknown", ToolCallID: "call_1"}); !errors.Is(err, acp.ErrorCodeResourceNotFound) {
		t.Errorf("tool_call/cancel for an unknown session: got %v, want -32002", err)
	}
	if _, err := clientConn.CancelTerminal(ctx, &acp.CancelTerminalRequest{SessionID: "unknown", TerminalID: "term_1"}); !errors.Is(err, acp.ErrorCodeResourceNotFound) {
		t.Errorf("terminal/cancel for an unknown session: got %v, want -32002", err)
	}
	if agent.called(acp.MethodToolCallCancel, "unknown") || agent.called(acp.MethodTerminalCancel, "unknown") {
		t.Error("a cancel request for an unknown session reached the Agent")
	}
}

// Regression (spec review 2026-12-02). Before the fix: tool_call/cancel for a child of a closed root reaches the Agent.
//
// subagents.mdx, Restricted methods: "The Client can name a child in these
// requests from the child's announcement until the child's root session
// stops being active on the connection." Closing the parent: "After the
// close response, the Client can no longer name the closed session's
// descendants in requests on that connection."
func TestSpecItemCancelForChildOfClosedRoot(t *testing.T) {
	t.Parallel()
	agent, clientConn, _ := newSpecHarness(t, nil, nil)
	ctx := testContext(t)
	rootID := newRootWithChild(t, agent, clientConn, "child", nil)
	// While the root is active, the child can be named.
	if _, err := clientConn.CancelToolCall(ctx, &acp.CancelToolCallRequest{SessionID: "child", ToolCallID: "call_1"}); err != nil {
		t.Fatalf("tool_call/cancel for an announced child: %v", err)
	}
	if _, err := clientConn.CloseSession(ctx, &acp.CloseSessionRequest{SessionID: rootID}); err != nil {
		t.Fatal(err)
	}
	if _, err := clientConn.CancelToolCall(ctx, &acp.CancelToolCallRequest{SessionID: "child", ToolCallID: "call_2"}); err == nil {
		t.Error("tool_call/cancel for a child of a closed root succeeded; want -32002 (or -32602)")
	}
}

// Regression (spec review 2026-12-02). Before the fix: session/delete that names a child of a closed root runs
// DeleteSession for the child.
//
// session-delete.mdx: "A child session cannot be deleted on its own.
// Agents SHOULD reject a session/delete that names one with -32602."
// subagents.mdx: "It SHOULD reject any other request that is not permitted
// for a child with -32602. This includes session/close and session/delete,
// which do not report success for a child."
func TestSpecDeleteOfClosedChild(t *testing.T) {
	t.Parallel()
	agent, clientConn, _ := newSpecHarness(t, &Options{Capabilities: deleteCapabilities}, nil)
	ctx := testContext(t)
	rootID := newRootWithChild(t, agent, clientConn, "child", nil)
	if _, err := clientConn.CloseSession(ctx, &acp.CloseSessionRequest{SessionID: rootID}); err != nil {
		t.Fatal(err)
	}
	_, err := clientConn.DeleteSession(ctx, &acp.DeleteSessionRequest{SessionID: "child"})
	if !errors.Is(err, acp.ErrorCodeInvalidParams) {
		t.Errorf("delete of a child of a closed root: got %v, want -32602", err)
	}
	if agent.called(acp.MethodSessionDelete, "child") {
		t.Error("DeleteSession ran for a child session")
	}
}

// Regression (spec review 2026-12-02). Before the fix: session/resume that names a child of a closed root runs
// ResumeSession. The child stays in closedChildren, so the handler's
// required state snapshot fails with ErrSessionClosed and the Client gets
// -32603; a handler that sends nothing makes the child an active root
// that cannot send.
//
// subagents.mdx, Resuming: "It MUST NOT send session/resume for a child."
// Restricted methods: session/resume is "Not permitted", and the Agent
// "SHOULD reject any other request that is not permitted for a child with
// -32602".
func TestSpecResumeOfClosedChild(t *testing.T) {
	t.Parallel()
	agent, clientConn, _ := newSpecHarness(t, nil, nil)
	ctx := testContext(t)
	rootID := newRootWithChild(t, agent, clientConn, "child", nil)
	if _, err := clientConn.CloseSession(ctx, &acp.CloseSessionRequest{SessionID: rootID}); err != nil {
		t.Fatal(err)
	}
	_, err := clientConn.ResumeSession(ctx, &acp.ResumeSessionRequest{SessionID: "child", Cwd: "/w"})
	if !errors.Is(err, acp.ErrorCodeInvalidParams) {
		t.Errorf("resume of a child of a closed root: got %v, want -32602", err)
	}
	if agent.called(acp.MethodSessionResume, "child") {
		t.Error("ResumeSession ran for a child session")
	}
}

// Regression (spec review 2026-12-02). Before the fix: session/close that names a child of a closed root gets a
// success.
//
// session-setup.mdx, Closing active sessions: "A child session is the
// exception. Agents SHOULD reject a session/close that names one with
// -32602."
func TestSpecCloseOfClosedChild(t *testing.T) {
	t.Parallel()
	agent, clientConn, _ := newSpecHarness(t, nil, nil)
	ctx := testContext(t)
	rootID := newRootWithChild(t, agent, clientConn, "child", nil)
	if _, err := clientConn.CloseSession(ctx, &acp.CloseSessionRequest{SessionID: rootID}); err != nil {
		t.Fatal(err)
	}
	if _, err := clientConn.CloseSession(ctx, &acp.CloseSessionRequest{SessionID: "child"}); !errors.Is(err, acp.ErrorCodeInvalidParams) {
		t.Errorf("close of a child of a closed root: got %v, want -32602", err)
	}
}

// Regression (spec review 2026-12-02). Before the fix: a ListSessions or SetConfigOption handler that returns a nil
// response gets "result":{} on the wire, without the required list.
// CloseSession and DeleteSession get the same treatment, which is valid
// there because their results have no required member.
//
// session-list.mdx: "The Agent MUST respond with a list of sessions" and
// "When no sessions match the criteria, the Agent MUST return an empty
// sessions array." session-config-options.mdx: "The Agent MUST respond
// with the complete list of all configuration options and their current
// values".
func TestSpecNilResponsesKeepRequiredLists(t *testing.T) {
	t.Parallel()
	agent := &specAgentSessions{
		list: func(context.Context, *acp.ListSessionsRequest) (*acp.ListSessionsResponse, error) { return nil, nil },
		setConfig: func(context.Context, *acp.SetSessionConfigOptionRequest) (*acp.SetSessionConfigOptionResponse, error) {
			return nil, nil
		},
	}
	clientConn := newSpecRawClientSessions(t, agent, nil)
	if got := clientConn.roundTrip(`{"jsonrpc":"2.0","id":1,"method":"session/list","params":{}}`); !strings.Contains(got, `"sessions":[]`) {
		t.Errorf("session/list with a nil response: got %s, want an empty sessions array", got)
	}
	if got := clientConn.roundTrip(`{"jsonrpc":"2.0","id":2,"method":"session/new","params":{"cwd":"/w"}}`); !strings.Contains(got, `"sessionId":"s1"`) {
		t.Fatalf("session/new: %s", got)
	}
	got := clientConn.roundTrip(`{"jsonrpc":"2.0","id":3,"method":"session/set_config_option","params":{"sessionId":"s1","configId":"brave","type":"boolean","value":true}}`)
	if !strings.Contains(got, `"configOptions":[`) {
		t.Errorf("session/set_config_option with a nil response: got %s, want a configOptions list", got)
	}
	// The SDK's own Client cannot decode that answer.
	listing := &specAgentSessions{list: agent.list}
	_, goClient, _ := newAgentHarness(t, listing, func(conn Conn) { listing.conn = conn }, nil, nil)
	if _, err := goClient.ListSessions(testContext(t), &acp.ListSessionsRequest{}); err != nil {
		t.Errorf("ClientConn.ListSessions against a nil ListSessions response: %v", err)
	}
}

// Regression (spec review 2026-12-02). Before the fix: an empty string cursor is lost. ListSessionsResponse.NextCursor and
// ListSessionsRequest.Cursor are plain strings with omitzero, so "" and
// "absent" cannot be told apart: an Agent cannot return the cursor "",
// and a Client that receives it treats it as the end of results.
//
// session-list.mdx, Pagination: "Clients MUST treat a missing nextCursor
// as the end of results. Only an omitted or null nextCursor ends the
// results. An empty string is a valid cursor". schema.json nextCursor: "An
// empty string is a valid cursor, not the end of results."
func TestSpecEmptyListCursorIsKept(t *testing.T) {
	t.Parallel()
	var response acp.ListSessionsResponse
	if err := acp.Unmarshal([]byte(`{"sessions":[],"nextCursor":""}`), &response); err != nil {
		t.Fatal(err)
	}
	encoded, err := acp.Marshal(&response)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(encoded), `"nextCursor":""`) {
		t.Errorf("an empty nextCursor did not survive decoding: %s", encoded)
	}
	var request acp.ListSessionsRequest
	if err := acp.Unmarshal([]byte(`{"cursor":""}`), &request); err != nil {
		t.Fatal(err)
	}
	encoded, err = acp.Marshal(&request)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(encoded), `"cursor":""`) {
		t.Errorf("an empty cursor did not survive decoding: %s", encoded)
	}
}

// Regression (spec review 2026-12-02). Before the fix: BooleanValue reports a null value as a valid false, while
// SelectValue checks the JSON kind. The decoder rejects a null value on
// the wire, so only values built in Go reach this.
//
// session-config-options.mdx: "For boolean options, this MUST be a
// boolean." and "Agents MUST reject an unknown configId or invalid value,
// including an unsupported value type or a type that doesn't match the
// option, with -32602 and leave the configuration unchanged."
func TestSpecBooleanConfigValueRejectsNull(t *testing.T) {
	t.Parallel()
	var decoded acp.SetSessionConfigOptionRequest
	if err := acp.Unmarshal([]byte(`{"sessionId":"s","configId":"brave","type":"boolean","value":null}`), &decoded); err == nil {
		t.Error("a boolean request with a null value decoded")
	}
	request := acp.SetSessionConfigOptionRequest{Type: acp.SessionConfigValueTypeBoolean, SessionID: "s", ConfigID: "brave", Value: jsontext.Value("null")}
	if value, ok := request.BooleanValue(); ok {
		t.Errorf("SetSessionConfigOptionRequest.BooleanValue of a null value: got (%v, true), want ok false", value)
	}
	option := acp.SessionConfigOption{Type: acp.SessionConfigOptionTypeBoolean, ConfigID: "brave", Name: "Brave", CurrentValue: jsontext.Value("null")}
	if value, ok := option.BooleanValue(); ok {
		t.Errorf("SessionConfigOption.BooleanValue of a null currentValue: got (%v, true), want ok false", value)
	}
}

// Regression (spec review 2026-12-02). Before the fix: for a PromptHandler Agent, session/close does not cancel the turn
// that runs in RunTurn. RunTurn documents "session/cancel and
// session/close cancel the context of work", and session/cancel does
// cancel it for a PromptHandler; close skips it (stopServing returns early
// when the Agent is not a SessionServer). The turn's final updates then
// come after the close response, where the SDK drops them.
//
// session-setup.mdx: "When closing cancels active foreground work, the
// Agent MUST send the final updates for that work and the idle
// state_update with stopReason: "cancelled" before responding successfully
// to session/close."
func TestSpecCloseCancelsRunTurnOfPromptHandler(t *testing.T) {
	t.Parallel()
	turnDone := make(chan struct{})
	turnStarted := make(chan struct{})
	var endedInClose atomic.Bool
	agent := &specAgentSessions{}
	ctx := testContext(t)
	agent.prompt = func(_ context.Context, call *PromptCall) {
		if err := call.Insert("m1"); err != nil {
			return
		}
		session := call.Session()
		go func() {
			defer close(turnDone)
			_ = session.RunTurn(ctx, func(ctx context.Context) (acp.StopReason, error) {
				close(turnStarted)
				<-ctx.Done()
				return "", ctx.Err()
			})
		}()
	}
	agent.closeHook = func(context.Context, *acp.CloseSessionRequest) {
		// An Agent that relies on the documented cancellation waits for its
		// turn to end, so that the final updates come before the response.
		select {
		case <-turnDone:
			endedInClose.Store(true)
		case <-time.After(time.Second):
		}
	}
	_, clientConn, recorder := newAgentHarness(t, agent, func(conn Conn) { agent.conn = conn }, nil, nil)
	session, err := clientConn.NewSession(ctx, &acp.NewSessionRequest{Cwd: "/w"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := clientConn.Prompt(ctx, textPrompt(session.SessionID, "work")); err != nil {
		t.Fatal(err)
	}
	<-turnStarted
	if _, err := clientConn.CloseSession(ctx, &acp.CloseSessionRequest{SessionID: session.SessionID}); err != nil {
		t.Fatal(err)
	}
	if !endedInClose.Load() {
		t.Error("session/close did not cancel the turn that runs in RunTurn")
	}
	if !strings.Contains(describe(recorder.snapshot()), "idle(cancelled)") {
		t.Errorf("no idle(cancelled) before the close response: %s", describe(recorder.snapshot()))
	}
}

// deletingServingAgent is a servingAgent that implements SessionDeleter.
type deletingServingAgent struct {
	*servingAgent
}

func (deletingServingAgent) DeleteSession(context.Context, *acp.DeleteSessionRequest) (*acp.DeleteSessionResponse, error) {
	return &acp.DeleteSessionResponse{}, nil
}

// The context of a deleted session ends for the handle the Agent had
// before the delete. A delete forgets the session, so a handle fetched
// after it is new and its context ends with the connection, as the
// Session.Context doc says.
func TestSpecDeletedSessionContextEnds(t *testing.T) {
	t.Parallel()
	agent := deletingServingAgent{&servingAgent{finished: make(chan acp.SessionID, 8)}}
	_, clientConn, _ := newAgentHarness(t, agent, func(conn Conn) { agent.conn = conn }, &Options{Capabilities: deleteCapabilities}, nil)
	ctx := testContext(t)
	closed, err := clientConn.NewSession(ctx, &acp.NewSessionRequest{Cwd: "/w"})
	if err != nil {
		t.Fatal(err)
	}
	deleted, err := clientConn.NewSession(ctx, &acp.NewSessionRequest{Cwd: "/w"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := clientConn.CloseSession(ctx, &acp.CloseSessionRequest{SessionID: closed.SessionID}); err != nil {
		t.Fatal(err)
	}
	deletedHandle := agent.conn.Session(deleted.SessionID)
	if _, err := clientConn.DeleteSession(ctx, &acp.DeleteSessionRequest{SessionID: deleted.SessionID}); err != nil {
		t.Fatal(err)
	}
	if agent.conn.Session(closed.SessionID).Context().Err() == nil {
		t.Error("the context of a closed session did not end")
	}
	if deletedHandle.Context().Err() == nil {
		t.Error("the context of a deleted session did not end")
	}
}

// Regression (spec review 2026-12-02). Before the fix: the SDK accepts a subagent_update that names its own outer
// session, or another active root, as the child. The named root is then
// treated as a child: the Client's prompts for it get -32602.
//
// subagents.mdx, Parents and nesting: "A child has one parent. A
// subagent_update cannot move an existing session to another parent, name
// its own outer session as the child, or create a cycle." Announcing:
// sessionId "is unique on the connection ... The Agent MUST NOT reuse it
// for an unrelated session."
func TestSpecSubagentUpdateCannotNameRoot(t *testing.T) {
	t.Parallel()
	agent, clientConn, _ := newSpecHarness(t, nil, nil)
	ctx := testContext(t)
	first, err := clientConn.NewSession(ctx, &acp.NewSessionRequest{Cwd: "/w"})
	if err != nil {
		t.Fatal(err)
	}
	second, err := clientConn.NewSession(ctx, &acp.NewSessionRequest{Cwd: "/w"})
	if err != nil {
		t.Fatal(err)
	}
	for _, named := range []acp.SessionID{first.SessionID, second.SessionID} {
		if err := agent.conn.Session(first.SessionID).Update(ctx, &acp.SubagentUpdate{SessionID: named}); err != nil {
			continue // rejected, as it should be
		}
		if _, err := clientConn.Prompt(ctx, textPrompt(named, "hi")); err != nil {
			t.Errorf("a subagent_update on %s that names the active root %s made it a child: prompt got %v", first.SessionID, named, err)
		}
	}
}

// Regression (spec review 2026-12-02). Before the fix: session/list with "cwd": "" is not rejected: the SDK treats
// the empty string as an omitted filter.
//
// session-list.mdx: cwd "Must be an absolute path. Agents reject a
// relative path with -32602." Only omitted and null mean no filter.
func TestSpecListEmptyCwdIsRejected(t *testing.T) {
	t.Parallel()
	agent := &specAgentSessions{}
	clientConn := newSpecRawClientSessions(t, agent, nil)
	if got := clientConn.roundTrip(`{"jsonrpc":"2.0","id":1,"method":"session/list","params":{"cwd":""}}`); !strings.Contains(got, `"code":-32602`) {
		t.Errorf("session/list with an empty cwd: got %s, want -32602", got)
	}
	if got := clientConn.roundTrip(`{"jsonrpc":"2.0","id":2,"method":"session/list","params":{"cwd":null}}`); !strings.Contains(got, `"sessions":[]`) {
		t.Errorf("session/list with a null cwd: got %s, want a result", got)
	}
}

// Passing edge cases.

// TestSpecSetConfigOptionSessionChecks: session/set_config_option for a
// child gets -32602; for an unknown or closed session it gets -32002 with
// data.sessionId. The handler does not run for any of them.
func TestSpecSetConfigOptionSessionChecks(t *testing.T) {
	t.Parallel()
	agent, clientConn, _ := newSpecHarness(t, nil, nil)
	ctx := testContext(t)
	rootID := newRootWithChild(t, agent, clientConn, "child", &acp.SubagentSessionCapabilities{Cancel: &acp.SessionCancelCapabilities{}})
	if _, err := clientConn.SetConfigOption(ctx, acp.BooleanConfigValueRequest("child", "brave", true)); !errors.Is(err, acp.ErrorCodeInvalidParams) {
		t.Errorf("set_config_option for a child: got %v, want -32602", err)
	}
	_, err := clientConn.SetConfigOption(ctx, acp.BooleanConfigValueRequest("unknown", "brave", true))
	var acpError *acp.Error
	if !errors.As(err, &acpError) || acpError.Code != acp.ErrorCodeResourceNotFound || !strings.Contains(string(acpError.Data), `"sessionId":"unknown"`) {
		t.Errorf("set_config_option for an unknown session: got %v, want -32002 with data.sessionId", err)
	}
	if _, err := clientConn.SetConfigOption(ctx, acp.BooleanConfigValueRequest(rootID, "brave", true)); err != nil {
		t.Fatalf("set_config_option for an active session: %v", err)
	}
	if _, err := clientConn.CloseSession(ctx, &acp.CloseSessionRequest{SessionID: rootID}); err != nil {
		t.Fatal(err)
	}
	if _, err := clientConn.SetConfigOption(ctx, acp.BooleanConfigValueRequest(rootID, "brave", false)); !errors.Is(err, acp.ErrorCodeResourceNotFound) {
		t.Errorf("set_config_option for a closed session: got %v, want -32002", err)
	}
	if agent.called(acp.MethodSessionSetConfigOption, "child") || agent.called(acp.MethodSessionSetConfigOption, "unknown") {
		t.Error("set_config_option for a child or an unknown session reached the Agent")
	}
}

// TestSpecDeleteOfAnnouncedChild: session/delete that names an announced
// child of an active root gets -32602, and DeleteSession does not run.
func TestSpecDeleteOfAnnouncedChild(t *testing.T) {
	t.Parallel()
	agent, clientConn, _ := newSpecHarness(t, &Options{Capabilities: deleteCapabilities}, nil)
	ctx := testContext(t)
	newRootWithChild(t, agent, clientConn, "child", nil)
	if _, err := clientConn.DeleteSession(ctx, &acp.DeleteSessionRequest{SessionID: "child"}); !errors.Is(err, acp.ErrorCodeInvalidParams) {
		t.Errorf("delete of a child: got %v, want -32602", err)
	}
	if agent.called(acp.MethodSessionDelete, "child") {
		t.Error("DeleteSession ran for a child")
	}
}

// TestSpecDeleteUnknownSession: deleting a session that is not active on
// the connection runs DeleteSession (the Agent may still hold it), and a
// repeated delete succeeds too.
func TestSpecDeleteUnknownSession(t *testing.T) {
	t.Parallel()
	agent, clientConn, _ := newSpecHarness(t, &Options{Capabilities: deleteCapabilities}, nil)
	ctx := testContext(t)
	for range 2 {
		if _, err := clientConn.DeleteSession(ctx, &acp.DeleteSessionRequest{SessionID: "stored"}); err != nil {
			t.Fatal(err)
		}
	}
	if !agent.called(acp.MethodSessionDelete, "stored") {
		t.Error("DeleteSession did not run for a session that is not active")
	}
	// The connection keeps nothing for it: a prompt still gets -32002.
	if _, err := clientConn.Prompt(ctx, textPrompt("stored", "hi")); !errors.Is(err, acp.ErrorCodeResourceNotFound) {
		t.Errorf("prompt for a deleted session: got %v, want -32002", err)
	}
}

// TestSpecMalformedReplayFrom: a malformed replayFrom gets -32602 without
// running ResumeSession, also with lenient decoding; a custom cursor type
// reaches the Agent, which must reject it; null means no replay.
func TestSpecMalformedReplayFrom(t *testing.T) {
	t.Parallel()
	var mutex sync.Mutex
	var seen []string
	agent := &specAgentSessions{}
	agent.resume = func(ctx context.Context, request *acp.ResumeSessionRequest) (*acp.ResumeSessionResponse, error) {
		mutex.Lock()
		seen = append(seen, fmt.Sprintf("%T", request.ReplayFrom))
		mutex.Unlock()
		if request.ReplayFrom != nil {
			if _, ok := request.ReplayFrom.(*acp.ReplayFromStart); !ok {
				return nil, acp.InvalidParamsError("unsupported replayFrom")
			}
		}
		return &acp.ResumeSessionResponse{}, agent.conn.Session(request.SessionID).SyncState(ctx)
	}
	clientConn := newSpecRawClientSessions(t, agent, nil)
	for index, replayFrom := range []string{`{}`, `"start"`, `{"type":1}`, `[]`, `true`} {
		request := fmt.Sprintf(`{"jsonrpc":"2.0","id":%d,"method":"session/resume","params":{"sessionId":"x","cwd":"/w","replayFrom":%s}}`, 10+index, replayFrom)
		if got := clientConn.roundTrip(request); !strings.Contains(got, `"code":-32602`) {
			t.Errorf("replayFrom %s: got %s, want -32602", replayFrom, got)
		}
	}
	mutex.Lock()
	malformedSeen := len(seen)
	mutex.Unlock()
	if malformedSeen != 0 {
		t.Errorf("ResumeSession ran for a malformed replayFrom: %v", seen)
	}
	if got := clientConn.roundTrip(`{"jsonrpc":"2.0","id":20,"method":"session/resume","params":{"sessionId":"x","cwd":"/w","replayFrom":{"type":"_custom"}}}`); !strings.Contains(got, `"code":-32602`) {
		t.Errorf("custom replayFrom: got %s, want the Agent's -32602", got)
	}
	// A rejected cursor sends no replay_complete: the next line is the
	// answer to the next request.
	clientConn.send(`{"jsonrpc":"2.0","id":21,"method":"session/resume","params":{"sessionId":"x","cwd":"/w","replayFrom":null}}`)
	for {
		line := clientConn.receive()
		if strings.Contains(line, "replay_complete") {
			t.Fatalf("replay_complete for a resume without replay: %s", line)
		}
		if strings.Contains(line, `"id":21`) {
			if !strings.Contains(line, `"result"`) {
				t.Fatalf("resume with a null replayFrom: %s", line)
			}
			break
		}
	}
	mutex.Lock()
	defer mutex.Unlock()
	if want := []string{"*acp.OtherReplayFrom", "<nil>"}; strings.Join(seen, ",") != strings.Join(want, ",") {
		t.Errorf("ResumeSession saw %v, want %v", seen, want)
	}
}

// TestSpecNestedChildCascade: a grandchild that a child announces is a
// child session of the same root: the Client cannot prompt it or set its
// options, session/cancel reaches the Agent while it advertises cancel,
// and closing the root cancels its pending permission request before the
// close response and ends its sends.
func TestSpecNestedChildCascade(t *testing.T) {
	t.Parallel()
	permissionCtx := make(chan context.Context, 1)
	agent := &specAgentSessions{}
	_, clientConn, recorder := newAgentHarness(t, agent, func(conn Conn) { agent.conn = conn }, nil, nil)
	recorder.permissions = func(ctx context.Context, _ *acp.RequestPermissionRequest) (*acp.RequestPermissionResponse, error) {
		permissionCtx <- ctx
		<-ctx.Done()
		return nil, ctx.Err()
	}
	ctx := testContext(t)
	rootID := newRootWithChild(t, agent, clientConn, "child", nil)
	grandchild := &acp.SubagentUpdate{SessionID: "grandchild", Capabilities: acp.PatchValue(acp.SubagentSessionCapabilities{Cancel: &acp.SessionCancelCapabilities{}})}
	if err := agent.conn.Session("child").Update(ctx, grandchild); err != nil {
		t.Fatal(err)
	}
	if _, err := clientConn.Prompt(ctx, textPrompt("grandchild", "hi")); !errors.Is(err, acp.ErrorCodeInvalidParams) {
		t.Errorf("prompt for a grandchild: got %v, want -32602", err)
	}
	if _, err := clientConn.SetConfigOption(ctx, acp.BooleanConfigValueRequest("grandchild", "brave", true)); !errors.Is(err, acp.ErrorCodeInvalidParams) {
		t.Errorf("set_config_option for a grandchild: got %v, want -32602", err)
	}
	if err := clientConn.CancelSession(ctx, &acp.CancelSessionNotification{SessionID: "grandchild"}); err != nil {
		t.Fatal(err)
	}
	if _, err := clientConn.ListSessions(ctx, &acp.ListSessionsRequest{}); err != nil {
		t.Fatal(err)
	}
	if !agent.called(acp.MethodSessionCancel, "grandchild") {
		t.Error("session/cancel for a grandchild that advertises cancel did not reach the Agent")
	}
	permissionErr := make(chan error, 1)
	go func() {
		response, err := agent.conn.Session("grandchild").RequestPermission(ctx, &acp.RequestPermissionRequest{
			Title:   "Run it?",
			Subject: &acp.ToolCallPermissionSubject{ToolCall: acp.ToolCallUpdate{ToolCallID: "call_1"}},
			Options: []acp.PermissionOption{{OptionID: "allow", Name: "Allow", Kind: acp.PermissionOptionKindAllowOnce}},
		})
		if err == nil {
			if _, selected := response.Outcome.(*acp.SelectedPermissionOutcome); selected {
				err = nil
			} else {
				err = errors.New("not approved")
			}
		}
		permissionErr <- err
	}()
	pending := <-permissionCtx
	if _, err := clientConn.CloseSession(ctx, &acp.CloseSessionRequest{SessionID: rootID}); err != nil {
		t.Fatal(err)
	}
	if pending.Err() == nil {
		t.Error("the grandchild's permission request was not cancelled before the close response")
	}
	if err := <-permissionErr; err == nil {
		t.Error("the grandchild's permission request was approved after the close")
	}
	if err := agent.conn.Session("grandchild").Update(ctx, &acp.RunningStateUpdate{}); !errors.Is(err, ErrSessionClosed) {
		t.Errorf("update for a grandchild of a closed root: got %v, want ErrSessionClosed", err)
	}
}

// TestSpecNestedReplayMarkers: a replay that announces a child, which
// announces a grandchild, sends exactly one replay_complete on each
// session, each after the session's announcement and history, and the
// root's state snapshot after the root's marker.
func TestSpecNestedReplayMarkers(t *testing.T) {
	t.Parallel()
	agent := &specAgentSessions{}
	agent.resume = func(ctx context.Context, request *acp.ResumeSessionRequest) (*acp.ResumeSessionResponse, error) {
		session := agent.conn.Session(request.SessionID)
		history := []acp.SessionUpdate{
			&acp.AgentMessageChunk{MessageID: "r1", Content: acp.Text("root-old")},
			&acp.SubagentUpdate{SessionID: "child"},
		}
		if err := session.Replay(ctx, history); err != nil {
			return nil, err
		}
		return &acp.ResumeSessionResponse{}, session.SyncState(ctx)
	}
	histories := historyRecorder{
		"child": {
			&acp.AgentMessageChunk{MessageID: "c1", Content: acp.Text("child-old")},
			&acp.SubagentUpdate{SessionID: "grandchild"},
		},
		"grandchild": {&acp.AgentMessageChunk{MessageID: "g1", Content: acp.Text("grandchild-old")}},
	}
	observer := &sessionObserver{}
	_, clientConn, _ := newAgentHarness(t, agent, func(conn Conn) { agent.conn = conn }, &Options{Recorder: histories}, &client.Options{Observer: observer})
	ctx := testContext(t)
	if _, err := clientConn.ResumeSession(ctx, &acp.ResumeSessionRequest{SessionID: "root", Cwd: "/w", ReplayFrom: &acp.ReplayFromStart{}}); err != nil {
		t.Fatal(err)
	}
	events := observer.snapshot()
	position := func(event string) int {
		for index, current := range events {
			if current == event {
				return index
			}
		}
		t.Fatalf("no %q in %v", event, events)
		return -1
	}
	for _, sessionID := range []string{"root", "child", "grandchild"} {
		count := 0
		for _, event := range events {
			if event == sessionID+":*acp.ReplayComplete" {
				count++
			}
		}
		if count != 1 {
			t.Errorf("%s got %d replay_complete, want 1: %v", sessionID, count, events)
		}
	}
	order := []string{
		"root:agent_chunk(root-old)",
		"root:*acp.SubagentUpdate",
		"child:agent_chunk(child-old)",
		"child:*acp.SubagentUpdate",
		"grandchild:agent_chunk(grandchild-old)",
		"grandchild:*acp.ReplayComplete",
		"child:*acp.ReplayComplete",
		"root:*acp.ReplayComplete",
		"root:idle()",
	}
	for index := 1; index < len(order); index++ {
		if position(order[index-1]) > position(order[index]) {
			t.Errorf("%s came after %s: %v", order[index-1], order[index], events)
		}
	}
}

// TestSpecResumeWithoutReplaySendsNoMarker: a resume without replayFrom
// that announces a child sends no replay_complete, for the root or the
// child.
func TestSpecResumeWithoutReplaySendsNoMarker(t *testing.T) {
	t.Parallel()
	agent := &specAgentSessions{}
	agent.resume = func(ctx context.Context, request *acp.ResumeSessionRequest) (*acp.ResumeSessionResponse, error) {
		session := agent.conn.Session(request.SessionID)
		if err := session.Update(ctx, &acp.SubagentUpdate{SessionID: "child", State: acp.PatchValue[acp.StateUpdate](&acp.RunningStateUpdate{})}); err != nil {
			return nil, err
		}
		if err := agent.conn.Session("child").SyncState(ctx); err != nil {
			return nil, err
		}
		return &acp.ResumeSessionResponse{}, session.SyncState(ctx)
	}
	observer := &sessionObserver{}
	_, clientConn, _ := newAgentHarness(t, agent, func(conn Conn) { agent.conn = conn }, nil, &client.Options{Observer: observer})
	ctx := testContext(t)
	if _, err := clientConn.ResumeSession(ctx, &acp.ResumeSessionRequest{SessionID: "root", Cwd: "/w"}); err != nil {
		t.Fatal(err)
	}
	if _, err := clientConn.ListSessions(ctx, &acp.ListSessionsRequest{}); err != nil {
		t.Fatal(err)
	}
	got := strings.Join(observer.snapshot(), " | ")
	if strings.Contains(got, "ReplayComplete") {
		t.Errorf("replay_complete without replayFrom: %s", got)
	}
	if !strings.Contains(got, "root:idle()") {
		t.Errorf("no current state snapshot for the resumed session: %s", got)
	}
}

// TestSpecToolCallCancelForAnnouncedChild: tool_call/cancel and
// terminal/cancel can name a child that does not advertise cancel; the
// child's cancel capability is not needed.
func TestSpecToolCallCancelForAnnouncedChild(t *testing.T) {
	t.Parallel()
	agent, clientConn, _ := newSpecHarness(t, nil, nil)
	ctx := testContext(t)
	newRootWithChild(t, agent, clientConn, "child", nil)
	if _, err := clientConn.CancelToolCall(ctx, &acp.CancelToolCallRequest{SessionID: "child", ToolCallID: "call_1"}); err != nil {
		t.Errorf("tool_call/cancel for a child: %v", err)
	}
	if _, err := clientConn.CancelTerminal(ctx, &acp.CancelTerminalRequest{SessionID: "child", TerminalID: "term_1"}); err != nil {
		t.Errorf("terminal/cancel for a child: %v", err)
	}
}
