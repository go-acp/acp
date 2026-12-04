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

func TestSpecItemCancelForChildOfClosedRoot(t *testing.T) {
	t.Parallel()
	agent, clientConn, _ := newSpecHarness(t, nil, nil)
	ctx := testContext(t)
	rootID := newRootWithChild(t, agent, clientConn, "child", nil)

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

	listing := &specAgentSessions{list: agent.list}
	_, goClient, _ := newAgentHarness(t, listing, func(conn Conn) { listing.conn = conn }, nil, nil)
	if _, err := goClient.ListSessions(testContext(t), &acp.ListSessionsRequest{}); err != nil {
		t.Errorf("ClientConn.ListSessions against a nil ListSessions response: %v", err)
	}
}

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

type deletingServingAgent struct {
	*servingAgent
}

func (deletingServingAgent) DeleteSession(context.Context, *acp.DeleteSessionRequest) (*acp.DeleteSessionResponse, error) {
	return &acp.DeleteSessionResponse{}, nil
}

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
			continue
		}
		if _, err := clientConn.Prompt(ctx, textPrompt(named, "hi")); err != nil {
			t.Errorf("a subagent_update on %s that names the active root %s made it a child: prompt got %v", first.SessionID, named, err)
		}
	}
}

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

	if _, err := clientConn.Prompt(ctx, textPrompt("stored", "hi")); !errors.Is(err, acp.ErrorCodeResourceNotFound) {
		t.Errorf("prompt for a deleted session: got %v, want -32002", err)
	}
}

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
