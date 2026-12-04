package agent

import (
	"bufio"
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-acp/acp"
	"github.com/go-acp/acp/client"
	"github.com/go-acp/acp/transport"
)

func newRawFeatureAgent(t *testing.T, handler client.Handler, capabilities *acp.ClientCapabilities) (client.Conn, *rawClient) {
	t.Helper()
	clientTransport, agentTransport := newPipeTransports()
	clientConn := client.New(transport.NewStream(clientTransport, nil), handler, &client.Options{StrictDecoding: true})
	scanner := bufio.NewScanner(agentTransport)
	scanner.Buffer(nil, 1<<20)
	raw := &rawClient{t: t, writer: agentTransport, scanner: scanner}
	t.Cleanup(func() {
		_ = clientConn.Close()
		_ = agentTransport.Close()
	})
	initialized := make(chan error, 1)
	go func() {
		_, err := clientConn.Initialize(testContext(t), &acp.InitializeRequest{Info: acp.Implementation{Name: "c", Version: "1"}, Capabilities: capabilities})
		initialized <- err
	}()
	var request struct {
		ID jsontext.Value `json:"id"`
	}
	if err := json.Unmarshal([]byte(raw.receive()), &request); err != nil {
		t.Fatal(err)
	}
	raw.send(`{"jsonrpc":"2.0","id":` + string(request.ID) + `,"result":{"protocolVersion":2,"info":{"name":"a","version":"1"},"capabilities":{"session":{}}}}`)
	if err := <-initialized; err != nil {
		t.Fatal(err)
	}
	return clientConn, raw
}

type specElicitationClient struct {
	nopClientHandler
	create    func(ctx context.Context, request *acp.CreateElicitationRequest) (*acp.CreateElicitationResponse, error)
	completed chan *acp.CompleteElicitationNotification

	mutex    sync.Mutex
	requests []*acp.CreateElicitationRequest
}

func (c *specElicitationClient) CreateElicitation(ctx context.Context, request *acp.CreateElicitationRequest) (*acp.CreateElicitationResponse, error) {
	c.mutex.Lock()
	c.requests = append(c.requests, request)
	c.mutex.Unlock()
	if c.create != nil {
		return c.create(ctx, request)
	}
	return &acp.CreateElicitationResponse{Action: acp.ElicitationActionDecline}, nil
}

func (c *specElicitationClient) CompleteElicitation(_ context.Context, notification *acp.CompleteElicitationNotification) {
	if c.completed != nil {
		c.completed <- notification
	}
}

func (c *specElicitationClient) received() []*acp.CreateElicitationRequest {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	return append([]*acp.CreateElicitationRequest(nil), c.requests...)
}

func newElicitationPair(t *testing.T, capabilities *acp.ElicitationCapabilities, handler *specElicitationClient) (Session, client.Conn) {
	t.Helper()
	clientTransport, agentTransport := newPipeTransports()
	agent := newTestAgent()
	agent.conn = New(transport.NewStream(agentTransport, nil), &Options{Info: acp.Implementation{Name: "a", Version: "1"}, StrictDecoding: true})
	served := make(chan error, 1)
	go func() { served <- serveHandler(agent.conn, agent) }()
	clientConn := client.New(transport.NewStream(clientTransport, nil), handler, &client.Options{StrictDecoding: true})
	t.Cleanup(func() {
		close(agent.unblock)
		_ = clientConn.Close()
		if err := <-served; err != nil {
			t.Errorf("Serve: %v", err)
		}
	})
	ctx := testContext(t)
	if _, err := clientConn.Initialize(ctx, &acp.InitializeRequest{
		Info:         acp.Implementation{Name: "c", Version: "1"},
		Capabilities: &acp.ClientCapabilities{Elicitation: capabilities},
	}); err != nil {
		t.Fatal(err)
	}
	session, err := clientConn.NewSession(ctx, &acp.NewSessionRequest{Cwd: "/w"})
	if err != nil {
		t.Fatal(err)
	}
	return agent.conn.Session(session.SessionID), clientConn
}

func formRequest() *acp.CreateElicitationRequest {
	return &acp.CreateElicitationRequest{
		Mode:    acp.ElicitationModeForm,
		Message: "Pick",
		RequestedSchema: &acp.ElicitationSchema{
			Type:       acp.ElicitationSchemaTypeObject,
			Properties: map[string]acp.ElicitationPropertySchema{"name": &acp.StringPropertySchema{}},
		},
	}
}

func TestAgentElicitationScopeIsExclusive(t *testing.T) {
	t.Parallel()
	handler := new(specElicitationClient)
	session, _ := newElicitationPair(t, &acp.ElicitationCapabilities{Form: &acp.ElicitationFormCapabilities{}}, handler)
	ctx := testContext(t)

	both := formRequest()
	both.SessionID = session.ID()
	both.RequestID = acp.NumberRequestID(1)
	if _, err := session.CreateElicitation(ctx, both); err == nil {
		t.Errorf("sessionId and requestId together: sent, want an error before sending")
	}

	withToolCall := formRequest()
	withToolCall.RequestID = acp.NumberRequestID(1)
	withToolCall.ToolCallID = "call_1"
	if _, err := session.CreateElicitation(ctx, withToolCall); err == nil {
		t.Errorf("requestId with toolCallId: sent, want an error before sending")
	}
	for _, request := range handler.received() {
		t.Logf("the Client received sessionId=%q requestId=%v toolCallId=%q", request.SessionID, request.RequestID, request.ToolCallID)
	}
}

func TestAgentElicitationUnadvertisedCustomMode(t *testing.T) {
	t.Parallel()
	handler := new(specElicitationClient)
	session, _ := newElicitationPair(t, &acp.ElicitationCapabilities{Form: &acp.ElicitationFormCapabilities{}, URL: &acp.ElicitationURLCapabilities{}}, handler)
	_, err := session.CreateElicitation(testContext(t), &acp.CreateElicitationRequest{Mode: "_com.example/voice", Message: "Say it"})
	if !errors.Is(err, acp.ErrNotSupported) {
		t.Fatalf("custom mode: got %v, want ErrNotSupported without sending", err)
	}
}

func TestAgentElicitationURLIDIsUnique(t *testing.T) {
	t.Parallel()
	firstSeen := make(chan struct{})
	handler := &specElicitationClient{create: func(ctx context.Context, request *acp.CreateElicitationRequest) (*acp.CreateElicitationResponse, error) {
		if request.Message == "first" {
			close(firstSeen)
			<-ctx.Done()
			return nil, ctx.Err()
		}
		return &acp.CreateElicitationResponse{Action: acp.ElicitationActionDecline}, nil
	}}
	session, _ := newElicitationPair(t, &acp.ElicitationCapabilities{URL: &acp.ElicitationURLCapabilities{}}, handler)
	ctx := testContext(t)
	firstCtx, cancelFirst := context.WithCancel(ctx)
	firstDone := make(chan struct{})
	go func() {
		defer close(firstDone)
		_, _ = session.CreateElicitation(firstCtx, &acp.CreateElicitationRequest{Mode: acp.ElicitationModeURL, Message: "first", ElicitationID: "oauth", URL: "https://example.com/a"})
	}()
	select {
	case <-firstSeen:
	case <-ctx.Done():
		t.Fatal("first elicitation not received")
	}
	_, err := session.CreateElicitation(ctx, &acp.CreateElicitationRequest{Mode: acp.ElicitationModeURL, Message: "second", ElicitationID: "oauth", URL: "https://example.com/b"})
	cancelFirst()
	<-firstDone
	if err == nil {
		t.Fatalf("a second outstanding URL elicitation with the same elicitationId was sent; the Client received %d requests", len(handler.received()))
	}
}

func TestAgentPermissionRequestValidation(t *testing.T) {
	t.Parallel()
	h := newHarness(t, nil)
	sessionID := h.newSession(t)
	session := h.agent.conn.Session(sessionID)
	allow := acp.PermissionOption{OptionID: "allow", Name: "Allow", Kind: acp.PermissionOptionKindAllowOnce}
	reject := acp.PermissionOption{OptionID: "allow", Name: "Reject", Kind: acp.PermissionOptionKindRejectOnce}
	tests := []struct {
		name    string
		request *acp.RequestPermissionRequest
	}{
		{"no options", &acp.RequestPermissionRequest{Title: "Run?", Options: []acp.PermissionOption{}}},
		{"duplicate optionId", &acp.RequestPermissionRequest{Title: "Run?", Options: []acp.PermissionOption{allow, reject}}},
		{"relative command cwd", &acp.RequestPermissionRequest{Title: "Run?", Subject: &acp.CommandPermissionSubject{Command: "make", Cwd: "relative/dir"}, Options: []acp.PermissionOption{allow}}},
	}
	for _, test := range tests {
		response, err := session.RequestPermission(testContext(t), test.request)
		if err == nil {
			selected, _ := response.Selected()
			t.Errorf("%s: sent and answered %q, want an error before sending", test.name, selected)
		}
	}
}

func TestClientRejectsPermissionRequestWithoutOptions(t *testing.T) {
	t.Parallel()
	_, raw := newRawFeatureAgent(t, newRecorder(), nil)
	got := raw.roundTrip(`{"jsonrpc":"2.0","id":"p1","method":"session/request_permission","params":{"sessionId":"s","title":"Run?","options":[]}}`)
	if !strings.Contains(got, `"code":-32602`) {
		t.Fatalf("got %s, want -32602", got)
	}
}

func TestClientRejectsInvalidElicitationScope(t *testing.T) {
	t.Parallel()
	handler := new(specElicitationClient)
	_, raw := newRawFeatureAgent(t, handler, &acp.ClientCapabilities{Elicitation: &acp.ElicitationCapabilities{Form: &acp.ElicitationFormCapabilities{}}})
	schema := `"requestedSchema":{"type":"object","properties":{"name":{"type":"string"}}}`
	tests := []struct {
		name  string
		scope string
	}{
		{"both", `"sessionId":"s","requestId":3`},
		{"neither", ``},
		{"requestId with toolCallId", `"requestId":3,"toolCallId":"c"`},
	}
	for index, test := range tests {
		params := `{"mode":"form","message":"m",` + schema
		if test.scope != "" {
			params += "," + test.scope
		}
		params += "}"
		id := string(rune('a' + index))
		got := raw.roundTrip(`{"jsonrpc":"2.0","id":"` + id + `","method":"elicitation/create","params":` + params + `}`)
		if !strings.Contains(got, `"code":-32602`) {
			t.Errorf("%s: got %s, want -32602", test.name, got)
		}
	}
}

func TestClientRejectsUnrenderableForm(t *testing.T) {
	t.Parallel()
	handler := new(specElicitationClient)
	_, raw := newRawFeatureAgent(t, handler, &acp.ClientCapabilities{Elicitation: &acp.ElicitationCapabilities{Form: &acp.ElicitationFormCapabilities{}}})
	tests := []struct {
		name   string
		schema string
	}{
		{"required without property", `{"type":"object","properties":{"name":{"type":"string"}},"required":["age"]}`},
		{"enum and oneOf", `{"type":"object","properties":{"pick":{"type":"string","enum":["a"],"oneOf":[{"const":"a","title":"A"}]}}}`},
	}
	for index, test := range tests {
		id := string(rune('a' + index))
		got := raw.roundTrip(`{"jsonrpc":"2.0","id":"` + id + `","method":"elicitation/create","params":{"sessionId":"s","mode":"form","message":"m","requestedSchema":` + test.schema + `}}`)
		if !strings.Contains(got, `"code":-32602`) {
			t.Errorf("%s: got %s, want -32602", test.name, got)
		}
	}
}

func TestClientElicitationModeGating(t *testing.T) {
	t.Parallel()
	form := `"requestedSchema":{"type":"object","properties":{}}`
	t.Run("no capability", func(t *testing.T) {
		t.Parallel()
		_, raw := newRawFeatureAgent(t, new(specElicitationClient), nil)
		got := raw.roundTrip(`{"jsonrpc":"2.0","id":1,"method":"elicitation/create","params":{"sessionId":"s","mode":"form","message":"m",` + form + `}}`)
		if !strings.Contains(got, `"code":-32601`) {
			t.Fatalf("got %s, want -32601", got)
		}
	})
	t.Run("no modes", func(t *testing.T) {
		t.Parallel()
		handler := new(specElicitationClient)
		_, raw := newRawFeatureAgent(t, handler, &acp.ClientCapabilities{Elicitation: &acp.ElicitationCapabilities{}})
		for _, params := range []string{
			`{"sessionId":"s","mode":"form","message":"m",` + form + `}`,
			`{"sessionId":"s","mode":"url","message":"m","elicitationId":"e","url":"https://example.com"}`,
			`{"sessionId":"s","mode":"_com.example/voice","message":"m"}`,
		} {
			got := raw.roundTrip(`{"jsonrpc":"2.0","id":2,"method":"elicitation/create","params":` + params + `}`)
			if !strings.Contains(got, `"code":-32602`) {
				t.Errorf("%s: got %s, want -32602", params, got)
			}
		}
		if len(handler.received()) != 0 {
			t.Fatal("the handler saw a request for a mode that was not advertised")
		}
	})
	t.Run("form only", func(t *testing.T) {
		t.Parallel()
		_, raw := newRawFeatureAgent(t, new(specElicitationClient), &acp.ClientCapabilities{Elicitation: &acp.ElicitationCapabilities{Form: &acp.ElicitationFormCapabilities{}}})
		if got := raw.roundTrip(`{"jsonrpc":"2.0","id":3,"method":"elicitation/create","params":{"sessionId":"s","mode":"url","message":"m","elicitationId":"e","url":"https://example.com"}}`); !strings.Contains(got, `"code":-32602`) {
			t.Fatalf("url: got %s, want -32602", got)
		}
		if got := raw.roundTrip(`{"jsonrpc":"2.0","id":4,"method":"elicitation/create","params":{"sessionId":"s","mode":"form","message":"m",` + form + `}}`); !strings.Contains(got, `"action":"decline"`) {
			t.Fatalf("form: got %s, want the handler's decline", got)
		}
	})
}

func TestClientAnswersCancelledRequests(t *testing.T) {
	t.Parallel()
	waiting := make(chan struct{}, 2)
	permissions := newRecorder()
	permissions.permissions = func(ctx context.Context, _ *acp.RequestPermissionRequest) (*acp.RequestPermissionResponse, error) {
		waiting <- struct{}{}
		<-ctx.Done()
		return nil, ctx.Err()
	}
	handler := &struct {
		*recorder
		*specElicitationClient
	}{permissions, &specElicitationClient{create: func(ctx context.Context, _ *acp.CreateElicitationRequest) (*acp.CreateElicitationResponse, error) {
		waiting <- struct{}{}
		<-ctx.Done()
		return nil, ctx.Err()
	}}}
	_, raw := newRawFeatureAgent(t, handler, &acp.ClientCapabilities{Elicitation: &acp.ElicitationCapabilities{Form: &acp.ElicitationFormCapabilities{}}})
	raw.send(`{"jsonrpc":"2.0","id":"p","method":"session/request_permission","params":{"sessionId":"s","title":"Run?","options":[{"optionId":"a","name":"Allow","kind":"allow_once"}]}}`)
	<-waiting
	if got := raw.roundTrip(`{"jsonrpc":"2.0","method":"$/cancel_request","params":{"requestId":"p"}}`); !strings.Contains(got, `"id":"p","result":{"outcome":{"outcome":"cancelled"}}`) {
		t.Fatalf("permission: got %s", got)
	}
	raw.send(`{"jsonrpc":"2.0","id":"e","method":"elicitation/create","params":{"sessionId":"s","mode":"form","message":"m","requestedSchema":{"type":"object","properties":{}}}}`)
	<-waiting
	if got := raw.roundTrip(`{"jsonrpc":"2.0","method":"$/cancel_request","params":{"requestId":"e"}}`); !strings.Contains(got, `"id":"e","result":{"action":"cancel"}`) {
		t.Fatalf("elicitation: got %s", got)
	}
}

func TestClientPreservesCustomPermissionSubject(t *testing.T) {
	t.Parallel()
	got := make(chan *acp.RequestPermissionRequest, 1)
	recorder := newRecorder()
	recorder.permissions = func(_ context.Context, request *acp.RequestPermissionRequest) (*acp.RequestPermissionResponse, error) {
		got <- request
		return &acp.RequestPermissionResponse{Outcome: &acp.CancelledPermissionOutcome{}}, nil
	}
	_, raw := newRawFeatureAgent(t, recorder, nil)
	answer := raw.roundTrip(`{"jsonrpc":"2.0","id":1,"method":"session/request_permission","params":{"sessionId":"s","title":"Deploy?","subject":{"type":"_com.example/deploy","target":"prod"},"options":[{"optionId":"go","name":"Go","kind":"_com.example/deploy_now"}]}}`)
	if !strings.Contains(answer, `"outcome":"cancelled"`) {
		t.Fatalf("answer %s", answer)
	}
	request := <-got
	subject, ok := request.Subject.(*acp.OtherRequestPermissionSubject)
	if !ok || subject.Type != "_com.example/deploy" || !strings.Contains(string(subject.Raw), `"target":"prod"`) {
		t.Fatalf("subject %#v", request.Subject)
	}
	if request.Options[0].Kind != "_com.example/deploy_now" {
		t.Fatalf("custom kind lost: %q", request.Options[0].Kind)
	}
}

func TestClientAcceptsCommandCwdOfAnyOS(t *testing.T) {
	t.Parallel()
	recorder := newRecorder()
	recorder.permissions = func(context.Context, *acp.RequestPermissionRequest) (*acp.RequestPermissionResponse, error) {
		return &acp.RequestPermissionResponse{Outcome: &acp.CancelledPermissionOutcome{}}, nil
	}
	_, raw := newRawFeatureAgent(t, recorder, nil)
	tests := map[string]string{
		`/home/u`:           `"outcome":"cancelled"`,
		`C:\\work`:          `"outcome":"cancelled"`,
		`d:/work`:           `"outcome":"cancelled"`,
		`\\\\server\\share`: `"outcome":"cancelled"`,
		`work/dir`:          `"code":-32602`,
		`C:work`:            `"code":-32602`,
	}
	id := 0
	for cwd, want := range tests {
		id++
		request := fmt.Sprintf(`{"jsonrpc":"2.0","id":%d,"method":"session/request_permission","params":{"sessionId":"s","title":"Run?","subject":{"type":"command","command":"ls","cwd":"%s"},"options":[{"optionId":"a","name":"Allow","kind":"allow_once"}]}}`, id, cwd)
		if got := raw.roundTrip(request); !strings.Contains(got, want) {
			t.Errorf("cwd %s: got %s, want %s", cwd, got, want)
		}
	}
}

func TestClientForwardsUnknownElicitationComplete(t *testing.T) {
	t.Parallel()
	handler := &specElicitationClient{completed: make(chan *acp.CompleteElicitationNotification, 1)}
	_, raw := newRawFeatureAgent(t, handler, &acp.ClientCapabilities{Elicitation: &acp.ElicitationCapabilities{Form: &acp.ElicitationFormCapabilities{}}})
	raw.send(`{"jsonrpc":"2.0","method":"elicitation/complete","params":{"elicitationId":"never-issued"}}`)
	select {
	case notification := <-handler.completed:
		if notification.ElicitationID != "never-issued" {
			t.Fatalf("got %q", notification.ElicitationID)
		}
	case <-time.After(testTimeout):
		t.Fatal("the handler did not get the notification")
	}
}

func TestAgentCustomPermissionOutcomeIsNotSelected(t *testing.T) {
	t.Parallel()
	h := newHarness(t, nil)
	h.recorder.permissions = func(context.Context, *acp.RequestPermissionRequest) (*acp.RequestPermissionResponse, error) {
		return &acp.RequestPermissionResponse{Outcome: &acp.OtherRequestPermissionOutcome{Type: "_com.example/deferred"}}, nil
	}
	sessionID := h.newSession(t)
	response, err := h.agent.conn.Session(sessionID).RequestPermission(testContext(t), &acp.RequestPermissionRequest{
		Title:   "Run?",
		Options: []acp.PermissionOption{{OptionID: "allow", Name: "Allow", Kind: acp.PermissionOptionKindAllowOnce}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := response.Selected(); ok {
		t.Fatal("a custom outcome must not be a selection")
	}
	if outcome, ok := response.Outcome.(*acp.OtherRequestPermissionOutcome); !ok || outcome.Type != "_com.example/deferred" {
		t.Fatalf("outcome %#v", response.Outcome)
	}
}

type cancellerAgent struct {
	*testAgent
	mutex     sync.Mutex
	toolCalls []acp.SessionID
	terminals []acp.SessionID
}

func (a *cancellerAgent) CancelToolCall(_ context.Context, request *acp.CancelToolCallRequest) (*acp.CancelToolCallResponse, error) {
	a.mutex.Lock()
	defer a.mutex.Unlock()
	a.toolCalls = append(a.toolCalls, request.SessionID)
	return &acp.CancelToolCallResponse{}, nil
}

func (a *cancellerAgent) CancelTerminal(_ context.Context, request *acp.CancelTerminalRequest) (*acp.CancelTerminalResponse, error) {
	a.mutex.Lock()
	defer a.mutex.Unlock()
	a.terminals = append(a.terminals, request.SessionID)
	return &acp.CancelTerminalResponse{}, nil
}

func newCancellerHarness(t *testing.T) (*cancellerAgent, client.Conn) {
	t.Helper()
	clientTransport, agentTransport := newPipeTransports()
	agent := &cancellerAgent{testAgent: newTestAgent()}
	agent.conn = New(transport.NewStream(agentTransport, nil), &Options{Info: acp.Implementation{Name: "a", Version: "1"}, StrictDecoding: true})
	served := make(chan error, 1)
	go func() { served <- serveHandler(agent.conn, agent) }()
	clientConn := client.New(transport.NewStream(clientTransport, nil), newRecorder(), &client.Options{StrictDecoding: true})
	t.Cleanup(func() {
		close(agent.unblock)
		_ = clientConn.Close()
		if err := <-served; err != nil {
			t.Errorf("Serve: %v", err)
		}
	})
	if _, err := clientConn.Initialize(testContext(t), &acp.InitializeRequest{Info: acp.Implementation{Name: "c", Version: "1"}}); err != nil {
		t.Fatal(err)
	}
	return agent, clientConn
}

func TestCancelControlsForUnknownSession(t *testing.T) {
	t.Parallel()
	agent, clientConn := newCancellerHarness(t)
	ctx := testContext(t)
	if _, err := clientConn.CancelToolCall(ctx, &acp.CancelToolCallRequest{SessionID: "missing", ToolCallID: "c"}); !errors.Is(err, acp.ErrorCodeResourceNotFound) {
		t.Errorf("tool_call/cancel for an unknown session: got %v, want -32002", err)
	}
	if _, err := clientConn.CancelTerminal(ctx, &acp.CancelTerminalRequest{SessionID: "missing", TerminalID: "t"}); !errors.Is(err, acp.ErrorCodeResourceNotFound) {
		t.Errorf("terminal/cancel for an unknown session: got %v, want -32002", err)
	}
	session, err := clientConn.NewSession(ctx, &acp.NewSessionRequest{Cwd: "/w"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := clientConn.CloseSession(ctx, &acp.CloseSessionRequest{SessionID: session.SessionID}); err != nil {
		t.Fatal(err)
	}
	if _, err := clientConn.CancelToolCall(ctx, &acp.CancelToolCallRequest{SessionID: session.SessionID, ToolCallID: "c"}); !errors.Is(err, acp.ErrorCodeResourceNotFound) {
		t.Errorf("tool_call/cancel for a closed session: got %v, want -32002", err)
	}
	agent.mutex.Lock()
	defer agent.mutex.Unlock()
	if len(agent.toolCalls) != 0 || len(agent.terminals) != 0 {
		t.Errorf("the handler ran for sessions that are not active: tool calls %v, terminals %v", agent.toolCalls, agent.terminals)
	}
}

func TestCancelControlsReachHandlerForActiveAndChild(t *testing.T) {
	t.Parallel()
	agent, clientConn := newCancellerHarness(t)
	ctx := testContext(t)
	session, err := clientConn.NewSession(ctx, &acp.NewSessionRequest{Cwd: "/w"})
	if err != nil {
		t.Fatal(err)
	}
	if err := agent.conn.Session(session.SessionID).Update(ctx, &acp.SubagentUpdate{SessionID: "child"}); err != nil {
		t.Fatal(err)
	}

	if _, err := clientConn.ListSessions(ctx, &acp.ListSessionsRequest{}); err != nil {
		t.Fatal(err)
	}
	for _, sessionID := range []acp.SessionID{session.SessionID, "child"} {
		if _, err := clientConn.CancelToolCall(ctx, &acp.CancelToolCallRequest{SessionID: sessionID, ToolCallID: "c"}); err != nil {
			t.Errorf("tool_call/cancel for %s: %v", sessionID, err)
		}
		if _, err := clientConn.CancelTerminal(ctx, &acp.CancelTerminalRequest{SessionID: sessionID, TerminalID: "t"}); err != nil {
			t.Errorf("terminal/cancel for %s: %v", sessionID, err)
		}
	}
	agent.mutex.Lock()
	defer agent.mutex.Unlock()
	if len(agent.toolCalls) != 2 || len(agent.terminals) != 2 {
		t.Fatalf("handler calls: tool calls %v, terminals %v", agent.toolCalls, agent.terminals)
	}
}

func TestAgentAcceptedURLElicitationStaysOutstanding(t *testing.T) {
	t.Parallel()
	handler := &specElicitationClient{create: func(_ context.Context, request *acp.CreateElicitationRequest) (*acp.CreateElicitationResponse, error) {
		if request.Message == "decline" {
			return &acp.CreateElicitationResponse{Action: acp.ElicitationActionDecline}, nil
		}
		return &acp.CreateElicitationResponse{Action: acp.ElicitationActionAccept}, nil
	}}
	session, _ := newElicitationPair(t, &acp.ElicitationCapabilities{URL: &acp.ElicitationURLCapabilities{}}, handler)
	ctx := testContext(t)
	create := func(message string, elicitationID acp.ElicitationID) error {
		_, err := session.CreateElicitation(ctx, &acp.CreateElicitationRequest{Mode: acp.ElicitationModeURL, Message: message, ElicitationID: elicitationID, URL: "https://example.com"})
		return err
	}
	if err := create("decline", "a"); err != nil {
		t.Fatal(err)
	}
	if err := create("decline", "a"); err != nil {
		t.Fatalf("a declined ID is not outstanding: %v", err)
	}
	if err := create("accept", "b"); err != nil {
		t.Fatal(err)
	}
	if err := create("accept", "b"); err == nil {
		t.Fatal("an accepted ID was used again before elicitation/complete")
	}
	if err := session.CompleteElicitation(ctx, &acp.CompleteElicitationNotification{ElicitationID: "b"}); err != nil {
		t.Fatal(err)
	}
	if err := create("accept", "b"); err != nil {
		t.Fatalf("the ID is still reserved after elicitation/complete: %v", err)
	}
}

func TestAgentURLElicitationReservationHasOneOwner(t *testing.T) {
	t.Parallel()
	handler := &specElicitationClient{create: func(context.Context, *acp.CreateElicitationRequest) (*acp.CreateElicitationResponse, error) {
		return &acp.CreateElicitationResponse{Action: acp.ElicitationActionAccept}, nil
	}}
	first, clientConn := newElicitationPair(t, &acp.ElicitationCapabilities{URL: &acp.ElicitationURLCapabilities{}}, handler)
	ctx := testContext(t)
	created, err := clientConn.NewSession(ctx, &acp.NewSessionRequest{Cwd: "/w"})
	if err != nil {
		t.Fatal(err)
	}
	second := first.Conn().Session(created.SessionID)
	request := func() *acp.CreateElicitationRequest {
		return &acp.CreateElicitationRequest{Mode: acp.ElicitationModeURL, Message: "m", ElicitationID: "x", URL: "https://example.com"}
	}
	if _, err := first.CreateElicitation(ctx, request()); err != nil {
		t.Fatal(err)
	}
	if err := second.CompleteElicitation(ctx, &acp.CompleteElicitationNotification{ElicitationID: "x"}); err != nil {
		t.Fatal(err)
	}
	if _, err := second.CreateElicitation(ctx, request()); err == nil {
		t.Fatal("elicitation/complete from another session released the ID")
	}

	conn := internals(first.Conn())
	old, err := conn.reserveURLElicitation("y", first.ID())
	if err != nil {
		t.Fatal(err)
	}
	conn.mutex.Lock()
	delete(conn.urlElicitations, "y")
	conn.mutex.Unlock()
	if _, err := conn.reserveURLElicitation("y", second.ID()); err != nil {
		t.Fatal(err)
	}
	conn.releaseURLElicitation("y", old)
	if _, err := conn.reserveURLElicitation("y", second.ID()); err == nil {
		t.Fatal("a late release removed the reservation of another session")
	}
}
