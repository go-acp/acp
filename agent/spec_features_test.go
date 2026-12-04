package agent

// Edge cases for permissions, elicitation and tool call controls, from the
// v2 spec pages tool-calls.mdx, elicitation.mdx and error.mdx.

import (
	"bufio"
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-acp/acp"
	"github.com/go-acp/acp/client"
	"github.com/go-acp/acp/transport"
)

// newRawFeatureAgent connects a client.Conn to raw lines on the Agent side and
// completes initialize with the given Client capabilities.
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

// specElicitationClient is a client.Handler with elicitation support whose
// behavior each test sets.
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

// newElicitationPair connects a test Agent to a Client that advertises the
// given elicitation capabilities, and creates a session.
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

// Regression (spec review 2026-12-02). Before the fix: Session.CreateElicitation sends a request that carries both
// sessionId and requestId, or requestId and toolCallId.
//
// elicitation.mdx: "Exactly one of `sessionId` or `requestId` **MUST** be
// present. Omit the unused field rather than sending `null`. With
// `requestId`, the Agent **MUST NOT** send `toolCallId`." The schema's
// ElicitationRequestScope also forbids both property names.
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

// Regression (spec review 2026-12-02). Before the fix: Session.CreateElicitation sends a mode that no capability can
// advertise (a custom `_` mode), so the Client must answer -32602.
//
// elicitation.mdx: "Agents **MUST NOT** request a mode the Client has not
// advertised." ElicitationCapabilities has only `form` and `url`.
func TestAgentElicitationUnadvertisedCustomMode(t *testing.T) {
	t.Parallel()
	handler := new(specElicitationClient)
	session, _ := newElicitationPair(t, &acp.ElicitationCapabilities{Form: &acp.ElicitationFormCapabilities{}, URL: &acp.ElicitationURLCapabilities{}}, handler)
	_, err := session.CreateElicitation(testContext(t), &acp.CreateElicitationRequest{Mode: "_com.example/voice", Message: "Say it"})
	if !errors.Is(err, acp.ErrNotSupported) {
		t.Fatalf("custom mode: got %v, want ErrNotSupported without sending", err)
	}
}

// Regression (spec review 2026-12-02). Before the fix: the SDK sends a second URL elicitation with the elicitationId of
// one that is still outstanding on the connection.
//
// elicitation.mdx: "The Agent **MUST** keep each `elicitationId` unique
// among outstanding URL elicitations on that Agent-Client connection".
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

// Regression (spec review 2026-12-02). Before the fix: Session.RequestPermission sends requests that break the
// spec's rules for options and command subjects.
//
// tool-calls.mdx: options "Must contain at least one option" (schema
// minItems 1); optionId "**MUST** be unique within the request"; for
// `type: "command"`, "`cwd` **MUST** be an absolute path".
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

// Regression (spec review 2026-12-02). Before the fix: the Client SDK passes a permission request with no options to the
// handler, which answered with an option that was never offered.
//
// tool-calls.mdx: options "Must contain at least one option." (schema
// minItems 1); error.mdx: "Malformed parameters and unsupported values get
// `-32602`."
func TestClientRejectsPermissionRequestWithoutOptions(t *testing.T) {
	t.Parallel()
	_, raw := newRawFeatureAgent(t, newRecorder(), nil)
	got := raw.roundTrip(`{"jsonrpc":"2.0","id":"p1","method":"session/request_permission","params":{"sessionId":"s","title":"Run?","options":[]}}`)
	if !strings.Contains(got, `"code":-32602`) {
		t.Fatalf("got %s, want -32602", got)
	}
}

// Regression (spec review 2026-12-02). Before the fix: the Client SDK passes elicitation requests with an invalid scope to
// the handler.
//
// elicitation.mdx: "Exactly one of `sessionId` or `requestId` **MUST** be
// present." "With `requestId`, the Agent **MUST NOT** send `toolCallId`."
// The schema's ElicitationFormMode is a oneOf of the session scope and the
// request scope, so such params are invalid: -32602 (error.mdx).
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

// Regression (spec review 2026-12-02). Before the fix: the Client SDK passes forms that no Client can render to the
// handler, instead of answering -32602.
//
// elicitation.mdx: "If a Client cannot render a form, it **MUST** respond
// with `-32602` (Invalid params), not `decline` or `cancel` ... This
// includes ... a `required` entry with no matching property, and a
// property that sets both `enum` and `oneOf`." Both checks are structural;
// the SDK already answers -32602 for an unadvertised mode.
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

// elicitation.mdx: "a Client with no `elicitation` capability (omitted or
// `null`) responds with `-32601` ... A Client that advertised
// `elicitation` but not the requested mode responds with `-32602`", and
// "`{}` and `{"form":null,"url":null}` advertise no supported modes".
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

// tool-calls.mdx: "When the Agent cancels a pending permission request with
// `$/cancel_request` ... the Client **SHOULD** dismiss the prompt and
// answer with the `"cancelled"` outcome"; elicitation.mdx: "A Client that
// receives `$/cancel_request` for a pending elicitation **SHOULD** dismiss
// it and answer with the `cancel` action." Checked on the wire.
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

// tool-calls.mdx: "Custom or future subject types may appear. Clients that
// do not understand a subject **SHOULD** preserve it when proxying". The
// handler gets the raw subject.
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

// elicitation.mdx: "Clients **MUST** ignore unknown or already-completed
// IDs." The SDK does not track URL elicitations: it hands every
// elicitation/complete to the handler, which must do the filtering. The
// ElicitationHandler documentation does not say so.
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

// tool-calls.mdx: "If no option matches, or the Agent does not understand
// the selected kind or the outcome, it **MUST NOT** treat the response as
// approval." A custom outcome reaches the Agent as not selected.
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

// cancellerAgent is a test Agent that implements tool call and terminal
// cancellation and records the calls.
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

// Regression (spec review 2026-12-02). Before the fix: the SDK passes tool_call/cancel and terminal/cancel for a session
// that does not exist (or was closed) to the Agent's handler, while it
// answers -32002 itself for session/prompt and session/set_config_option.
//
// error.mdx: "If a session-scoped request names a session that does not
// exist or is not active on the connection, the Agent **MUST** respond
// with `-32002` and set `data.sessionId` to the requested ID. ... This
// applies to `session/prompt`, `session/set_config_option`,
// `tool_call/cancel`, and `terminal/cancel`".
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

// subagents.mdx, restricted methods: `tool_call/cancel` and
// `terminal/cancel` may name a child "Only while that tool call or
// terminal advertises its own `capabilities.cancel`. The child's `cancel`
// capability is not needed". Both reach the handler for an active session
// and for an announced child without the child's cancel capability.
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
	// A round trip so that the Agent has recorded the announcement.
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

// An accepted URL elicitation stays outstanding until elicitation/complete:
// its ID cannot be used again before that. A declined one ends at once.
//
// elicitation.mdx: "The Agent MUST keep each elicitationId unique among
// outstanding URL elicitations", and accept "only means consent to open
// the URL".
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

// Regression (spec review 2026-12-02). Before the fix: elicitation/complete
// from one session, or the late release of a closed session's elicitation,
// removes the reservation that another session now holds for the same ID.
// The ID can then be sent twice while it is outstanding.
//
// elicitation.mdx: "The Agent MUST keep each elicitationId unique among
// outstanding URL elicitations".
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

	// A late release of an old reservation keeps the new one.
	conn := internals(first.Conn())
	old, err := conn.reserveURLElicitation("y", first.ID())
	if err != nil {
		t.Fatal(err)
	}
	conn.mutex.Lock()
	delete(conn.urlElicitations, "y") // as the close of the first session does
	conn.mutex.Unlock()
	if _, err := conn.reserveURLElicitation("y", second.ID()); err != nil {
		t.Fatal(err)
	}
	conn.releaseURLElicitation("y", old)
	if _, err := conn.reserveURLElicitation("y", second.ID()); err == nil {
		t.Fatal("a late release removed the reservation of another session")
	}
}
