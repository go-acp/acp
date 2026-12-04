package agent

import (
	"bufio"
	"context"
	"encoding/json/jsontext"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/go-acp/acp"
	"github.com/go-acp/acp/client"
	"github.com/go-acp/acp/transport"
)

// This file checks the connection setup rules of the ACP v2 spec pages
// overview.mdx, initialization.mdx, authentication.mdx, error.mdx and
// extensibility.mdx.

// specAgent is the test agent with authentication, tool call and terminal
// cancellation, and custom methods.
type specAgent struct {
	*testAgent
	logins    chan acp.AuthMethodID
	logouts   chan struct{}
	toolCalls chan *acp.CancelToolCallRequest
	terminals chan *acp.CancelTerminalRequest
	notified  chan string
}

func newSpecAgent() *specAgent {
	return &specAgent{
		testAgent: newTestAgent(),
		logins:    make(chan acp.AuthMethodID, 10),
		logouts:   make(chan struct{}, 10),
		toolCalls: make(chan *acp.CancelToolCallRequest, 10),
		terminals: make(chan *acp.CancelTerminalRequest, 10),
		notified:  make(chan string, 10),
	}
}

func (a *specAgent) Login(_ context.Context, request *acp.LoginAuthRequest) (*acp.LoginAuthResponse, error) {
	a.logins <- request.MethodID
	return &acp.LoginAuthResponse{}, nil
}

func (a *specAgent) Logout(context.Context, *acp.LogoutAuthRequest) (*acp.LogoutAuthResponse, error) {
	a.logouts <- struct{}{}
	return &acp.LogoutAuthResponse{}, nil
}

func (a *specAgent) CancelToolCall(_ context.Context, request *acp.CancelToolCallRequest) (*acp.CancelToolCallResponse, error) {
	a.toolCalls <- request
	return &acp.CancelToolCallResponse{}, nil
}

func (a *specAgent) CancelTerminal(_ context.Context, request *acp.CancelTerminalRequest) (*acp.CancelTerminalResponse, error) {
	a.terminals <- request
	return &acp.CancelTerminalResponse{}, nil
}

func (a *specAgent) HandleExtension(_ context.Context, _ string, params jsontext.Value) (any, error) {
	if params == nil {
		return map[string]bool{"noParams": true}, nil
	}
	return params, nil
}

func (a *specAgent) HandleExtensionNotification(_ context.Context, method string, _ jsontext.Value) {
	a.notified <- method
}

// newSpecRawClient serves agent and returns a raw Client for it.
func newSpecRawClient(t *testing.T, agent *specAgent, options *Options) *rawClient {
	t.Helper()
	clientTransport, agentTransport := newPipeTransports()
	if options == nil {
		options = &Options{}
	}
	options.Info = acp.Implementation{Name: "spec-agent", Version: "1"}
	agent.conn = New(transport.NewStream(agentTransport, nil), options)
	served := make(chan error, 1)
	go func() { served <- serveHandler(agent.conn, agent) }()
	t.Cleanup(func() {
		close(agent.unblock)
		_ = clientTransport.Close()
		if err := <-served; err != nil {
			t.Errorf("Serve: %v", err)
		}
	})
	scanner := bufio.NewScanner(clientTransport)
	scanner.Buffer(nil, 1<<20)
	return &rawClient{t: t, writer: clientTransport, scanner: scanner}
}

// newRawAgent returns a client.Conn and a raw Agent for it.
func newRawAgent(t *testing.T, handler client.Handler) (client.Conn, *rawClient) {
	t.Helper()
	clientTransport, agentTransport := newPipeTransports()
	clientConn := client.New(transport.NewStream(clientTransport, nil), handler, nil)
	t.Cleanup(func() {
		_ = clientConn.Close()
		_ = agentTransport.Close()
	})
	scanner := bufio.NewScanner(agentTransport)
	scanner.Buffer(nil, 1<<20)
	return clientConn, &rawClient{t: t, writer: agentTransport, scanner: scanner}
}

// initializeRawAgent runs Initialize against a raw Agent that answers with
// result.
func initializeRawAgent(t *testing.T, clientConn client.Conn, agent *rawClient, result string) (*acp.InitializeResponse, error) {
	t.Helper()
	type outcome struct {
		response *acp.InitializeResponse
		err      error
	}
	done := make(chan outcome, 1)
	go func() {
		response, err := clientConn.Initialize(testContext(t), &acp.InitializeRequest{Info: acp.Implementation{Name: "c", Version: "1"}})
		done <- outcome{response, err}
	}()
	request := agent.receive()
	if !strings.Contains(request, `"method":"initialize"`) {
		t.Fatalf("got %s, want initialize", request)
	}
	agent.send(`{"jsonrpc":"2.0","id":1,` + result + `}`)
	got := <-done
	return got.response, got.err
}

const rawAgentInitialized = `"result":{"protocolVersion":2,"info":{"name":"a","version":"1"},"capabilities":{"session":{}},"authMethods":[{"type":"agent","methodId":"agent-login","name":"Agent"},{"type":"terminal","methodId":"terminal-login","name":"Terminal"}]}`

// Regression (spec review 2026-12-02). Before the fix: the SDK advertises terminal authentication methods to a Client that
// did not enable capabilities.auth.terminal.
//
// authentication.mdx, "Advertising authentication": "Agents MUST NOT
// advertise a terminal method unless this capability is present."
func TestSpecWireTerminalAuthMethodNeedsClientCapability(t *testing.T) {
	t.Parallel()
	agent := newSpecAgent()
	clientConn := newSpecRawClient(t, agent, &Options{AuthMethods: []acp.AuthMethod{
		&acp.AuthMethodAgent{MethodID: "agent-login", Name: "Agent"},
		&acp.AuthMethodTerminal{MethodID: "terminal-login", Name: "Terminal", Args: []string{"--login"}},
	}})
	got := clientConn.roundTrip(initializeV2)
	if !strings.Contains(got, `"agent-login"`) {
		t.Fatalf("initialize: %s", got)
	}
	if strings.Contains(got, `"terminal-login"`) {
		t.Fatalf("a terminal method was advertised to a Client without auth.terminal: %s", got)
	}
}

// Regression (spec review 2026-12-02). Before the fix: auth/login reaches the Authenticator with a methodId that is not
// advertised, or that names a terminal method.
//
// authentication.mdx, "Agent-handled authentication": "If methodId is not
// an advertised method whose type uses auth/login, the Agent responds with
// -32602 (Invalid params)."
func TestSpecWireLoginChecksMethodID(t *testing.T) {
	t.Parallel()
	agent := newSpecAgent()
	clientConn := newSpecRawClient(t, agent, &Options{AuthMethods: []acp.AuthMethod{
		&acp.AuthMethodAgent{MethodID: "agent-login", Name: "Agent"},
		&acp.AuthMethodTerminal{MethodID: "terminal-login", Name: "Terminal"},
	}})
	clientConn.roundTrip(strings.Replace(initializeV2, `"info"`, `"capabilities":{"auth":{"terminal":{}}},"info"`, 1))
	if got := clientConn.roundTrip(`{"jsonrpc":"2.0","id":1,"method":"auth/login","params":{"methodId":"agent-login"}}`); !strings.Contains(got, `"result":{}`) {
		t.Fatalf("advertised agent method: %s", got)
	}
	<-agent.logins
	for index, methodID := range []string{"unknown", "terminal-login"} {
		got := clientConn.roundTrip(fmt.Sprintf(`{"jsonrpc":"2.0","id":%d,"method":"auth/login","params":{"methodId":%q}}`, 2+index, methodID))
		if !strings.Contains(got, `"code":-32602`) {
			t.Errorf("methodId %q: got %s, want -32602", methodID, got)
		}
	}
}

// Regression (spec review 2026-12-02). Before the fix: client.Conn.Login sends auth/login for a terminal method.
//
// authentication.mdx, "Agent-handled authentication": "Clients MUST NOT
// pass a terminal method." The client.Conn checks other capability rules
// locally and returns ErrNotSupported.
func TestSpecWireClientLoginRejectsTerminalMethod(t *testing.T) {
	t.Parallel()
	clientConn, agent := newRawAgent(t, nil)
	if _, err := initializeRawAgent(t, clientConn, agent, rawAgentInitialized); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(testContext(t))
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := clientConn.Login(ctx, &acp.LoginAuthRequest{MethodID: "terminal-login"})
		done <- err
	}()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("Login of a terminal method succeeded")
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("auth/login was sent for a terminal method: %s", agent.receive())
	}
}

// Regression (spec review 2026-12-02). Before the fix: Serve accepts authMethods with duplicate methodIds, although
// it checks the other Options.
//
// authentication.mdx, "Advertising authentication": "Each methodId MUST be
// unique within the list."
func TestSpecWireDuplicateAuthMethodIDs(t *testing.T) {
	t.Parallel()
	clientTransport, agentTransport := newPipeTransports()
	agent := newSpecAgent()
	agent.conn = New(transport.NewStream(agentTransport, nil), &Options{
		Info: acp.Implementation{Name: "a", Version: "1"},
		AuthMethods: []acp.AuthMethod{
			&acp.AuthMethodAgent{MethodID: "login", Name: "One"},
			&acp.AuthMethodAgent{MethodID: "login", Name: "Two"},
		},
	})
	served := make(chan error, 1)
	go func() { served <- serveHandler(agent.conn, agent) }()
	select {
	case err := <-served:
		if err == nil {
			t.Fatal("Serve returned nil")
		}
	case <-time.After(time.Second):
		_ = clientTransport.Close()
		err := <-served
		t.Fatalf("Serve accepted duplicate methodIds and returned %v at the end", err)
	}
	_ = clientTransport.Close()
}

// Regression (spec review 2026-12-02). Before the fix: a nil entry in
// Options.AuthMethods makes Serve panic in the methodId check.
func TestSpecWireNilAuthMethod(t *testing.T) {
	t.Parallel()
	for _, method := range []acp.AuthMethod{nil, (*acp.AuthMethodAgent)(nil), (*acp.AuthMethodTerminal)(nil), (*acp.OtherAuthMethod)(nil)} {
		clientTransport, agentTransport := newPipeTransports()
		agent := newSpecAgent()
		agent.conn = New(transport.NewStream(agentTransport, nil), &Options{
			Info:        acp.Implementation{Name: "a", Version: "1"},
			AuthMethods: []acp.AuthMethod{method},
		})
		if err := serveHandler(agent.conn, agent); err == nil {
			t.Errorf("%T: Serve returned nil", method)
		}
		_ = clientTransport.Close()
	}
}

// Regression (spec review 2026-12-02). Before the fix: tool_call/cancel and terminal/cancel for a session that does not
// exist reach the Agent's handler, which answers success; set_config_option
// and session/prompt get -32002 from the SDK.
//
// error.mdx, "Unknown sessions": "If a session-scoped request names a
// session that does not exist or is not active on the connection, the
// Agent MUST respond with -32002 and set data.sessionId to the requested
// ID. [...] This applies to session/prompt, session/set_config_option,
// tool_call/cancel, and terminal/cancel".
func TestSpecWireCancelForUnknownSession(t *testing.T) {
	t.Parallel()
	agent := newSpecAgent()
	clientConn := newSpecRawClient(t, agent, nil)
	clientConn.roundTrip(initializeV2)
	for index, request := range []string{
		`{"method":"tool_call/cancel","params":{"sessionId":"nope","toolCallId":"call_1"}}`,
		`{"method":"terminal/cancel","params":{"sessionId":"nope","terminalId":"term_1"}}`,
	} {
		line := fmt.Sprintf(`{"jsonrpc":"2.0","id":%d,`, index+1) + request[1:]
		got := clientConn.roundTrip(line)
		if !strings.Contains(got, `"code":-32002`) || !strings.Contains(got, `"data":{"sessionId":"nope"}`) {
			t.Errorf("%s\ngot:  %s\nwant: -32002 with data.sessionId", request, got)
		}
	}
}

// Regression (spec review 2026-12-02). Before the fix: CallExtension and NotifyExtension fail locally with nil params:
// nil encodes as "params":null, which the runtime refuses to send.
//
// extensibility.mdx, "Extension methods": "Extension methods follow
// standard JSON-RPC 2.0 semantics", where params "MAY be omitted".
func TestSpecWireExtensionWithoutParams(t *testing.T) {
	t.Parallel()
	agent := newSpecAgent()
	_, clientConn, _ := newAgentHarness(t, agent, func(conn Conn) { agent.conn = conn }, nil, nil)
	t.Cleanup(func() { close(agent.unblock) })
	ctx := testContext(t)
	var result map[string]bool
	if err := clientConn.CallExtension(ctx, "_com.example/noParams", nil, &result); err != nil {
		t.Errorf("CallExtension with nil params: %v", err)
	}
	if err := clientConn.NotifyExtension(ctx, "_com.example/noParams", nil); err != nil {
		t.Errorf("NotifyExtension with nil params: %v", err)
	}
}

// Regression (spec review 2026-12-02). Before the fix: an error code outside the int32 range is truncated, so an
// unrecognized code can turn into a recognized one: here 2^32-32002 becomes
// -32002, and CloseSession reports success.
//
// error.mdx, "Error codes": "Receivers MUST treat an unrecognized code as a
// generic failure."
func TestSpecWireUnrecognizedErrorCode(t *testing.T) {
	t.Parallel()
	clientConn, agent := newRawAgent(t, nil)
	if _, err := initializeRawAgent(t, clientConn, agent, rawAgentInitialized); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		_, err := clientConn.CloseSession(testContext(t), &acp.CloseSessionRequest{SessionID: "s"})
		done <- err
	}()
	request := agent.receive()
	if !strings.Contains(request, `"method":"session/close"`) {
		t.Fatalf("got %s", request)
	}
	agent.send(fmt.Sprintf(`{"jsonrpc":"2.0","id":2,"error":{"code":%d,"message":"Something else"}}`, int64(1)<<32-32002))
	if err := <-done; err == nil {
		t.Fatal("CloseSession succeeded for an unrecognized error code")
	}
}

// Regression (spec review 2026-12-02). Before the fix: the open union fallback for AuthMethod does not check its required
// envelope members methodId and name, so {"type":"_x"} is kept as an
// OtherAuthMethod, also with StrictDecoding. The same holds for every
// generated fallback whose schema requires more than the discriminator
// (AvailableCommand: name, description; PlanUpdateContent: planId).
//
// extensibility.mdx, "Validation": "For open tagged unions, receivers
// validate the fallback's required envelope fields". schema.json, AuthMethod
// "other": "required": ["type", "methodId", "name"].
func TestSpecWireOtherAuthMethodEnvelope(t *testing.T) {
	t.Parallel()
	data := []byte(`{"protocolVersion":2,"info":{"name":"a","version":"1"},"authMethods":[{"type":"_x"}]}`)
	lenient := new(acp.InitializeResponse)
	if err := acp.Unmarshal(data, lenient); err != nil {
		t.Fatal(err)
	}
	if len(lenient.AuthMethods) != 0 {
		t.Errorf("lenient: kept %#v, want the invalid item skipped", lenient.AuthMethods[0])
	}
	strict := new(acp.InitializeResponse)
	if err := acp.UnmarshalStrict(data, strict); err == nil {
		t.Errorf("strict: accepted an auth method without methodId and name: %#v", strict.AuthMethods)
	}
}

// Regression (spec review 2026-12-02). Before the fix: initialize marks the connection initialized before it queues
// its response, so a message that the Agent sends from another goroutine
// at that moment can reach the Client before the initialize response.
//
// initialization.mdx, "Before initialization completes": "Initialization
// completes when the Agent responds successfully to initialize. Until then:
// [...] Agents MUST NOT send requests or notifications."
func TestSpecWireInitializeResponseComesFirst(t *testing.T) {
	t.Parallel()
	for iteration := range 200 {
		agent := newSpecAgent()
		clientConn := newSpecRawClient(t, agent, nil)
		ctx := testContext(t)
		sent := make(chan error, 1)
		go func() {
			for {
				err := agent.conn.NotifyExtension(ctx, "_com.example/early", map[string]int{})
				if !errors.Is(err, acp.ErrNotInitialized) {
					sent <- err
					return
				}
			}
		}()
		clientConn.send(initializeV2)
		first := clientConn.receive()
		second := clientConn.receive()
		if err := <-sent; err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(first, `"id":0,"result"`) {
			t.Fatalf("iteration %d: the first message is %s, before the initialize response %s", iteration, first, second)
		}
	}
}

// Version negotiation and validation edge cases that pass.
func TestSpecWireInitializeEdgeCases(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name   string
		params string
		want   string
	}{
		{name: "params array", params: `[2]`, want: `"code":-32602`},
		{name: "negative version", params: `{"protocolVersion":-1,"info":{"name":"c","version":"1"}}`, want: `"code":-32602`},
		{name: "exponent version", params: `{"protocolVersion":2e0,"info":{"name":"c","version":"1"}}`, want: `"code":-32602`},
		// protocolVersion is read first: the other members are not checked.
		{name: "old version with bad members", params: `{"protocolVersion":1,"info":"bad","capabilities":7}`, want: `"data":{"requested":1,"supported":[2]}`},
		// A newer request is parsed as far as possible under version 2.
		{name: "newer version with bad info", params: `{"protocolVersion":3,"info":"future"}`, want: `"result":{"protocolVersion":2`},
		{
			name:   "unknown members at every level",
			params: `{"protocolVersion":2,"info":{"name":"c","version":"1","x":1},"capabilities":{"auth":{"terminal":{"y":1},"z":2},"future":{}},"w":3,"_meta":{"com.example/k":null}}`,
			want:   `"result":{"protocolVersion":2`,
		},
		{name: "null capabilities", params: `{"protocolVersion":2,"info":{"name":"c","version":"1"},"capabilities":null}`, want: `"result":{"protocolVersion":2`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			clientConn := newRawClient(t, nil)
			got := clientConn.roundTrip(`{"jsonrpc":"2.0","id":0,"method":"initialize","params":` + test.params + `}`)
			if !strings.Contains(got, test.want) {
				t.Fatalf("got %s\nwant it to contain %s", got, test.want)
			}
		})
	}
}

// A failed repeat of initialize leaves the earlier initialization in
// effect, and the latest successful one is what the Agent sees.
func TestSpecWireFailedRepeatKeepsInitialization(t *testing.T) {
	t.Parallel()
	agent := newSpecAgent()
	clientConn := newSpecRawClient(t, agent, nil)
	if got := clientConn.roundTrip(initializeV2); !strings.Contains(got, `"result"`) {
		t.Fatalf("initialize: %s", got)
	}
	if got := clientConn.roundTrip(`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":2,"info":{"name":"second","version":"2"},"capabilities":{"elicitation":{"form":{}}}}}`); !strings.Contains(got, `"result"`) {
		t.Fatalf("second initialize: %s", got)
	}
	if got := clientConn.roundTrip(`{"jsonrpc":"2.0","id":2,"method":"initialize","params":{"protocolVersion":1}}`); !strings.Contains(got, `"code":-32022`) {
		t.Fatalf("initialize with version 1: %s", got)
	}
	if got := clientConn.roundTrip(`{"jsonrpc":"2.0","id":3,"method":"initialize","params":{"protocolVersion":2}}`); !strings.Contains(got, `"code":-32602`) {
		t.Fatalf("initialize without info: %s", got)
	}
	request := agent.conn.ClientInitialization()
	if request == nil || request.Info.Name != "second" || request.Capabilities == nil || request.Capabilities.Elicitation == nil {
		t.Fatalf("ClientInitialization: %+v, want the second request", request)
	}
	if got := clientConn.roundTrip(`{"jsonrpc":"2.0","id":4,"method":"session/list","params":{}}`); !strings.Contains(got, `"result"`) {
		t.Fatalf("session/list after failed repeats: %s", got)
	}
}

// Before initialization: custom and auth requests get -32600, custom
// notifications are ignored, and the Agent cannot send.
func TestSpecWireBeforeInitialization(t *testing.T) {
	t.Parallel()
	agent := newSpecAgent()
	clientConn := newSpecRawClient(t, agent, &Options{AuthMethods: []acp.AuthMethod{&acp.AuthMethodAgent{MethodID: "m", Name: "M"}}})
	if err := agent.conn.NotifyExtension(testContext(t), "_com.example/n", map[string]int{}); !errors.Is(err, acp.ErrNotInitialized) {
		t.Errorf("NotifyExtension before initialize: %v", err)
	}
	clientConn.send(`{"jsonrpc":"2.0","method":"_com.example/n","params":{}}`)
	for index, method := range []string{"_com.example/x", "auth/login", "auth/logout", "$/unknown"} {
		got := clientConn.roundTrip(fmt.Sprintf(`{"jsonrpc":"2.0","id":%d,"method":%q,"params":{"methodId":"m"}}`, index+1, method))
		if !strings.Contains(got, fmt.Sprintf(`"id":%d,"error":{"code":-32600`, index+1)) {
			t.Errorf("%s before initialize: %s", method, got)
		}
	}
	clientConn.roundTrip(initializeV2)
	select {
	case method := <-agent.notified:
		t.Fatalf("notification %s before initialize reached the Agent", method)
	default:
	}
	// After initialization a custom notification arrives, and an unknown
	// non-custom notification is ignored without an answer.
	clientConn.send(`{"jsonrpc":"2.0","method":"future/notification","params":{}}`)
	clientConn.send(`{"jsonrpc":"2.0","method":"_com.example/n","params":{}}`)
	if got := <-agent.notified; got != "_com.example/n" {
		t.Fatalf("notified %s", got)
	}
	if got := clientConn.roundTrip(`{"jsonrpc":"2.0","id":9,"method":"auth/logout"}`); !strings.Contains(got, `"id":9,"result":{}`) {
		t.Fatalf("auth/logout without params: %s", got)
	}
}

// auth/logout is gated like auth/login, and custom requests without params
// reach the handler with nil params.
func TestSpecWireMethodGatingMore(t *testing.T) {
	t.Parallel()
	agent := newSpecAgent()
	clientConn := newSpecRawClient(t, agent, nil)
	clientConn.roundTrip(initializeV2)
	tests := []struct {
		request string
		want    string
	}{
		{`{"jsonrpc":"2.0","id":1,"method":"auth/logout","params":{}}`, `"id":1,"error":{"code":-32601`},
		{`{"jsonrpc":"2.0","id":2,"method":"_com.example/x"}`, `"id":2,"result":{"noParams":true}`},
		{`{"jsonrpc":"2.0","id":3,"method":"_com.example/x","params":[1]}`, `"id":3,"result":[1]`},
		{`{"jsonrpc":"2.0","id":4,"method":"$/unknown","params":{}}`, `"id":4,"error":{"code":-32601`},
		{`{"jsonrpc":"2.0","id":5,"method":"session/new","params":[]}`, `"id":5,"error":{"code":-32602`},
		{`{"jsonrpc":"2.0","id":6,"method":"session/new"}`, `"id":6,"error":{"code":-32602`},
		{`{"jsonrpc":"2.0","id":7,"method":"_","params":{}}`, `"id":7,"error":{"code":-32601`},
	}
	for _, test := range tests {
		if got := clientConn.roundTrip(test.request); !strings.Contains(got, test.want) {
			t.Errorf("%s\ngot:  %s\nwant: %s", test.request, got, test.want)
		}
	}
}

// The Client checks the Agent's initialize answer: a version it does not
// implement, and -32022 with its data.
func TestSpecWireClientInitializeChecks(t *testing.T) {
	t.Parallel()
	t.Run("version 3", func(t *testing.T) {
		t.Parallel()
		clientConn, agent := newRawAgent(t, nil)
		_, err := initializeRawAgent(t, clientConn, agent, `"result":{"protocolVersion":3,"info":{"name":"a","version":"1"}}`)
		if !errors.Is(err, acp.ErrorCodeUnsupportedProtocolVersion) {
			t.Fatalf("Initialize with version 3: %v", err)
		}
		if _, err := clientConn.ListSessions(testContext(t), &acp.ListSessionsRequest{}); !errors.Is(err, acp.ErrNotInitialized) {
			t.Fatalf("after a rejected version: %v", err)
		}
	})
	t.Run("unsupported version", func(t *testing.T) {
		t.Parallel()
		clientConn, agent := newRawAgent(t, nil)
		_, err := initializeRawAgent(t, clientConn, agent, `"error":{"code":-32022,"message":"Unsupported protocol version","data":{"requested":2,"supported":[1]}}`)
		acpError, ok := errors.AsType[*acp.Error](err)
		if !ok || acpError.Code != acp.ErrorCodeUnsupportedProtocolVersion {
			t.Fatalf("got %v", err)
		}
		data, err := acpError.UnsupportedProtocolVersion()
		if err != nil || data.Requested != 2 || len(data.Supported) != 1 || data.Supported[0] != 1 {
			t.Fatalf("data %+v, %v", data, err)
		}
	})
	t.Run("custom and future auth methods are kept", func(t *testing.T) {
		t.Parallel()
		clientConn, agent := newRawAgent(t, nil)
		response, err := initializeRawAgent(t, clientConn, agent, `"result":{"protocolVersion":2,"info":{"name":"a","version":"1"},"capabilities":{"session":{},"_meta":{"com.example/x":true}},"authMethods":[{"type":"_com.example/sso","methodId":"sso","name":"SSO","x":1}]}`)
		if err != nil {
			t.Fatal(err)
		}
		other, ok := response.AuthMethods[0].(*acp.OtherAuthMethod)
		if !ok || other.Type != "_com.example/sso" || !strings.Contains(string(other.Raw), `"x":1`) {
			t.Fatalf("auth methods %#v", response.AuthMethods)
		}
		if string(response.Capabilities.Meta["com.example/x"]) != "true" {
			t.Fatalf("capabilities._meta %v", response.Capabilities.Meta)
		}
	})
}

// The Client answers requests it does not implement with -32601, and
// ignores notifications it does not know and $/cancel_request for unknown
// IDs.
func TestSpecWireClientUnknownMessages(t *testing.T) {
	t.Parallel()
	clientConn, agent := newRawAgent(t, nil)
	if _, err := initializeRawAgent(t, clientConn, agent, rawAgentInitialized); err != nil {
		t.Fatal(err)
	}
	agent.send(`{"jsonrpc":"2.0","method":"future/notification","params":{}}`)
	agent.send(`{"jsonrpc":"2.0","method":"_com.example/n","params":{}}`)
	agent.send(`{"jsonrpc":"2.0","method":"$/cancel_request","params":{"requestId":77}}`)
	tests := []struct {
		request string
		want    string
	}{
		{`{"jsonrpc":"2.0","id":"a","method":"fs/read_text_file","params":{"sessionId":"s","path":"/x"}}`, `{"jsonrpc":"2.0","id":"a","error":{"code":-32601`},
		{`{"jsonrpc":"2.0","id":"b","method":"_com.example/x","params":{}}`, `{"jsonrpc":"2.0","id":"b","error":{"code":-32601`},
		{`{"jsonrpc":"2.0","id":"c","method":"elicitation/create","params":{"mode":"form","sessionId":"s","message":"m","requestedSchema":{"type":"object","properties":{}}}}`, `{"jsonrpc":"2.0","id":"c","error":{"code":-32601`},
		{`{"jsonrpc":"2.0","id":"d","method":"initialize","params":{}}`, `{"jsonrpc":"2.0","id":"d","error":{"code":-32601`},
		{`{"jsonrpc":"2.0","id":"e","method":"session/request_permission","params":[]}`, `{"jsonrpc":"2.0","id":"e","error":{"code":-32602`},
	}
	for _, test := range tests {
		if got := agent.roundTrip(test.request); !strings.HasPrefix(got, test.want) {
			t.Errorf("%s\ngot:  %s\nwant: %s", test.request, got, test.want)
		}
	}
}

// An Agent whose only auth method is a terminal method advertises none to a
// Client without auth.terminal, so auth/login and auth/logout get -32601.
//
// authentication.mdx: an empty authMethods list means the Agent does not
// support auth/login and auth/logout.
func TestSpecWireOnlyTerminalMethodHidesAuth(t *testing.T) {
	t.Parallel()
	agent := newSpecAgent()
	clientConn := newSpecRawClient(t, agent, &Options{AuthMethods: []acp.AuthMethod{
		&acp.AuthMethodTerminal{MethodID: "terminal-login", Name: "Terminal"},
	}})
	if got := clientConn.roundTrip(initializeV2); strings.Contains(got, "terminal-login") {
		t.Fatalf("a terminal method was advertised without auth.terminal: %s", got)
	}
	for index, method := range []string{"auth/login", "auth/logout"} {
		got := clientConn.roundTrip(fmt.Sprintf(`{"jsonrpc":"2.0","id":%d,"method":%q,"params":{"methodId":"terminal-login"}}`, 10+index, method))
		if !strings.Contains(got, `"code":-32601`) {
			t.Errorf("%s: got %s, want -32601", method, got)
		}
	}
}
