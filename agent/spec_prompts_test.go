package agent

// Edge cases of the prompt lifecycle, cancellation and content pages of the
// v2 spec. Tests marked "Regression" cover a gap that
// the spec review of 2026-12-02 found and fixed, and quote the rule.

import (
	"bufio"
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-acp/acp"
	"github.com/go-acp/acp/client"
	"github.com/go-acp/acp/transport"
)

// cancellingAgent is a servingAgent that implements tool_call/cancel and
// terminal/cancel, and records the requests that reach it.
type cancellingAgent struct {
	*servingAgent

	mutex     sync.Mutex
	toolCalls []acp.SessionID
	terminals []acp.SessionID
}

func (a *cancellingAgent) CancelToolCall(_ context.Context, request *acp.CancelToolCallRequest) (*acp.CancelToolCallResponse, error) {
	a.mutex.Lock()
	defer a.mutex.Unlock()
	a.toolCalls = append(a.toolCalls, request.SessionID)
	return &acp.CancelToolCallResponse{}, nil
}

func (a *cancellingAgent) CancelTerminal(_ context.Context, request *acp.CancelTerminalRequest) (*acp.CancelTerminalResponse, error) {
	a.mutex.Lock()
	defer a.mutex.Unlock()
	a.terminals = append(a.terminals, request.SessionID)
	return &acp.CancelTerminalResponse{}, nil
}

func newCancellingHarness(t *testing.T) (*cancellingAgent, client.Conn) {
	t.Helper()
	agent := &cancellingAgent{servingAgent: &servingAgent{finished: make(chan acp.SessionID, 64)}}
	_, clientConn, _ := newAgentHarness(t, agent, func(conn Conn) { agent.conn = conn }, &Options{StrictDecoding: true}, &client.Options{StrictDecoding: true})
	return agent, clientConn
}

func wantSessionNotFound(t *testing.T, what string, err error, sessionID acp.SessionID) {
	t.Helper()
	acpError, ok := errors.AsType[*acp.Error](err)
	if !ok || acpError.Code != acp.ErrorCodeResourceNotFound {
		t.Errorf("%s: got %v, want -32002", what, err)
		return
	}
	if data, dataErr := acpError.SessionNotFound(); dataErr != nil || data.SessionID != sessionID {
		t.Errorf("%s: data %+v %v, want sessionId %q", what, data, dataErr, sessionID)
	}
}

// Regression (spec review 2026-12-02). Before the fix: tool_call/cancel and terminal/cancel for a session that is not
// active reach the Agent's handler and succeed; the SDK checks the session
// for session/prompt and session/set_config_option only.
//
// error.mdx, Unknown sessions: "If a session-scoped request names a session
// that does not exist or is not active on the connection, the Agent MUST
// respond with -32002 and set data.sessionId to the requested ID. [...]
// This applies to session/prompt, session/set_config_option,
// tool_call/cancel, and terminal/cancel".
func TestSpecItemCancelForUnknownSession(t *testing.T) {
	t.Parallel()
	agent, clientConn := newCancellingHarness(t)
	ctx := testContext(t)
	_, err := clientConn.CancelToolCall(ctx, &acp.CancelToolCallRequest{SessionID: "nope", ToolCallID: "call_1"})
	wantSessionNotFound(t, "tool_call/cancel for an unknown session", err, "nope")
	_, err = clientConn.CancelTerminal(ctx, &acp.CancelTerminalRequest{SessionID: "nope", TerminalID: "term_1"})
	wantSessionNotFound(t, "terminal/cancel for an unknown session", err, "nope")

	// A closed session is not active either.
	session, err := clientConn.NewSession(ctx, &acp.NewSessionRequest{Cwd: "/w"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := clientConn.CloseSession(ctx, &acp.CloseSessionRequest{SessionID: session.SessionID}); err != nil {
		t.Fatal(err)
	}
	_, err = clientConn.CancelToolCall(ctx, &acp.CancelToolCallRequest{SessionID: session.SessionID, ToolCallID: "call_1"})
	wantSessionNotFound(t, "tool_call/cancel for a closed session", err, session.SessionID)
	agent.mutex.Lock()
	defer agent.mutex.Unlock()
	if len(agent.toolCalls) != 0 || len(agent.terminals) != 0 {
		t.Errorf("the handlers saw requests for sessions that are not active: tool calls %v, terminals %v", agent.toolCalls, agent.terminals)
	}
}

// TestSpecItemCancelForActiveSessionAndChild: tool_call/cancel and
// terminal/cancel reach the Agent for an active session, and for an
// announced child whose own capabilities do not advertise cancel
// (tool-calls.mdx: "the tool call's own cancel enables the request even when
// the child doesn't advertise cancel").
func TestSpecItemCancelForActiveSessionAndChild(t *testing.T) {
	t.Parallel()
	agent, clientConn := newCancellingHarness(t)
	ctx := testContext(t)
	session, err := clientConn.NewSession(ctx, &acp.NewSessionRequest{Cwd: "/w"})
	if err != nil {
		t.Fatal(err)
	}
	if err := agent.conn.Session(session.SessionID).Update(ctx, &acp.SubagentUpdate{SessionID: "child_x"}); err != nil {
		t.Fatal(err)
	}
	// A request after the update is handled after it: the client's call
	// returns after the update reached the client, and the Agent sent the
	// update before the request arrived.
	for _, sessionID := range []acp.SessionID{session.SessionID, "child_x"} {
		if _, err := clientConn.CancelToolCall(ctx, &acp.CancelToolCallRequest{SessionID: sessionID, ToolCallID: "call_1"}); err != nil {
			t.Errorf("tool_call/cancel for %s: %v", sessionID, err)
		}
		if _, err := clientConn.CancelTerminal(ctx, &acp.CancelTerminalRequest{SessionID: sessionID, TerminalID: "term_1"}); err != nil {
			t.Errorf("terminal/cancel for %s: %v", sessionID, err)
		}
	}
	agent.mutex.Lock()
	defer agent.mutex.Unlock()
	want := []acp.SessionID{session.SessionID, "child_x"}
	if !slices.Equal(agent.toolCalls, want) || !slices.Equal(agent.terminals, want) {
		t.Fatalf("tool calls %v, terminals %v, want %v", agent.toolCalls, agent.terminals, want)
	}
}

// receiveResponse reads lines until the response with the given ID, and
// returns it. Notifications and other messages are skipped.
func (c *rawClient) receiveResponse(id int) string {
	c.t.Helper()
	for {
		line := c.receive()
		var envelope struct {
			ID     jsontext.Value `json:"id"`
			Method string         `json:"method"`
		}
		if err := json.Unmarshal([]byte(line), &envelope); err != nil {
			c.t.Fatalf("decode %s: %v", line, err)
		}
		if envelope.Method == "" && string(envelope.ID) == fmt.Sprint(id) {
			return line
		}
	}
}

// rawPromptClient returns a raw client with an active session "sess_1".
func rawPromptClient(t *testing.T, strict bool, capabilities *acp.PromptCapabilities) *rawClient {
	t.Helper()
	options := &Options{Info: acp.Implementation{Name: "test-agent", Version: "1.0.0"}, StrictDecoding: strict}
	options.Capabilities.Session = &acp.SessionCapabilities{Prompt: capabilities}
	clientConn := newRawClient(t, options)
	clientConn.roundTrip(initializeV2)
	if got := clientConn.roundTrip(`{"jsonrpc":"2.0","id":1,"method":"session/new","params":{"cwd":"/w"}}`); !strings.Contains(got, `"sessionId":"sess_1"`) {
		t.Fatalf("session/new: %s", got)
	}
	return clientConn
}

// Options.AcceptContent and AcceptMCPServer let an Agent accept the
// custom content types and MCP transports that it advertises in a custom
// capability. Other custom values stay rejected, and MCP server names must
// still be unique.
//
// content.mdx (draft): Clients may send "custom types advertised through a
// custom capability".
func TestAcceptCustomContentAndMCPServers(t *testing.T) {
	t.Parallel()
	options := &Options{
		Info:            acp.Implementation{Name: "test-agent", Version: "1.0.0"},
		StrictDecoding:  true,
		AcceptContent:   func(block *acp.OtherContentBlock) bool { return block.Type == "_com.example/sketch" },
		AcceptMCPServer: func(server *acp.OtherMCPServer) bool { return server.Type == "_com.example/pipe" },
	}
	clientConn := newRawClient(t, options)
	clientConn.roundTrip(initializeV2)
	tests := []struct {
		name    string
		id      int
		request string
		want    string
	}{
		{"accepted MCP transport", 10, `{"jsonrpc":"2.0","id":10,"method":"session/new","params":{"cwd":"/w","mcpServers":[{"type":"_com.example/pipe","name":"p"}]}}`, `"sessionId":"sess_1"`},
		{"other MCP transport", 11, `{"jsonrpc":"2.0","id":11,"method":"session/new","params":{"cwd":"/w","mcpServers":[{"type":"_com.example/other","name":"p"}]}}`, `"code":-32602`},
		{"duplicate MCP name", 12, `{"jsonrpc":"2.0","id":12,"method":"session/new","params":{"cwd":"/w","mcpServers":[{"type":"_com.example/pipe","name":"p"},{"type":"http","name":"p","url":"https://e.example"}]}}`, `"code":-32602`},
		{"accepted content type", 13, `{"jsonrpc":"2.0","id":13,"method":"session/prompt","params":{"sessionId":"sess_1","prompt":[{"type":"_com.example/sketch","data":"x"}]}}`, `"messageId"`},
		{"other content type", 14, `{"jsonrpc":"2.0","id":14,"method":"session/prompt","params":{"sessionId":"sess_1","prompt":[{"type":"_com.example/other","data":"x"}]}}`, `"code":-32602`},
	}
	for _, test := range tests {
		clientConn.send(test.request)
		if got := clientConn.receiveResponse(test.id); !strings.Contains(got, test.want) {
			t.Errorf("%s: got %s\nwant it to contain %s", test.name, got, test.want)
		}
	}
}

// TestSpecIdempotencyKeyValues: a present key must be a string of 1 to 255
// characters; any other value gets -32602 and is not treated as omitted.
// null means no key. The length counts characters, not bytes.
//
// prompt-lifecycle.mdx: "When present, the key is an opaque, case-sensitive
// string of 1 to 255 characters. The Agent MUST reject any other value with
// -32602 (Invalid params) and MUST NOT treat it as omitted."
func TestSpecIdempotencyKeyValues(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		key  string
		want string
	}{
		{name: "number", key: `5`, want: `"code":-32602`},
		{name: "boolean", key: `true`, want: `"code":-32602`},
		{name: "object", key: `{}`, want: `"code":-32602`},
		{name: "array", key: `["k"]`, want: `"code":-32602`},
		{name: "empty", key: `""`, want: `"code":-32602`},
		{name: "256 characters", key: `"` + strings.Repeat("k", 256) + `"`, want: `"code":-32602`},
		{name: "null", key: `null`, want: `"messageId"`},
		{name: "255 two-byte characters", key: `"` + strings.Repeat("é", 255) + `"`, want: `"messageId"`},
		{name: "one character", key: `"k"`, want: `"messageId"`},
	}
	for _, strict := range []bool{true, false} {
		for _, test := range tests {
			t.Run(fmt.Sprintf("%s strict=%v", test.name, strict), func(t *testing.T) {
				t.Parallel()
				clientConn := rawPromptClient(t, strict, nil)
				clientConn.send(`{"jsonrpc":"2.0","id":2,"method":"session/prompt","params":{"sessionId":"sess_1","prompt":[{"type":"text","text":"x"}],"idempotencyKey":` + test.key + `}}`)
				if got := clientConn.receiveResponse(2); !strings.Contains(got, test.want) {
					t.Fatalf("got %s\nwant it to contain %s", got, test.want)
				}
			})
		}
	}
}

// TestSpecPromptContentTypes: text and resource_link are baseline; image,
// audio and resource need their prompt capability; a malformed known block
// is not understood. Each rejection is -32602, without insertion.
//
// prompt-lifecycle.mdx: "Agents MUST reject a prompt containing a content
// type that is neither baseline (text, resource_link) nor advertised, or
// that they don't understand with -32602, without inserting it."
func TestSpecPromptContentTypes(t *testing.T) {
	t.Parallel()
	const (
		text         = `{"type":"text","text":"x"}`
		resourceLink = `{"type":"resource_link","uri":"file:///a.pdf","name":"a.pdf"}`
		image        = `{"type":"image","mimeType":"image/png","data":"iVBORw0KGgo="}`
		audio        = `{"type":"audio","mimeType":"audio/wav","data":"UklGRg=="}`
		textResource = `{"type":"resource","resource":{"uri":"file:///a.py","text":"print(1)"}}`
		blobResource = `{"type":"resource","resource":{"uri":"file:///a.bin","blob":"AAE="}}`
	)
	all := &acp.PromptCapabilities{Image: &acp.PromptImageCapabilities{}, Audio: &acp.PromptAudioCapabilities{}, EmbeddedContext: &acp.PromptEmbeddedContextCapabilities{}}
	tests := []struct {
		name         string
		capabilities *acp.PromptCapabilities
		block        string
		want         string
	}{
		{"text, no capabilities", nil, text, `"messageId"`},
		{"resource_link, no capabilities", nil, resourceLink, `"messageId"`},
		{"resource_link with annotations and icons", nil, `{"type":"resource_link","uri":"file:///a.pdf","name":"a.pdf","annotations":{"audience":["user"],"priority":0.5},"icons":[{"src":"https://e.example/i.png"}],"size":10}`, `"messageId"`},
		{"image, no capability", nil, image, `"code":-32602`},
		{"audio, no capability", nil, audio, `"code":-32602`},
		{"text resource, no capability", nil, textResource, `"code":-32602`},
		{"blob resource, no capability", nil, blobResource, `"code":-32602`},
		{"image, advertised", all, image, `"messageId"`},
		{"audio, advertised", all, audio, `"messageId"`},
		{"text resource, advertised", all, textResource, `"messageId"`},
		{"blob resource, advertised", all, blobResource, `"messageId"`},
		{"custom type, all advertised", all, `{"type":"_com.example/sketch","data":"x"}`, `"code":-32602`},
		{"future type", all, `{"type":"video","data":"x"}`, `"code":-32602`},
		{"text without text", all, `{"type":"text"}`, `"code":-32602`},
		{"resource_link without name", all, `{"type":"resource_link","uri":"file:///a.pdf"}`, `"code":-32602`},
		{"image without data", all, `{"type":"image","mimeType":"image/png"}`, `"code":-32602`},
		{"resource without text or blob", all, `{"type":"resource","resource":{"uri":"file:///a"}}`, `"code":-32602`},
		{"block without type", all, `{"text":"x"}`, `"code":-32602`},
	}
	for _, strict := range []bool{true, false} {
		for _, test := range tests {
			t.Run(fmt.Sprintf("%s strict=%v", test.name, strict), func(t *testing.T) {
				t.Parallel()
				clientConn := rawPromptClient(t, strict, test.capabilities)
				clientConn.send(`{"jsonrpc":"2.0","id":2,"method":"session/prompt","params":{"sessionId":"sess_1","prompt":[` + test.block + `]}}`)
				if got := clientConn.receiveResponse(2); !strings.Contains(got, test.want) {
					t.Fatalf("got %s\nwant it to contain %s", got, test.want)
				}
			})
		}
	}
}

// TestSpecRetryCancelWithdrawsHeldPrompt: $/cancel_request for a retry of a
// held prompt withdraws the prompt and answers every request with the key
// with -32800; the key is then unused, and a later prompt with it is
// inserted.
//
// prompt-lifecycle.mdx: "An Agent that honors $/cancel_request for any
// pending request with the key withdraws the prompt if it is not inserted
// yet. It then answers every pending request for that key with -32800."
// "Errors leave the key unused."
func TestSpecRetryCancelWithdrawsHeldPrompt(t *testing.T) {
	t.Parallel()
	h := newHarness(t, nil)
	sessionID := h.newSession(t)
	ctx := testContext(t)
	if _, err := h.client.Prompt(ctx, textPrompt(sessionID, "block")); err != nil {
		t.Fatal(err)
	}
	firstErr := make(chan error, 1)
	go func() {
		request := textPrompt(sessionID, "queued")
		request.IdempotencyKey = "k"
		_, err := h.client.Prompt(ctx, request)
		firstErr <- err
	}()
	waitUntil(t, func() bool { return h.agent.queue.Len(sessionID) == 1 })
	retryCtx, cancelRetry := context.WithCancel(ctx)
	retryErr := make(chan error, 1)
	go func() {
		request := textPrompt(sessionID, "queued")
		request.IdempotencyKey = "k"
		_, err := h.client.Prompt(retryCtx, request)
		retryErr <- err
	}()
	waitUntil(t, func() bool {
		h.agent.queue.mutex.Lock()
		defer h.agent.queue.mutex.Unlock()
		entry := h.agent.queue.sessions[sessionID].keys["k"]
		return entry != nil && entry.pending != nil && len(entry.pending.retries) == 1
	})
	cancelRetry()
	for name, errs := range map[string]chan error{"first": firstErr, "retry": retryErr} {
		if err := <-errs; !errors.Is(err, acp.ErrorCodeRequestCancelled) {
			t.Errorf("%s request: got %v, want -32800", name, err)
		}
	}
	if h.agent.queue.Len(sessionID) != 0 {
		t.Fatal("the withdrawn prompt is still held")
	}
	h.agent.unblock <- struct{}{}
	again := textPrompt(sessionID, "again")
	again.IdempotencyKey = "k"
	response, err := h.client.Prompt(ctx, again)
	if err != nil {
		t.Fatalf("a prompt with the unused key: %v", err)
	}
	updates := h.recorder.waitFor(t, func(updates []acp.SessionUpdate) bool { return countIdle(updates) == 2 })
	got := describe(updates)
	if !strings.Contains(got, "user_message("+string(response.MessageID)+")") || strings.Contains(got, "echo: queued") {
		t.Fatalf("got %s", got)
	}
}

// TestSpecKeyReusedWithDifferentPrompt: a recorded key with a different
// prompt does not insert a second message. The SDK answers it as a retry,
// which the spec allows.
//
// prompt-lifecycle.mdx: "The Agent MUST NOT insert a second message for a
// key it has recorded. If a request carries a recorded key with a different
// prompt, the Agent either answers as for a retry or [...] rejects the
// request with -32602."
func TestSpecKeyReusedWithDifferentPrompt(t *testing.T) {
	t.Parallel()
	_, clientConn, recorder := newServingHarness(t)
	ctx := testContext(t)
	session, err := clientConn.NewSession(ctx, &acp.NewSessionRequest{Cwd: "/w"})
	if err != nil {
		t.Fatal(err)
	}
	first := textPrompt(session.SessionID, "one")
	first.IdempotencyKey = "k"
	response, err := clientConn.Prompt(ctx, first)
	if err != nil {
		t.Fatal(err)
	}
	recorder.waitFor(t, func(updates []acp.SessionUpdate) bool { return strings.Contains(describe(updates), "idle(end_turn)") })
	other := textPrompt(session.SessionID, "two")
	other.IdempotencyKey = "k"
	retry, err := clientConn.Prompt(ctx, other)
	if err != nil {
		t.Fatal(err)
	}
	if retry.MessageID != response.MessageID {
		t.Fatalf("retry messageId %s, want %s", retry.MessageID, response.MessageID)
	}
	// A third prompt without the key shows that nothing ran for the reuse.
	if _, err := clientConn.Prompt(ctx, textPrompt(session.SessionID, "three")); err != nil {
		t.Fatal(err)
	}
	updates := recorder.waitFor(t, func(updates []acp.SessionUpdate) bool { return strings.Contains(describe(updates), "echo: three") })
	if strings.Contains(describe(updates), "echo: two") {
		t.Fatalf("the reused key ran a turn: %s", describe(updates))
	}
}

// TestSpecKeyRecognizedAfterCloseAndResume: the SDK keeps the keys of
// inserted prompts when the session closes and is resumed on the same
// connection, so a retry gets the original messageId and runs no turn.
//
// prompt-lifecycle.mdx: "For a prompt whose inserted message the Agent
// retains, the Agent MUST recognize the key for as long as it retains the
// message."
func TestSpecKeyRecognizedAfterCloseAndResume(t *testing.T) {
	t.Parallel()
	_, clientConn, recorder := newServingHarness(t)
	ctx := testContext(t)
	session, err := clientConn.NewSession(ctx, &acp.NewSessionRequest{Cwd: "/w"})
	if err != nil {
		t.Fatal(err)
	}
	request := textPrompt(session.SessionID, "once")
	request.IdempotencyKey = "k"
	response, err := clientConn.Prompt(ctx, request)
	if err != nil {
		t.Fatal(err)
	}
	recorder.waitFor(t, func(updates []acp.SessionUpdate) bool { return strings.Contains(describe(updates), "echo: once") })
	if _, err := clientConn.CloseSession(ctx, &acp.CloseSessionRequest{SessionID: session.SessionID}); err != nil {
		t.Fatal(err)
	}
	if _, err := clientConn.ResumeSession(ctx, &acp.ResumeSessionRequest{SessionID: session.SessionID, Cwd: "/w"}); err != nil {
		t.Fatal(err)
	}
	retry := textPrompt(session.SessionID, "once")
	retry.IdempotencyKey = "k"
	again, err := clientConn.Prompt(ctx, retry)
	if err != nil {
		t.Fatal(err)
	}
	if again.MessageID != response.MessageID {
		t.Fatalf("retry after resume got %s, want %s", again.MessageID, response.MessageID)
	}
	if _, err := clientConn.Prompt(ctx, textPrompt(session.SessionID, "after")); err != nil {
		t.Fatal(err)
	}
	updates := recorder.waitFor(t, func(updates []acp.SessionUpdate) bool { return strings.Contains(describe(updates), "echo: after") })
	if count := strings.Count(describe(updates), "echo: once"); count != 1 {
		t.Fatalf("the retry ran a turn: %s", describe(updates))
	}
}

// TestSpecCancelWhileIdleSendsNothing: session/cancel with no foreground
// work sends no state update and does not cancel the next prompt's turn.
//
// prompt-lifecycle.mdx: "No additional idle update is required when there
// was no active foreground work." "A session/prompt received after
// session/cancel is not cancelled by it."
func TestSpecCancelWhileIdleSendsNothing(t *testing.T) {
	t.Parallel()
	_, clientConn, recorder := newServingHarness(t)
	ctx := testContext(t)
	session, err := clientConn.NewSession(ctx, &acp.NewSessionRequest{Cwd: "/w"})
	if err != nil {
		t.Fatal(err)
	}
	// The initial snapshot of SetBackground.
	recorder.waitFor(t, func(updates []acp.SessionUpdate) bool { return countIdle(updates) == 1 })
	if err := clientConn.CancelSession(ctx, &acp.CancelSessionNotification{SessionID: session.SessionID}); err != nil {
		t.Fatal(err)
	}
	if _, err := clientConn.Prompt(ctx, textPrompt(session.SessionID, "one")); err != nil {
		t.Fatal(err)
	}
	updates := recorder.waitFor(t, func(updates []acp.SessionUpdate) bool { return countIdle(updates) == 2 })
	if got := describe(updates[1:]); !strings.HasSuffix(got, "running agent_chunk(echo: one) idle(end_turn)") || strings.Contains(got, "cancelled") {
		t.Fatalf("got %s", got)
	}
}

// turnAgent is a SessionServer whose turns return what turns maps the
// prompt text to.
type turnAgent struct {
	*servingAgent
	turns map[string]func(ctx context.Context, session Session) (acp.StopReason, error)
}

func (a *turnAgent) ServeSession(ctx context.Context, session Session) error {
	for {
		prompt, err := session.NextPrompt(ctx)
		if err != nil {
			return err
		}
		if err := prompt.Insert(ctx, acp.MessageID(fmt.Sprintf("m%d", a.nextID.Add(1)))); err != nil {
			continue
		}
		turn := a.turns[prompt.Request().Prompt[0].(*acp.TextContent).Text]
		_ = session.RunTurn(ctx, func(ctx context.Context) (acp.StopReason, error) {
			if turn == nil {
				return "", nil
			}
			return turn(ctx, session)
		})
	}
}

// TestSpecRunTurnStopReasons: RunTurn reports the stop reason the work
// returns, including custom ones and values that the pinned schema does not
// define, and an *Error as the error of the error
// stop reason.
//
// prompt-lifecycle.mdx: "When the Agent stops foreground work for its own
// reasons, it uses the matching reason" and "This stop reason carries the
// failure in an error field beside stopReason".
func TestSpecRunTurnStopReasons(t *testing.T) {
	t.Parallel()
	agent := &turnAgent{servingAgent: &servingAgent{finished: make(chan acp.SessionID, 8)}, turns: map[string]func(context.Context, Session) (acp.StopReason, error){
		"limit":  func(context.Context, Session) (acp.StopReason, error) { return acp.StopReasonMaxTokens, nil },
		"refuse": func(context.Context, Session) (acp.StopReason, error) { return acp.StopReasonRefusal, nil },
		"custom": func(context.Context, Session) (acp.StopReason, error) { return "_com.example/handoff", nil },
		"auth": func(context.Context, Session) (acp.StopReason, error) {
			return "", &acp.Error{Code: -32000, Message: "Authentication required"}
		},
		"stopped": func(context.Context, Session) (acp.StopReason, error) { return acp.StopReasonCancelled, nil },
		// A value of a newer schema is sent as it is (decision D7).
		"future": func(context.Context, Session) (acp.StopReason, error) { return "paused", nil },
	}}
	_, clientConn, recorder := newAgentHarness(t, agent, func(conn Conn) { agent.conn = conn }, nil, nil)
	ctx := testContext(t)
	session, err := clientConn.NewSession(ctx, &acp.NewSessionRequest{Cwd: "/w"})
	if err != nil {
		t.Fatal(err)
	}
	for _, text := range []string{"limit", "refuse", "custom", "auth", "stopped", "future"} {
		if _, err := clientConn.Prompt(ctx, textPrompt(session.SessionID, text)); err != nil {
			t.Fatal(err)
		}
	}
	updates := recorder.waitFor(t, func(updates []acp.SessionUpdate) bool { return countIdle(updates) == 6 })
	var idles []*acp.IdleStateUpdate
	for _, update := range updates {
		if idle, ok := update.(*acp.IdleStateUpdate); ok {
			idles = append(idles, idle)
		}
	}
	want := []acp.StopReason{acp.StopReasonMaxTokens, acp.StopReasonRefusal, "_com.example/handoff", acp.StopReasonError, acp.StopReasonCancelled, "paused"}
	for index, idle := range idles {
		if idle.StopReason != want[index] {
			t.Errorf("turn %d: stop reason %q, want %q", index, idle.StopReason, want[index])
		}
		if (idle.StopReason == acp.StopReasonError) != (idle.Error != nil) {
			t.Errorf("turn %d: error %+v beside stop reason %q", index, idle.Error, idle.StopReason)
		}
	}
	if idles[3].Error == nil || idles[3].Error.Code != -32000 || idles[3].Error.Message != "Authentication required" {
		t.Errorf("the error of the failed turn: %+v", idles[3].Error)
	}
}

// TestSpecSetBackgroundDuringRequiresAction: a background change while the
// turn is blocked repeats requires_action, not running, and the list is on
// every state update.
//
// prompt-lifecycle.mdx: "When background work starts or ends, the Agent
// SHOULD send a repeated state_update with the current state and the updated
// list."
func TestSpecSetBackgroundDuringRequiresAction(t *testing.T) {
	t.Parallel()
	agent := &turnAgent{servingAgent: &servingAgent{finished: make(chan acp.SessionID, 8)}, turns: map[string]func(context.Context, Session) (acp.StopReason, error){
		"blocked": func(ctx context.Context, session Session) (acp.StopReason, error) {
			if err := session.Update(ctx, &acp.RequiresActionStateUpdate{}); err != nil {
				return "", err
			}
			if err := session.Update(ctx, &acp.TerminalUpdate{TerminalID: "t1"}); err != nil {
				return "", err
			}
			if err := session.SetBackground(ctx, []acp.BackgroundWork{&acp.BackgroundTerminal{TerminalID: "t1"}}); err != nil {
				return "", err
			}
			return "", session.Update(ctx, &acp.RunningStateUpdate{})
		},
	}}
	_, clientConn, recorder := newAgentHarness(t, agent, func(conn Conn) { agent.conn = conn }, nil, nil)
	ctx := testContext(t)
	session, err := clientConn.NewSession(ctx, &acp.NewSessionRequest{Cwd: "/w"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := clientConn.Prompt(ctx, textPrompt(session.SessionID, "blocked")); err != nil {
		t.Fatal(err)
	}
	updates := recorder.waitFor(t, func(updates []acp.SessionUpdate) bool { return countIdle(updates) == 1 })
	var states []string
	for _, update := range updates {
		switch update := update.(type) {
		case *acp.RunningStateUpdate:
			states = append(states, fmt.Sprintf("running%d", len(update.Background)))
		case *acp.RequiresActionStateUpdate:
			states = append(states, fmt.Sprintf("requires_action%d", len(update.Background)))
		case *acp.IdleStateUpdate:
			states = append(states, fmt.Sprintf("idle%d", len(update.Background)))
		}
	}
	want := "running0 requires_action0 requires_action1 running1 idle1"
	if got := strings.Join(states, " "); got != want {
		t.Fatalf("states %s, want %s", got, want)
	}
}

// Regression (spec review 2026-12-02). Before the fix: SetBackground and SyncState report the state that the SDK tracks
// for RunTurn only. An Agent that reports foreground work with its own
// state updates (a PromptHandler, or Agent-initiated work) gets an idle
// snapshot while it reported running: the Client sees a completion.
//
// prompt-lifecycle.mdx: "When background work starts or ends, the Agent
// SHOULD send a repeated state_update with the current state and the updated
// list." session-setup.mdx: "The snapshot and subsequent live state changes
// MUST be delivered in order, without replacing a newer state with a stale
// snapshot."
func TestSpecSetBackgroundKeepsAgentReportedState(t *testing.T) {
	t.Parallel()
	h := newHarness(t, nil)
	sessionID := h.newSession(t)
	ctx := testContext(t)
	// The testAgent reports running and idle with session.Update.
	if _, err := h.client.Prompt(ctx, textPrompt(sessionID, "block")); err != nil {
		t.Fatal(err)
	}
	h.recorder.waitFor(t, func(updates []acp.SessionUpdate) bool { return strings.Contains(describe(updates), "running") })
	if err := h.agent.conn.Session(sessionID).SetBackground(ctx, []acp.BackgroundWork{}); err != nil {
		t.Fatal(err)
	}
	updates := h.recorder.waitFor(t, func(updates []acp.SessionUpdate) bool { return len(updates) == 3 })
	if _, ok := updates[2].(*acp.RunningStateUpdate); !ok {
		t.Fatalf("the snapshot after SetBackground is %s while the turn runs: %s", describe(updates[2:]), describe(updates))
	}
}

// Regression (spec review 2026-12-02). Before the fix: an unknown state_update that the Agent sends gets no background
// list, although SetBackground set one, and the SDK keeps reporting the
// turn as running or requires_action in later snapshots.
//
// prompt-lifecycle.mdx: "running, requires_action, idle, and unknown state
// updates carry an optional background list" and "An Agent that reports
// background work MUST include background on every state_update for the
// session."
func TestSpecUnknownStateCarriesBackground(t *testing.T) {
	t.Parallel()
	agent, clientConn, recorder := newServingHarness(t)
	ctx := testContext(t)
	session, err := clientConn.NewSession(ctx, &acp.NewSessionRequest{Cwd: "/w"})
	if err != nil {
		t.Fatal(err)
	}
	// ServeSession sets an empty background list.
	recorder.waitFor(t, func(updates []acp.SessionUpdate) bool { return countIdle(updates) == 1 })
	if err := agent.conn.Session(session.SessionID).Update(ctx, &acp.UnknownStateUpdate{}); err != nil {
		t.Fatal(err)
	}
	updates := recorder.waitFor(t, func(updates []acp.SessionUpdate) bool { return len(updates) == 2 })
	unknown, ok := updates[1].(*acp.UnknownStateUpdate)
	if !ok {
		t.Fatalf("got %T", updates[1])
	}
	if unknown.Background == nil {
		t.Fatal("the unknown state update has no background list after SetBackground")
	}
}

// Regression (spec review 2026-12-02). Before the fix: a background list that the Agent sends on its own state update is
// not remembered: the next snapshot of SetBackground, SyncState or RunTurn
// carries the older list, so the Client sees listed work disappear.
//
// prompt-lifecycle.mdx: "It is a snapshot. A concrete list replaces the
// previous one". session-setup.mdx: "without replacing a newer state with a
// stale snapshot".
func TestSpecAgentBackgroundListIsNotReplacedByStaleList(t *testing.T) {
	t.Parallel()
	agent, clientConn, recorder := newServingHarness(t)
	ctx := testContext(t)
	session, err := clientConn.NewSession(ctx, &acp.NewSessionRequest{Cwd: "/w"})
	if err != nil {
		t.Fatal(err)
	}
	recorder.waitFor(t, func(updates []acp.SessionUpdate) bool { return countIdle(updates) == 1 })
	handle := agent.conn.Session(session.SessionID)
	if err := handle.Update(ctx, &acp.TerminalUpdate{TerminalID: "t1"}); err != nil {
		t.Fatal(err)
	}
	if err := handle.Update(ctx, &acp.IdleStateUpdate{Background: []acp.BackgroundWork{&acp.BackgroundTerminal{TerminalID: "t1"}}}); err != nil {
		t.Fatal(err)
	}
	if err := handle.SyncState(ctx); err != nil {
		t.Fatal(err)
	}
	updates := recorder.waitFor(t, func(updates []acp.SessionUpdate) bool { return countIdle(updates) == 3 })
	last, _ := updates[len(updates)-1].(*acp.IdleStateUpdate)
	if last == nil || len(last.Background) != 1 {
		t.Fatalf("SyncState after the Agent listed t1: %+v", last)
	}
}

// rawAgentPeer is the Agent side of a connection driven with raw lines, to
// test what a client.Conn does with answers that the SDK's Agent never
// sends.
type rawAgentPeer struct {
	t       *testing.T
	writer  io.Writer
	closer  io.Closer
	scanner *bufio.Scanner
}

func newRawAgentPeer(t *testing.T, options *client.Options) (*rawAgentPeer, client.Conn, *recorder) {
	t.Helper()
	clientTransport, agentTransport := newPipeTransports()
	recorder := newRecorder()
	clientConn := client.New(transport.NewStream(clientTransport, nil), recorder, options)
	t.Cleanup(func() { _ = clientConn.Close(); _ = agentTransport.Close() })
	scanner := bufio.NewScanner(agentTransport)
	scanner.Buffer(nil, 1<<20)
	peer := &rawAgentPeer{t: t, writer: agentTransport, closer: agentTransport, scanner: scanner}
	initialized := make(chan error, 1)
	go func() {
		_, err := clientConn.Initialize(testContext(t), &acp.InitializeRequest{Info: acp.Implementation{Name: "c", Version: "1"}})
		initialized <- err
	}()
	_, id := peer.request()
	peer.send(`{"jsonrpc":"2.0","id":` + string(id) + `,"result":{"protocolVersion":2,"info":{"name":"a","version":"1"},"capabilities":{"session":{}}}}`)
	if err := <-initialized; err != nil {
		t.Fatal(err)
	}
	return peer, clientConn, recorder
}

// request reads the next message and returns its method and ID.
func (p *rawAgentPeer) request() (string, jsontext.Value) {
	p.t.Helper()
	lines := make(chan string, 1)
	go func() {
		if p.scanner.Scan() {
			lines <- p.scanner.Text()
		}
		close(lines)
	}()
	select {
	case line, ok := <-lines:
		if !ok {
			p.t.Fatalf("no message: %v", p.scanner.Err())
		}
		var envelope struct {
			ID     jsontext.Value `json:"id"`
			Method string         `json:"method"`
		}
		if err := json.Unmarshal([]byte(line), &envelope); err != nil {
			p.t.Fatalf("decode %s: %v", line, err)
		}
		return envelope.Method, envelope.ID
	case <-time.After(testTimeout):
		p.t.Fatal("timed out")
		return "", nil
	}
}

func (p *rawAgentPeer) send(line string) {
	p.t.Helper()
	if _, err := io.WriteString(p.writer, line+"\n"); err != nil {
		p.t.Fatal(err)
	}
}

// TestSpecPromptResponseNeedsMessageID: the Client does not accept a
// prompt response without a messageId.
//
// prompt-lifecycle.mdx: "The opaque ID of the inserted user message. This
// field is a required, non-null string. Omission and explicit null are
// invalid."
func TestSpecPromptResponseNeedsMessageID(t *testing.T) {
	t.Parallel()
	for _, strict := range []bool{true, false} {
		for _, result := range []string{`{}`, `{"messageId":null}`, `{"messageId":5}`} {
			t.Run(fmt.Sprintf("%s strict=%v", result, strict), func(t *testing.T) {
				t.Parallel()
				peer, clientConn, _ := newRawAgentPeer(t, &client.Options{StrictDecoding: strict})
				errs := make(chan error, 1)
				go func() {
					response, err := clientConn.Prompt(testContext(t), textPrompt("s", "x"))
					if err == nil {
						err = fmt.Errorf("no error, messageId %q", response.MessageID)
					}
					errs <- err
				}()
				method, id := peer.request()
				if method != acp.MethodSessionPrompt {
					t.Fatalf("got %s", method)
				}
				peer.send(`{"jsonrpc":"2.0","id":` + string(id) + `,"result":` + result + `}`)
				if err := <-errs; err == nil || strings.HasPrefix(err.Error(), "no error") {
					t.Fatalf("Prompt accepted %s: %v", result, err)
				}
			})
		}
	}
}

// TestSpecPromptInsertedAfterCancelRequest: when the caller's context ends,
// Prompt sends $/cancel_request; an Agent that inserted the message anyway
// answers with its messageId, and Prompt returns it, not an error.
//
// cancellation.mdx: "Both kinds of cancellation answer session/prompt with
// -32800 only before the user message is inserted. Once it is inserted, the
// Agent responds successfully with its messageId".
func TestSpecPromptInsertedAfterCancelRequest(t *testing.T) {
	t.Parallel()
	peer, clientConn, _ := newRawAgentPeer(t, nil)
	ctx, cancel := context.WithCancel(testContext(t))
	type result struct {
		response *acp.PromptResponse
		err      error
	}
	results := make(chan result, 1)
	go func() {
		response, err := clientConn.Prompt(ctx, textPrompt("s", "x"))
		results <- result{response, err}
	}()
	_, id := peer.request()
	cancel()
	method, _ := peer.request()
	if method != "$/cancel_request" {
		t.Fatalf("got %s, want $/cancel_request", method)
	}
	peer.send(`{"jsonrpc":"2.0","id":` + string(id) + `,"result":{"messageId":"m1"}}`)
	got := <-results
	if got.err != nil || got.response.MessageID != "m1" {
		t.Fatalf("got %+v, %v", got.response, got.err)
	}
}

// Regression (spec review 2026-12-02). Before the fix: when the connection ends before a prompt's answer, Prompt
// returns ErrClosed, not ErrPromptOutcomeUnknown, although the message may
// have been inserted. A caller that retries only on ErrPromptOutcomeUnknown
// misses the case that the spec's retry rules are for.
//
// prompt-lifecycle.mdx: "A Client that never receives the response to a
// session/prompt request cannot tell whether the message was inserted."
// client.go: "ErrPromptOutcomeUnknown means no answer arrived and the
// message may have been inserted."
func TestSpecPromptOutcomeUnknownOnConnectionLoss(t *testing.T) {
	t.Parallel()
	peer, clientConn, _ := newRawAgentPeer(t, nil)
	errs := make(chan error, 1)
	go func() {
		_, err := clientConn.Prompt(testContext(t), textPrompt("s", "x"))
		errs <- err
	}()
	if method, _ := peer.request(); method != acp.MethodSessionPrompt {
		t.Fatalf("got %s", method)
	}
	// The Agent may have inserted the message; the connection ends first.
	_ = peer.closer.Close()
	err := <-errs
	if !errors.Is(err, client.ErrPromptOutcomeUnknown) {
		t.Fatalf("got %v, want ErrPromptOutcomeUnknown", err)
	}
}

// Regression (spec review 2026-12-02). Before the fix: an invalid response
// to session/prompt, for example one with neither result nor error, makes
// Prompt return an internal error. The Agent may have inserted the
// message, so the outcome is unknown.
func TestSpecPromptOutcomeUnknownOnInvalidResponse(t *testing.T) {
	t.Parallel()
	peer, clientConn, _ := newRawAgentPeer(t, nil)
	errs := make(chan error, 1)
	go func() {
		_, err := clientConn.Prompt(testContext(t), textPrompt("s", "x"))
		errs <- err
	}()
	method, id := peer.request()
	if method != acp.MethodSessionPrompt {
		t.Fatalf("got %s", method)
	}
	peer.send(`{"jsonrpc":"2.0","id":` + string(id) + `}`)
	err := <-errs
	if !errors.Is(err, client.ErrPromptOutcomeUnknown) {
		t.Fatalf("got %v, want ErrPromptOutcomeUnknown", err)
	}
}

// TestSpecRetryOfTakenPromptSharesInsertion: a retry that arrives after the
// Agent took the first request with NextPrompt, and before Insert, is not
// held again: Insert answers both with one messageId and one turn.
//
// prompt-lifecycle.mdx: "A prompt with this key that is not inserted yet
// [...]: Doesn't hold a second prompt. Answers this request when it answers
// the first one, with the same outcome."
func TestSpecRetryOfTakenPromptSharesInsertion(t *testing.T) {
	t.Parallel()
	entered := make(chan struct{}, 1)
	release := make(chan struct{})
	agent, clientConn, recorder := newServingHarness(t, func(agent *servingAgent) {
		agent.beforeInsert = func(*QueuedPrompt) {
			entered <- struct{}{}
			<-release
		}
	})
	ctx := testContext(t)
	session, err := clientConn.NewSession(ctx, &acp.NewSessionRequest{Cwd: "/w"})
	if err != nil {
		t.Fatal(err)
	}
	type result struct {
		response *acp.PromptResponse
		err      error
	}
	results := make(chan result, 2)
	send := func() {
		request := textPrompt(session.SessionID, "one")
		request.IdempotencyKey = "k"
		response, err := clientConn.Prompt(ctx, request)
		results <- result{response, err}
	}
	go send()
	<-entered
	go send()
	waitUntil(t, func() bool {
		internals(agent.conn).queue.mutex.Lock()
		defer internals(agent.conn).queue.mutex.Unlock()
		entry := internals(agent.conn).queue.sessions[session.SessionID].keys["k"]
		return entry != nil && entry.pending != nil && len(entry.pending.retries) == 1
	})
	if internals(agent.conn).queue.Len(session.SessionID) != 0 {
		t.Fatal("the retry was held a second time")
	}
	close(release)
	first, second := <-results, <-results
	if first.err != nil || second.err != nil || first.response.MessageID != second.response.MessageID {
		t.Fatalf("results %+v %v, %+v %v", first.response, first.err, second.response, second.err)
	}
	updates := recorder.waitFor(t, func(updates []acp.SessionUpdate) bool { return strings.Contains(describe(updates), "echo: one") })
	if count := strings.Count(describe(updates), "user_message("); count != 1 {
		t.Fatalf("%d user messages: %s", count, describe(updates))
	}
}

// TestSpecCancelWhileBlockedThenNewPrompt: session/cancel while the turn
// waits for the user ends it with idle(cancelled). A prompt received after
// the cancel, while the turn is stopping, is not withdrawn, and its turn
// starts after that idle and is not cancelled.
//
// prompt-lifecycle.mdx, lifecycle examples: "Cancellation while blocked:
// requires_action -> cancellation cleanup -> idle(cancelled)" and "A new
// prompt B arrives while foreground work A is stopping: session/cancel ->
// receive B -> final updates for A -> idle(cancelled) -> running for B."
func TestSpecCancelWhileBlockedThenNewPrompt(t *testing.T) {
	t.Parallel()
	stopping := make(chan struct{})
	finish := make(chan struct{})
	agent := &turnAgent{servingAgent: &servingAgent{finished: make(chan acp.SessionID, 8)}, turns: map[string]func(context.Context, Session) (acp.StopReason, error){
		"wait": func(ctx context.Context, session Session) (acp.StopReason, error) {
			if err := session.Update(ctx, &acp.RequiresActionStateUpdate{}); err != nil {
				return "", err
			}
			<-ctx.Done()
			close(stopping)
			<-finish
			_ = session.Update(session.(*agentSession).sendContext(), &acp.AgentMessageChunk{MessageID: "final", Content: acp.Text("cleanup")})
			return "", ctx.Err()
		},
	}}
	_, clientConn, recorder := newAgentHarness(t, agent, func(conn Conn) { agent.conn = conn }, nil, nil)
	ctx := testContext(t)
	session, err := clientConn.NewSession(ctx, &acp.NewSessionRequest{Cwd: "/w"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := clientConn.Prompt(ctx, textPrompt(session.SessionID, "wait")); err != nil {
		t.Fatal(err)
	}
	recorder.waitFor(t, func(updates []acp.SessionUpdate) bool {
		return slices.ContainsFunc(updates, func(update acp.SessionUpdate) bool { _, ok := update.(*acp.RequiresActionStateUpdate); return ok })
	})
	if err := clientConn.CancelSession(ctx, &acp.CancelSessionNotification{SessionID: session.SessionID}); err != nil {
		t.Fatal(err)
	}
	<-stopping
	type result struct {
		response *acp.PromptResponse
		err      error
	}
	results := make(chan result, 1)
	go func() {
		response, err := clientConn.Prompt(ctx, textPrompt(session.SessionID, "next"))
		results <- result{response, err}
	}()
	waitUntil(t, func() bool { return internals(agent.conn).queue.Len(session.SessionID) == 1 })
	close(finish)
	next := <-results
	if next.err != nil {
		t.Fatalf("the prompt received after session/cancel: %v", next.err)
	}
	updates := recorder.waitFor(t, func(updates []acp.SessionUpdate) bool { return countIdle(updates) == 2 })
	want := "running *acp.RequiresActionStateUpdate agent_chunk(cleanup) idle(cancelled) user_message(" + string(next.response.MessageID) + ") running idle(end_turn)"
	if got := describe(updates[1:]); !strings.HasSuffix(got, want) {
		t.Fatalf("got  %s\nwant ...%s", got, want)
	}
}

// A session/prompt that arrives while a session/close for its session is in
// progress gets -32800: the close prevents the insertion, and the close can
// still fail, so -32002 would be wrong.
//
// session-setup.mdx: when closing prevents insertion, the Agent MUST answer
// the pending session/prompt with -32800.
func TestSpecPromptDuringCloseIsCancelled(t *testing.T) {
	t.Parallel()
	closing := make(chan struct{})
	release := make(chan struct{})
	agent := &servingAgent{finished: make(chan acp.SessionID, 8)}
	agent.closeHook = func() {
		close(closing)
		<-release
	}
	_, clientConn, _ := newAgentHarness(t, agent, func(conn Conn) { agent.conn = conn }, nil, nil)
	ctx := testContext(t)
	session, err := clientConn.NewSession(ctx, &acp.NewSessionRequest{Cwd: "/w"})
	if err != nil {
		t.Fatal(err)
	}
	closed := make(chan error, 1)
	go func() {
		_, err := clientConn.CloseSession(ctx, &acp.CloseSessionRequest{SessionID: session.SessionID})
		closed <- err
	}()
	select {
	case <-closing:
	case <-ctx.Done():
		t.Fatal("the close did not reach the Agent")
	}
	_, err = clientConn.Prompt(ctx, &acp.PromptRequest{SessionID: session.SessionID, Prompt: []acp.ContentBlock{acp.Text("late")}})
	close(release)
	var acpError *acp.Error
	if !errors.As(err, &acpError) || acpError.Code != acp.ErrorCodeRequestCancelled {
		t.Fatalf("prompt during close: got %v, want -32800", err)
	}
	if err := <-closed; err != nil {
		t.Fatal(err)
	}
}
