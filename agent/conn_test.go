package agent

import (
	"bufio"
	"context"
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

const testTimeout = 10 * time.Second

// pipeTransport is one end of an in-memory connection.
type pipeTransport struct {
	io.Reader
	io.Writer
	closers []io.Closer
}

func (p *pipeTransport) Close() error {
	var errs []error
	for _, closer := range p.closers {
		errs = append(errs, closer.Close())
	}
	return errors.Join(errs...)
}

func newPipeTransports() (*pipeTransport, *pipeTransport) {
	clientReader, agentWriter := io.Pipe()
	agentReader, clientWriter := io.Pipe()
	clientConn := &pipeTransport{Reader: clientReader, Writer: clientWriter, closers: []io.Closer{clientReader, clientWriter}}
	agent := &pipeTransport{Reader: agentReader, Writer: agentWriter, closers: []io.Closer{agentReader, agentWriter}}
	return clientConn, agent
}

func testContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
	t.Cleanup(cancel)
	return ctx
}

// testAgent is a deterministic Agent for tests. Each prompt runs one turn:
// running, an agent message that echoes the prompt text, idle. A prompt
// whose text is "block" waits until unblock is closed or the turn is
// cancelled.
type testAgent struct {
	conn    Conn
	queue   PromptQueue
	unblock chan struct{}

	mutex     sync.Mutex
	sessions  map[acp.SessionID]context.CancelFunc
	turns     map[acp.SessionID]context.CancelFunc
	nextID    int
	cancelled []acp.SessionID
	insertErr []error
	// closeGate, when set, blocks CloseSession until it is closed.
	closeGate chan struct{}
	// closeEntered is closed when CloseSession starts, if set.
	closeEntered chan struct{}
	// keepTurnsOnClose leaves running turns alone in CloseSession, so that
	// the SDK's own cleanup is what the test sees.
	keepTurnsOnClose bool
}

func newTestAgent() *testAgent {
	return &testAgent{
		unblock:  make(chan struct{}),
		sessions: map[acp.SessionID]context.CancelFunc{},
		turns:    map[acp.SessionID]context.CancelFunc{},
	}
}

func (a *testAgent) id(prefix string) string {
	a.mutex.Lock()
	defer a.mutex.Unlock()
	a.nextID++
	return fmt.Sprintf("%s_%d", prefix, a.nextID)
}

func (a *testAgent) NewSession(context.Context, *acp.NewSessionRequest) (*acp.NewSessionResponse, error) {
	sessionID := acp.SessionID(a.id("sess"))
	a.start(sessionID)
	return &acp.NewSessionResponse{SessionID: sessionID}, nil
}

func (a *testAgent) ResumeSession(ctx context.Context, request *acp.ResumeSessionRequest) (*acp.ResumeSessionResponse, error) {
	session := a.conn.Session(request.SessionID)
	if request.ReplayFrom != nil {
		if _, ok := request.ReplayFrom.(*acp.ReplayFromStart); !ok {
			return nil, acp.InvalidParamsError("unsupported replayFrom")
		}
		for index := range 20 {
			if err := session.Update(ctx, &acp.AgentMessage{
				MessageID: acp.MessageID(fmt.Sprintf("history_%d", index)),
				Content:   acp.PatchValue([]acp.ContentBlock{&acp.TextContent{Text: "old"}}),
			}); err != nil {
				return nil, err
			}
		}
		if err := session.Update(ctx, &acp.ReplayComplete{}); err != nil {
			return nil, err
		}
	}
	if err := session.Update(ctx, &acp.IdleStateUpdate{}); err != nil {
		return nil, err
	}
	a.queue.Reopen(request.SessionID)
	a.start(request.SessionID)
	return &acp.ResumeSessionResponse{}, nil
}

func (a *testAgent) ListSessions(context.Context, *acp.ListSessionsRequest) (*acp.ListSessionsResponse, error) {
	return &acp.ListSessionsResponse{Sessions: []acp.SessionInfo{}}, nil
}

func (a *testAgent) CloseSession(ctx context.Context, request *acp.CloseSessionRequest) (*acp.CloseSessionResponse, error) {
	if a.closeEntered != nil {
		close(a.closeEntered)
	}
	if a.closeGate != nil {
		<-a.closeGate
	}
	a.queue.Close(request.SessionID)
	if a.keepTurnsOnClose {
		return &acp.CloseSessionResponse{}, nil
	}
	a.mutex.Lock()
	stop := a.sessions[request.SessionID]
	delete(a.sessions, request.SessionID)
	a.mutex.Unlock()
	if stop != nil {
		stop()
	}
	return &acp.CloseSessionResponse{}, nil
}

// DeleteSession deletes like CloseSession closes. The session's held
// prompts are left to the SDK's close flow.
func (a *testAgent) DeleteSession(ctx context.Context, request *acp.DeleteSessionRequest) (*acp.DeleteSessionResponse, error) {
	if !a.keepTurnsOnClose {
		if _, err := a.CloseSession(ctx, &acp.CloseSessionRequest{SessionID: request.SessionID}); err != nil {
			return nil, err
		}
	}
	return &acp.DeleteSessionResponse{}, nil
}

func (a *testAgent) Prompt(_ context.Context, call *PromptCall) {
	a.queue.Add(call)
}

func (a *testAgent) Cancel(_ context.Context, notification *acp.CancelSessionNotification) {
	a.queue.Cancel(notification.SessionID)
	a.mutex.Lock()
	a.cancelled = append(a.cancelled, notification.SessionID)
	stop := a.turns[notification.SessionID]
	a.mutex.Unlock()
	if stop != nil {
		stop()
	}
}

// start runs the session's prompt loop until the session closes.
func (a *testAgent) start(sessionID acp.SessionID) {
	ctx, cancel := context.WithCancel(context.Background())
	a.mutex.Lock()
	if previous := a.sessions[sessionID]; previous != nil {
		previous()
	}
	a.sessions[sessionID] = cancel
	a.mutex.Unlock()
	go a.serveSession(ctx, a.conn.Session(sessionID))
}

func (a *testAgent) serveSession(ctx context.Context, session Session) {
	for {
		prompt, err := a.queue.Next(ctx, session.ID())
		if err != nil {
			return
		}
		messageID := acp.MessageID(a.id("msg_user"))
		if err := prompt.Insert(ctx, messageID); err != nil {
			a.mutex.Lock()
			a.insertErr = append(a.insertErr, err)
			a.mutex.Unlock()
			continue
		}
		a.runTurn(ctx, session, prompt.Request())
	}
}

func (a *testAgent) runTurn(ctx context.Context, session Session, request *acp.PromptRequest) {
	turnCtx, cancel := context.WithCancel(ctx)
	a.mutex.Lock()
	a.turns[session.ID()] = cancel
	a.mutex.Unlock()
	defer cancel()
	_ = session.Update(ctx, &acp.RunningStateUpdate{})
	text := ""
	if block, ok := request.Prompt[0].(*acp.TextContent); ok {
		text = block.Text
	}
	stopReason := acp.StopReasonEndTurn
	switch text {
	case "block":
		select {
		case <-a.unblock:
		case <-turnCtx.Done():
			stopReason = acp.StopReasonCancelled
		}
	case "permission":
		response, err := session.RequestPermission(turnCtx, &acp.RequestPermissionRequest{
			Title:   "Run it?",
			Subject: &acp.ToolCallPermissionSubject{ToolCall: acp.ToolCallUpdate{ToolCallID: "call_1"}},
			Options: []acp.PermissionOption{{OptionID: "allow", Name: "Allow", Kind: acp.PermissionOptionKindAllowOnce}},
		})
		switch {
		case err != nil:
			stopReason = acp.StopReasonCancelled
		default:
			if selected, ok := response.Outcome.(*acp.SelectedPermissionOutcome); ok {
				text = "selected " + string(selected.OptionID)
			} else {
				text = "not approved"
			}
		}
	}
	if stopReason == acp.StopReasonEndTurn {
		_ = session.Update(ctx, &acp.AgentMessageChunk{MessageID: acp.MessageID(a.id("msg_agent")), Content: &acp.TextContent{Text: "echo: " + text}})
	}
	_ = session.Update(ctx, &acp.IdleStateUpdate{StopReason: stopReason})
}

// recorder is a client.Handler that records updates.
type recorder struct {
	mutex       sync.Mutex
	updates     []acp.SessionUpdate
	changed     chan struct{}
	permissions func(ctx context.Context, request *acp.RequestPermissionRequest) (*acp.RequestPermissionResponse, error)
	// onUpdate, when set, runs in SessionUpdate with its context.
	onUpdate func(ctx context.Context)
}

func newRecorder() *recorder {
	return &recorder{changed: make(chan struct{}, 1)}
}

func (r *recorder) SessionUpdate(ctx context.Context, notification *acp.UpdateSessionNotification) {
	if r.onUpdate != nil {
		r.onUpdate(ctx)
	}
	r.mutex.Lock()
	r.updates = append(r.updates, notification.Update)
	r.mutex.Unlock()
	select {
	case r.changed <- struct{}{}:
	default:
	}
}

func (r *recorder) RequestPermission(ctx context.Context, request *acp.RequestPermissionRequest) (*acp.RequestPermissionResponse, error) {
	if r.permissions != nil {
		return r.permissions(ctx, request)
	}
	return &acp.RequestPermissionResponse{Outcome: &acp.SelectedPermissionOutcome{OptionID: "allow"}}, nil
}

func (r *recorder) snapshot() []acp.SessionUpdate {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	return slices.Clone(r.updates)
}

// waitFor waits until the recorded updates satisfy done.
func (r *recorder) waitFor(t *testing.T, done func([]acp.SessionUpdate) bool) []acp.SessionUpdate {
	t.Helper()
	timer := time.NewTimer(testTimeout)
	defer timer.Stop()
	for {
		if updates := r.snapshot(); done(updates) {
			return updates
		}
		select {
		case <-r.changed:
		case <-timer.C:
			t.Fatalf("timed out; updates: %s", describe(r.snapshot()))
		}
	}
}

// countIdle counts idle state updates.
func countIdle(updates []acp.SessionUpdate) int {
	count := 0
	for _, update := range updates {
		if _, ok := update.(*acp.IdleStateUpdate); ok {
			count++
		}
	}
	return count
}

func describe(updates []acp.SessionUpdate) string {
	var parts []string
	for _, update := range updates {
		switch update := update.(type) {
		case *acp.IdleStateUpdate:
			parts = append(parts, "idle("+string(update.StopReason)+")")
		case *acp.RunningStateUpdate:
			parts = append(parts, "running")
		case *acp.UserMessage:
			parts = append(parts, "user_message("+string(update.MessageID)+")")
		case *acp.AgentMessageChunk:
			text := ""
			if block, ok := update.Content.(*acp.TextContent); ok {
				text = block.Text
			}
			parts = append(parts, "agent_chunk("+text+")")
		default:
			parts = append(parts, fmt.Sprintf("%T", update))
		}
	}
	return strings.Join(parts, " ")
}

type harness struct {
	agent    *testAgent
	client   client.Conn
	recorder *recorder
	served   chan error
}

func newHarness(t *testing.T, options *Options) *harness {
	t.Helper()
	clientTransport, agentTransport := newPipeTransports()
	agent := newTestAgent()
	if options == nil {
		options = &Options{}
	}
	if options.Info.Name == "" {
		options.Info = acp.Implementation{Name: "test-agent", Version: "1.0.0"}
	}
	options.StrictDecoding = true
	agent.conn = New(transport.NewStream(agentTransport, nil), options)
	served := make(chan error, 1)
	go func() { served <- serveHandler(agent.conn, agent) }()
	recorder := newRecorder()
	clientConn := client.New(transport.NewStream(clientTransport, nil), recorder, &client.Options{StrictDecoding: true})
	h := &harness{agent: agent, client: clientConn, recorder: recorder, served: served}
	t.Cleanup(func() {
		close(agent.unblock)
		_ = clientConn.Close()
		select {
		case err := <-served:
			if err != nil {
				t.Errorf("Serve: %v", err)
			}
		case <-time.After(testTimeout):
			t.Error("Serve did not return after the client closed")
		}
	})
	return h
}

func (h *harness) initialize(t *testing.T) *acp.InitializeResponse {
	t.Helper()
	response, err := h.client.Initialize(testContext(t), &acp.InitializeRequest{Info: acp.Implementation{Name: "test-client", Version: "1.0.0"}})
	if err != nil {
		t.Fatal(err)
	}
	return response
}

func (h *harness) newSession(t *testing.T) acp.SessionID {
	t.Helper()
	h.initialize(t)
	response, err := h.client.NewSession(testContext(t), &acp.NewSessionRequest{Cwd: "/work"})
	if err != nil {
		t.Fatal(err)
	}
	return response.SessionID
}

func textPrompt(sessionID acp.SessionID, text string) *acp.PromptRequest {
	return &acp.PromptRequest{SessionID: sessionID, Prompt: []acp.ContentBlock{&acp.TextContent{Text: text}}}
}

func TestInitialize(t *testing.T) {
	t.Parallel()
	h := newHarness(t, nil)
	response := h.initialize(t)
	if response.ProtocolVersion != 2 || response.Info.Name != "test-agent" {
		t.Fatalf("got %+v", response)
	}
	if response.Capabilities == nil || response.Capabilities.Session == nil {
		t.Fatal("capabilities.session is not advertised")
	}
}

func TestPromptLifecycle(t *testing.T) {
	t.Parallel()
	h := newHarness(t, nil)
	sessionID := h.newSession(t)
	response, err := h.client.Prompt(testContext(t), textPrompt(sessionID, "hello"))
	if err != nil {
		t.Fatal(err)
	}
	updates := h.recorder.waitFor(t, func(updates []acp.SessionUpdate) bool { return countIdle(updates) == 1 })
	got := describe(updates)
	want := fmt.Sprintf("user_message(%s) running agent_chunk(echo: hello) idle(end_turn)", response.MessageID)
	if got != want {
		t.Fatalf("\ngot:  %s\nwant: %s", got, want)
	}
}

func TestPromptForUnknownSession(t *testing.T) {
	t.Parallel()
	h := newHarness(t, nil)
	h.initialize(t)
	_, err := h.client.Prompt(testContext(t), textPrompt("nope", "hello"))
	acpError, ok := errors.AsType[*acp.Error](err)
	if !ok || acpError.Code != acp.ErrorCodeResourceNotFound {
		t.Fatalf("got %v, want -32002", err)
	}
	data, dataErr := acpError.SessionNotFound()
	if dataErr != nil || data.SessionID != "nope" {
		t.Fatalf("data: %+v %v", data, dataErr)
	}
}

// TestHeldPromptsAndCancel: a prompt sent during work is held; session/cancel
// withdraws it with -32800; a prompt sent after the cancel is inserted.
func TestHeldPromptsAndCancel(t *testing.T) {
	t.Parallel()
	h := newHarness(t, nil)
	sessionID := h.newSession(t)
	ctx := testContext(t)
	if _, err := h.client.Prompt(ctx, textPrompt(sessionID, "block")); err != nil {
		t.Fatal(err)
	}
	h.recorder.waitFor(t, func(updates []acp.SessionUpdate) bool {
		return slices.ContainsFunc(updates, func(update acp.SessionUpdate) bool { _, ok := update.(*acp.RunningStateUpdate); return ok })
	})
	heldErr := make(chan error, 1)
	go func() {
		_, err := h.client.Prompt(ctx, textPrompt(sessionID, "held"))
		heldErr <- err
	}()
	waitUntil(t, func() bool { return h.agent.queue.Len(sessionID) == 1 })
	if err := h.client.CancelSession(ctx, &acp.CancelSessionNotification{SessionID: sessionID}); err != nil {
		t.Fatal(err)
	}
	if err := <-heldErr; !errors.Is(err, acp.ErrorCodeRequestCancelled) {
		t.Fatalf("held prompt: got %v, want -32800", err)
	}
	after, err := h.client.Prompt(ctx, textPrompt(sessionID, "after"))
	if err != nil {
		t.Fatal(err)
	}
	updates := h.recorder.waitFor(t, func(updates []acp.SessionUpdate) bool { return countIdle(updates) == 2 })
	got := describe(updates)
	if !strings.Contains(got, "idle(cancelled) user_message("+string(after.MessageID)+") running agent_chunk(echo: after) idle(end_turn)") &&
		!strings.Contains(got, "user_message("+string(after.MessageID)+") idle(cancelled)") {
		t.Fatalf("unexpected order: %s", got)
	}
	if strings.Contains(got, "echo: held") {
		t.Fatalf("the withdrawn prompt ran: %s", got)
	}
}

func TestPromptIdempotencyKey(t *testing.T) {
	t.Parallel()
	h := newHarness(t, nil)
	sessionID := h.newSession(t)
	ctx := testContext(t)
	request := textPrompt(sessionID, "hello")
	request.IdempotencyKey = "key-1"
	first, err := h.client.Prompt(ctx, request)
	if err != nil {
		t.Fatal(err)
	}
	h.recorder.waitFor(t, func(updates []acp.SessionUpdate) bool { return countIdle(updates) == 1 })
	retry := textPrompt(sessionID, "hello")
	retry.IdempotencyKey = "key-1"
	second, err := h.client.Prompt(ctx, retry)
	if err != nil {
		t.Fatal(err)
	}
	if first.MessageID != second.MessageID {
		t.Fatalf("retry got messageId %s, want %s", second.MessageID, first.MessageID)
	}
	// The same key in another session is a new submission.
	other := h.newSessionOnly(t)
	third := textPrompt(other, "hello")
	third.IdempotencyKey = "key-1"
	response, err := h.client.Prompt(ctx, third)
	if err != nil {
		t.Fatal(err)
	}
	if response.MessageID == first.MessageID {
		t.Fatal("a key in another session reused the messageId")
	}
}

func (h *harness) newSessionOnly(t *testing.T) acp.SessionID {
	t.Helper()
	response, err := h.client.NewSession(testContext(t), &acp.NewSessionRequest{Cwd: "/work"})
	if err != nil {
		t.Fatal(err)
	}
	return response.SessionID
}

// TestHeldPromptRetryShareOutcome: a retry of a held prompt is not held a
// second time, and both requests get the same outcome.
func TestHeldPromptRetryShareOutcome(t *testing.T) {
	t.Parallel()
	h := newHarness(t, nil)
	sessionID := h.newSession(t)
	ctx := testContext(t)
	if _, err := h.client.Prompt(ctx, textPrompt(sessionID, "block")); err != nil {
		t.Fatal(err)
	}
	type result struct {
		response *acp.PromptResponse
		err      error
	}
	results := make(chan result, 2)
	for range 2 {
		go func() {
			request := textPrompt(sessionID, "queued")
			request.IdempotencyKey = "same"
			response, err := h.client.Prompt(ctx, request)
			results <- result{response, err}
		}()
	}
	waitUntil(t, func() bool { return h.agent.queue.Len(sessionID) == 1 })
	h.agent.unblock <- struct{}{}
	first, second := <-results, <-results
	if first.err != nil || second.err != nil {
		t.Fatalf("errors: %v, %v", first.err, second.err)
	}
	if first.response.MessageID != second.response.MessageID {
		t.Fatalf("different messageIds: %s, %s", first.response.MessageID, second.response.MessageID)
	}
	updates := h.recorder.waitFor(t, func(updates []acp.SessionUpdate) bool { return countIdle(updates) == 2 })
	if count := strings.Count(describe(updates), "echo: queued"); count != 1 {
		t.Fatalf("the prompt ran %d times: %s", count, describe(updates))
	}
}

// TestCancelHeldPromptWithContext: cancelling the context of a held prompt
// sends $/cancel_request, and the withdrawn prompt gets -32800.
func TestCancelHeldPromptWithContext(t *testing.T) {
	t.Parallel()
	h := newHarness(t, nil)
	sessionID := h.newSession(t)
	if _, err := h.client.Prompt(testContext(t), textPrompt(sessionID, "block")); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(testContext(t))
	errs := make(chan error, 1)
	go func() {
		_, err := h.client.Prompt(ctx, textPrompt(sessionID, "held"))
		errs <- err
	}()
	waitUntil(t, func() bool { return h.agent.queue.Len(sessionID) == 1 })
	cancel()
	if err := <-errs; !errors.Is(err, acp.ErrorCodeRequestCancelled) {
		t.Fatalf("got %v, want -32800", err)
	}
}

func TestPermissionRequest(t *testing.T) {
	t.Parallel()
	h := newHarness(t, nil)
	sessionID := h.newSession(t)
	if _, err := h.client.Prompt(testContext(t), textPrompt(sessionID, "permission")); err != nil {
		t.Fatal(err)
	}
	updates := h.recorder.waitFor(t, func(updates []acp.SessionUpdate) bool { return countIdle(updates) == 1 })
	if !strings.Contains(describe(updates), "echo: selected allow") {
		t.Fatalf("got %s", describe(updates))
	}
}

// TestCancelDuringPermission: session/cancel while the Agent waits for a
// permission answer. The Agent withdraws the request with
// $/cancel_request, the Client handler sees its context cancelled, and the
// turn ends with idle(cancelled).
func TestCancelDuringPermission(t *testing.T) {
	t.Parallel()
	h := newHarness(t, nil)
	asked := make(chan struct{})
	handlerCancelled := make(chan struct{})
	h.recorder.permissions = func(ctx context.Context, _ *acp.RequestPermissionRequest) (*acp.RequestPermissionResponse, error) {
		close(asked)
		<-ctx.Done()
		close(handlerCancelled)
		return nil, ctx.Err()
	}
	sessionID := h.newSession(t)
	if _, err := h.client.Prompt(testContext(t), textPrompt(sessionID, "permission")); err != nil {
		t.Fatal(err)
	}
	<-asked
	if err := h.client.CancelSession(testContext(t), &acp.CancelSessionNotification{SessionID: sessionID}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-handlerCancelled:
	case <-time.After(testTimeout):
		t.Fatal("the permission handler was not cancelled")
	}
	updates := h.recorder.waitFor(t, func(updates []acp.SessionUpdate) bool { return countIdle(updates) == 1 })
	if !strings.HasSuffix(describe(updates), "idle(cancelled)") {
		t.Fatalf("got %s", describe(updates))
	}
}

// TestResumeReturnsAfterReplay checks that ResumeSession returns after the
// handler has seen every replayed update.
func TestResumeReturnsAfterReplay(t *testing.T) {
	t.Parallel()
	h := newHarness(t, nil)
	h.initialize(t)
	_, err := h.client.ResumeSession(testContext(t), &acp.ResumeSessionRequest{SessionID: "old", Cwd: "/work", ReplayFrom: &acp.ReplayFromStart{}})
	if err != nil {
		t.Fatal(err)
	}
	updates := h.recorder.snapshot()
	if len(updates) != 22 {
		t.Fatalf("ResumeSession returned after %d of 22 updates", len(updates))
	}
	if _, ok := updates[20].(*acp.ReplayComplete); !ok {
		t.Fatalf("update 20 is %T", updates[20])
	}
}

func TestCloseSession(t *testing.T) {
	t.Parallel()
	h := newHarness(t, nil)
	sessionID := h.newSession(t)
	ctx := testContext(t)
	if _, err := h.client.CloseSession(ctx, &acp.CloseSessionRequest{SessionID: sessionID}); err != nil {
		t.Fatal(err)
	}
	// The Agent cannot send for the closed session any more.
	if err := h.agent.conn.Session(sessionID).Update(ctx, &acp.RunningStateUpdate{}); !errors.Is(err, ErrSessionClosed) {
		t.Fatalf("update after close: got %v, want ErrSessionClosed", err)
	}
	// Closing again succeeds, and a prompt fails with -32002.
	if _, err := h.client.CloseSession(ctx, &acp.CloseSessionRequest{SessionID: sessionID}); err != nil {
		t.Fatal(err)
	}
	if _, err := h.client.Prompt(ctx, textPrompt(sessionID, "hello")); !errors.Is(err, acp.ErrorCodeResourceNotFound) {
		t.Fatalf("prompt after close: got %v", err)
	}
}

// TestCloseCancelsHeldPrompts: session/close answers held prompts with
// -32800 before its own response.
func TestCloseCancelsHeldPrompts(t *testing.T) {
	t.Parallel()
	h := newHarness(t, nil)
	sessionID := h.newSession(t)
	ctx := testContext(t)
	if _, err := h.client.Prompt(ctx, textPrompt(sessionID, "block")); err != nil {
		t.Fatal(err)
	}
	errs := make(chan error, 1)
	go func() {
		_, err := h.client.Prompt(ctx, textPrompt(sessionID, "held"))
		errs <- err
	}()
	waitUntil(t, func() bool { return h.agent.queue.Len(sessionID) == 1 })
	if _, err := h.client.CloseSession(ctx, &acp.CloseSessionRequest{SessionID: sessionID}); err != nil {
		t.Fatal(err)
	}
	if err := <-errs; !errors.Is(err, acp.ErrorCodeRequestCancelled) {
		t.Fatalf("held prompt: got %v, want -32800", err)
	}
}

func TestRequestValidation(t *testing.T) {
	t.Parallel()
	h := newHarness(t, nil)
	sessionID := h.newSession(t)
	ctx := testContext(t)
	if _, err := h.client.NewSession(ctx, &acp.NewSessionRequest{Cwd: "relative/path"}); !errors.Is(err, acp.ErrorCodeInvalidParams) {
		t.Errorf("relative cwd: got %v", err)
	}
	if _, err := h.client.NewSession(ctx, &acp.NewSessionRequest{Cwd: "/w", MCPServers: []acp.MCPServer{&acp.MCPServerStdio{Name: "x", Command: "/bin/x"}}}); !errors.Is(err, acp.ErrorCodeInvalidParams) {
		t.Errorf("unsupported MCP transport: got %v", err)
	}
	long := textPrompt(sessionID, "hello")
	long.IdempotencyKey = acp.IdempotencyKey(strings.Repeat("k", 256))
	if _, err := h.client.Prompt(ctx, long); !errors.Is(err, acp.ErrorCodeInvalidParams) {
		t.Errorf("long key: got %v", err)
	}
	if _, err := h.client.Prompt(ctx, &acp.PromptRequest{SessionID: sessionID, Prompt: []acp.ContentBlock{&acp.ImageContent{Data: "AA==", MimeType: "image/png"}}}); !errors.Is(err, acp.ErrNotSupported) {
		t.Errorf("image without capability: got %v, want ErrNotSupported from the client", err)
	}
	if _, err := h.client.DeleteSession(ctx, &acp.DeleteSessionRequest{SessionID: sessionID}); !errors.Is(err, acp.ErrNotSupported) {
		t.Errorf("delete without capability: got %v", err)
	}
}

func TestCallsBeforeInitialize(t *testing.T) {
	t.Parallel()
	h := newHarness(t, nil)
	if _, err := h.client.NewSession(testContext(t), &acp.NewSessionRequest{Cwd: "/w"}); !errors.Is(err, acp.ErrNotInitialized) {
		t.Fatalf("got %v, want ErrNotInitialized", err)
	}
}

// waitUntil polls a condition that has no event to wait on, such as the
// length of the agent's queue. It is a test helper only.
func waitUntil(t *testing.T, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(testTimeout)
	for !condition() {
		if time.Now().After(deadline) {
			t.Fatal("condition not met")
		}
		time.Sleep(time.Millisecond)
	}
}

// rawClient drives an Conn with raw lines, to test protocol rules that
// the client.Conn does not let a caller break.
type rawClient struct {
	t       *testing.T
	writer  io.Writer
	scanner *bufio.Scanner
}

func newRawClient(t *testing.T, options *Options) *rawClient {
	t.Helper()
	clientTransport, agentTransport := newPipeTransports()
	agent := newTestAgent()
	if options == nil {
		options = &Options{Info: acp.Implementation{Name: "test-agent", Version: "1.0.0"}}
	}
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

func (c *rawClient) roundTrip(line string) string {
	c.t.Helper()
	if _, err := io.WriteString(c.writer, line+"\n"); err != nil {
		c.t.Fatal(err)
	}
	return c.receive()
}

func (c *rawClient) send(line string) {
	c.t.Helper()
	if _, err := io.WriteString(c.writer, line+"\n"); err != nil {
		c.t.Fatal(err)
	}
}

func (c *rawClient) receive() string {
	c.t.Helper()
	lines := make(chan string, 1)
	go func() {
		if c.scanner.Scan() {
			lines <- c.scanner.Text()
		}
		close(lines)
	}()
	select {
	case line, ok := <-lines:
		if !ok {
			c.t.Fatalf("no message: %v", c.scanner.Err())
		}
		return line
	case <-time.After(testTimeout):
		c.t.Fatal("timed out")
		return ""
	}
}

const initializeV2 = `{"jsonrpc":"2.0","id":0,"method":"initialize","params":{"protocolVersion":2,"info":{"name":"raw","version":"1"}}}`

func TestVersionNegotiation(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name   string
		params string
		want   string
	}{
		{name: "version 2", params: `{"protocolVersion":2,"info":{"name":"c","version":"1"}}`, want: `"protocolVersion":2`},
		{name: "newer version selects 2", params: `{"protocolVersion":65535,"info":{"name":"c","version":"1"},"capabilities":"future shape"}`, want: `"protocolVersion":2`},
		{name: "older version", params: `{"protocolVersion":1,"clientInfo":{"name":"c","version":"1"}}`, want: `{"code":-32022,"message":"Unsupported protocol version","data":{"requested":1,"supported":[2]}}`},
		{name: "version 0", params: `{"protocolVersion":0}`, want: `"data":{"requested":0,"supported":[2]}`},
		{name: "missing version", params: `{"info":{"name":"c","version":"1"}}`, want: `"code":-32602`},
		{name: "string version", params: `{"protocolVersion":"2"}`, want: `"code":-32602`},
		{name: "null version", params: `{"protocolVersion":null}`, want: `"code":-32602`},
		{name: "fractional version", params: `{"protocolVersion":2.5}`, want: `"code":-32602`},
		{name: "out of range", params: `{"protocolVersion":65536}`, want: `"code":-32602`},
		{name: "missing info", params: `{"protocolVersion":2}`, want: `"code":-32602`},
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

func TestInitializationOrder(t *testing.T) {
	t.Parallel()
	clientConn := newRawClient(t, nil)
	// A notification before initialize is ignored; a request is rejected.
	clientConn.send(`{"jsonrpc":"2.0","method":"session/cancel","params":{"sessionId":"s"}}`)
	if got := clientConn.roundTrip(`{"jsonrpc":"2.0","id":1,"method":"session/new","params":{"cwd":"/w"}}`); !strings.Contains(got, `"id":1,"error":{"code":-32600`) {
		t.Fatalf("request before initialize: %s", got)
	}
	// initialize can be repeated before another request.
	for id := range 2 {
		got := clientConn.roundTrip(strings.Replace(initializeV2, `"id":0`, fmt.Sprintf(`"id":%d`, 10+id), 1))
		if !strings.Contains(got, `"result":{"protocolVersion":2`) {
			t.Fatalf("initialize: %s", got)
		}
	}
	if got := clientConn.roundTrip(`{"jsonrpc":"2.0","id":2,"method":"session/list","params":{}}`); !strings.Contains(got, `"result"`) {
		t.Fatalf("session/list: %s", got)
	}
	if got := clientConn.roundTrip(initializeV2); !strings.Contains(got, `"code":-32600`) {
		t.Fatalf("initialize after another request: %s", got)
	}
}

func TestMethodGating(t *testing.T) {
	t.Parallel()
	clientConn := newRawClient(t, nil)
	clientConn.roundTrip(initializeV2)
	tests := []struct {
		request string
		want    string
	}{
		{`{"jsonrpc":"2.0","id":1,"method":"session/delete","params":{"sessionId":"s"}}`, `"code":-32601`},
		{`{"jsonrpc":"2.0","id":2,"method":"auth/login","params":{"methodId":"m"}}`, `"code":-32601`},
		{`{"jsonrpc":"2.0","id":3,"method":"tool_call/cancel","params":{"sessionId":"s","toolCallId":"c"}}`, `"code":-32601`},
		{`{"jsonrpc":"2.0","id":4,"method":"fs/read_text_file","params":{}}`, `"code":-32601`},
		{`{"jsonrpc":"2.0","id":5,"method":"_com.example/x","params":{}}`, `"code":-32601`},
		{`{"jsonrpc":"2.0","id":6,"method":"session/close","params":{"sessionId":"unknown"}}`, `"result":{}`},
		{`{"jsonrpc":"2.0","id":7,"method":"session/prompt","params":{"sessionId":"s","prompt":[{"type":"text","text":"x"}],"idempotencyKey":""}}`, `"code":-32602`},
		{`{"jsonrpc":"2.0","id":8,"method":"session/prompt","params":{"sessionId":"s","prompt":[]}}`, `"code":-32602`},
		{`{"jsonrpc":"2.0","id":9,"method":"session/prompt","params":{"sessionId":"s","prompt":[{"type":"_custom"}]}}`, `"code":-32602`},
		{`{"jsonrpc":"2.0","id":10,"method":"session/list","params":{"cwd":"relative"}}`, `"code":-32602`},
	}
	for _, test := range tests {
		if got := clientConn.roundTrip(test.request); !strings.Contains(got, test.want) {
			t.Errorf("%s\ngot:  %s\nwant: %s", test.request, got, test.want)
		}
	}
}

// TestChildSessions checks the SDK's child session rules: session/cancel
// reaches the Agent only while the child advertises cancel, and requests
// that a Client cannot send for a child get -32602.
func TestChildSessions(t *testing.T) {
	t.Parallel()
	h := newHarness(t, nil)
	parentID := h.newSession(t)
	ctx := testContext(t)
	parent := h.agent.conn.Session(parentID)
	announce := func(cancel bool) {
		t.Helper()
		update := &acp.SubagentUpdate{SessionID: "child_1"}
		if cancel {
			update.Capabilities = acp.PatchValue(acp.SubagentSessionCapabilities{Cancel: &acp.SessionCancelCapabilities{}})
		} else {
			update.Capabilities = acp.PatchNull[acp.SubagentSessionCapabilities]()
		}
		if err := parent.Update(ctx, update); err != nil {
			t.Fatal(err)
		}
	}
	cancelled := func() []acp.SessionID {
		h.agent.mutex.Lock()
		defer h.agent.mutex.Unlock()
		return slices.Clone(h.agent.cancelled)
	}
	roundTrip := func() {
		t.Helper()
		// A request after a notification returns after the Agent handled
		// the notification: both pass the Agent's ordered stage in order.
		if _, err := h.client.ListSessions(ctx, &acp.ListSessionsRequest{}); err != nil {
			t.Fatal(err)
		}
	}
	announce(false)
	if err := h.client.CancelSession(ctx, &acp.CancelSessionNotification{SessionID: "child_1"}); err != nil {
		t.Fatal(err)
	}
	roundTrip()
	announce(true)
	if err := h.client.CancelSession(ctx, &acp.CancelSessionNotification{SessionID: "child_1"}); err != nil {
		t.Fatal(err)
	}
	roundTrip()
	if got := cancelled(); !slices.Equal(got, []acp.SessionID{"child_1"}) {
		t.Fatalf("cancelled %v, want only the cancel sent while the child advertised cancel", got)
	}
	if _, err := h.client.Prompt(ctx, textPrompt("child_1", "hi")); !errors.Is(err, acp.ErrorCodeInvalidParams) {
		t.Errorf("prompt for a child: got %v, want -32602", err)
	}
	if _, err := h.client.CloseSession(ctx, &acp.CloseSessionRequest{SessionID: "child_1"}); !errors.Is(err, acp.ErrorCodeInvalidParams) {
		t.Errorf("close for a child: got %v, want -32602", err)
	}
	if _, err := h.client.ResumeSession(ctx, &acp.ResumeSessionRequest{SessionID: "child_1", Cwd: "/work"}); !errors.Is(err, acp.ErrorCodeInvalidParams) {
		t.Errorf("resume for a child: got %v, want -32602", err)
	}
	// Closing the root ends the child: it is no longer named.
	if _, err := h.client.CloseSession(ctx, &acp.CloseSessionRequest{SessionID: parentID}); err != nil {
		t.Fatal(err)
	}
	if _, err := h.client.Prompt(ctx, textPrompt("child_1", "hi")); !errors.Is(err, acp.ErrorCodeResourceNotFound) {
		t.Errorf("prompt for a child of a closed root: got %v, want -32002", err)
	}
}

// nopClientHandler ignores updates and answers permission requests with the
// cancelled outcome. Test handlers embed it.
type nopClientHandler struct{}

func (nopClientHandler) SessionUpdate(context.Context, *acp.UpdateSessionNotification) {}

func (nopClientHandler) RequestPermission(context.Context, *acp.RequestPermissionRequest) (*acp.RequestPermissionResponse, error) {
	return &acp.RequestPermissionResponse{Outcome: &acp.CancelledPermissionOutcome{}}, nil
}

// internals returns the implementation of conn, for tests that check its
// state.
func internals(conn Conn) *agentConn {
	return conn.(*agentConn)
}
