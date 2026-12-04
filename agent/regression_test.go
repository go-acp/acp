package agent

import (
	"context"
	"encoding/json/jsontext"
	"errors"
	"io"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-acp/acp"
	"github.com/go-acp/acp/client"
	"github.com/go-acp/acp/internal/acprpc"
	"github.com/go-acp/acp/internal/jsonrpc"
	"github.com/go-acp/acp/transport"
)

// Regression tests for lifecycle, queue and handler problems found in earlier
// reviews.

func TestResumeAfterCloseOnSameConnection(t *testing.T) {
	t.Parallel()
	h := newHarness(t, nil)
	sessionID := h.newSession(t)
	ctx := testContext(t)
	if _, err := h.client.CloseSession(ctx, &acp.CloseSessionRequest{SessionID: sessionID}); err != nil {
		t.Fatal(err)
	}
	before := len(h.recorder.snapshot())
	if _, err := h.client.ResumeSession(ctx, &acp.ResumeSessionRequest{SessionID: sessionID, Cwd: "/work", ReplayFrom: &acp.ReplayFromStart{}}); err != nil {
		t.Fatalf("resume of a closed session: %v", err)
	}
	if got := len(h.recorder.snapshot()) - before; got != 22 {
		t.Fatalf("got %d replay and state updates, want 22", got)
	}
	if _, err := h.client.Prompt(ctx, textPrompt(sessionID, "hello")); err != nil {
		t.Fatalf("prompt after resume: %v", err)
	}
}

func TestSecondCloseWaitsForTheFirst(t *testing.T) {
	t.Parallel()
	h := newHarness(t, nil)
	h.agent.closeGate = make(chan struct{})
	h.agent.closeEntered = make(chan struct{})
	sessionID := h.newSession(t)
	ctx := testContext(t)
	results := make(chan error, 2)
	go func() {
		_, err := h.client.CloseSession(ctx, &acp.CloseSessionRequest{SessionID: sessionID})
		results <- err
	}()
	<-h.agent.closeEntered
	go func() {
		_, err := h.client.CloseSession(ctx, &acp.CloseSessionRequest{SessionID: sessionID})
		results <- err
	}()
	select {
	case err := <-results:
		t.Fatalf("a close returned while the first was still closing: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	close(h.agent.closeGate)
	for range 2 {
		if err := <-results; err != nil {
			t.Fatal(err)
		}
	}
}

// TestClosePendingPermissionIsCancelled: session/close cancels the
// session's pending permission request with $/cancel_request, even when
// the Agent leaves its turn running.
func TestClosePendingPermissionIsCancelled(t *testing.T) {
	t.Parallel()
	h := newHarness(t, nil)
	h.agent.keepTurnsOnClose = true
	asked := make(chan struct{})
	cancelled := make(chan struct{})
	h.recorder.permissions = func(ctx context.Context, _ *acp.RequestPermissionRequest) (*acp.RequestPermissionResponse, error) {
		close(asked)
		<-ctx.Done()
		close(cancelled)
		return nil, ctx.Err()
	}
	sessionID := h.newSession(t)
	ctx := testContext(t)
	if _, err := h.client.Prompt(ctx, textPrompt(sessionID, "permission")); err != nil {
		t.Fatal(err)
	}
	<-asked
	if _, err := h.client.CloseSession(ctx, &acp.CloseSessionRequest{SessionID: sessionID}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-cancelled:
	case <-time.After(testTimeout):
		t.Fatal("the pending permission request was not cancelled")
	}
}

func TestChildCannotSendAfterRootClose(t *testing.T) {
	t.Parallel()
	h := newHarness(t, nil)
	rootID := h.newSession(t)
	ctx := testContext(t)
	if err := h.agent.conn.Session(rootID).Update(ctx, &acp.SubagentUpdate{SessionID: "child"}); err != nil {
		t.Fatal(err)
	}
	if _, err := h.client.CloseSession(ctx, &acp.CloseSessionRequest{SessionID: rootID}); err != nil {
		t.Fatal(err)
	}
	if err := h.agent.conn.Session("child").Update(ctx, &acp.RunningStateUpdate{}); !errors.Is(err, ErrSessionClosed) {
		t.Fatalf("update for a child of a closed root: got %v, want ErrSessionClosed", err)
	}
}

// committingAgent commits every prompt and inserts it only after the test
// lets it, to test that session/close keeps committed prompts.
type committingAgent struct {
	*testAgent
	calls chan *PromptCall
}

func (a *committingAgent) Prompt(_ context.Context, call *PromptCall) {
	if err := call.Commit(); err != nil {
		panic(err)
	}
	a.calls <- call
}

func TestCloseKeepsCommittedPrompt(t *testing.T) {
	t.Parallel()
	clientTransport, agentTransport := newPipeTransports()
	agent := &committingAgent{testAgent: newTestAgent(), calls: make(chan *PromptCall, 1)}
	agent.conn = New(transport.NewStream(agentTransport, nil), &Options{Info: acp.Implementation{Name: "a", Version: "1"}})
	served := make(chan error, 1)
	go func() { served <- serveHandler(agent.conn, agent) }()
	clientConn := client.New(transport.NewStream(clientTransport, nil), nil, nil)
	t.Cleanup(func() {
		close(agent.unblock)
		_ = clientConn.Close()
		if err := <-served; err != nil {
			t.Errorf("Serve: %v", err)
		}
	})
	ctx := testContext(t)
	if _, err := clientConn.Initialize(ctx, &acp.InitializeRequest{Info: acp.Implementation{Name: "c", Version: "1"}}); err != nil {
		t.Fatal(err)
	}
	session, err := clientConn.NewSession(ctx, &acp.NewSessionRequest{Cwd: "/w"})
	if err != nil {
		t.Fatal(err)
	}
	prompted := make(chan error, 1)
	go func() {
		_, err := clientConn.Prompt(ctx, textPrompt(session.SessionID, "x"))
		prompted <- err
	}()
	call := <-agent.calls
	if _, err := clientConn.CloseSession(ctx, &acp.CloseSessionRequest{SessionID: session.SessionID}); err != nil {
		t.Fatal(err)
	}
	if err := call.Insert("msg_1"); err != nil {
		t.Fatalf("Insert after close: %v", err)
	}
	if err := <-prompted; err != nil {
		t.Fatalf("the committed prompt got %v, want success", err)
	}
}

func TestCancelWithdrawsEveryHeldPrompt(t *testing.T) {
	t.Parallel()
	h := newHarness(t, nil)
	sessionID := h.newSession(t)
	ctx := testContext(t)
	if _, err := h.client.Prompt(ctx, textPrompt(sessionID, "block")); err != nil {
		t.Fatal(err)
	}
	h.recorder.waitFor(t, func(updates []acp.SessionUpdate) bool { return strings.Contains(describe(updates), "running") })
	const held = 5
	results := make(chan error, held)
	for index := range held {
		go func() {
			_, err := h.client.Prompt(ctx, textPrompt(sessionID, "held"+string(rune('a'+index))))
			results <- err
		}()
	}
	waitUntil(t, func() bool { return h.agent.queue.Len(sessionID) == held })
	if err := h.client.CancelSession(ctx, &acp.CancelSessionNotification{SessionID: sessionID}); err != nil {
		t.Fatal(err)
	}
	for range held {
		select {
		case err := <-results:
			if !errors.Is(err, acp.ErrorCodeRequestCancelled) {
				t.Fatalf("got %v, want -32800", err)
			}
		case <-time.After(testTimeout):
			t.Fatal("a held prompt got no answer")
		}
	}
}

// newQueueFixture returns an Conn and a function that makes prompt
// calls for one active session, with replies recorded.
func newQueueFixture(t *testing.T) (func(key acp.IdempotencyKey) (*PromptCall, <-chan string), acp.SessionID) {
	t.Helper()
	conn := internals(New(nil, &Options{Info: acp.Implementation{Name: "a", Version: "1"}}))
	conn.initialized = true
	const sessionID acp.SessionID = "s"
	conn.sessions[sessionID] = &sessionRecord{state: sessionActive, prompts: map[*PromptCall]struct{}{}}
	makeCall := func(key acp.IdempotencyKey) (*PromptCall, <-chan string) {
		replies := make(chan string, 2)
		ctx, cancel := context.WithCancel(context.Background())
		t.Cleanup(cancel)
		call := &PromptCall{
			request: &acp.PromptRequest{SessionID: sessionID, IdempotencyKey: key, Prompt: []acp.ContentBlock{&acp.TextContent{Text: "x"}}},
			session: conn.session(sessionID),
			ctx:     ctx,
			reply: func(result jsontext.Value, rpcError *jsonrpc.Error) error {
				if rpcError != nil {
					replies <- rpcError.Message
				} else {
					replies <- string(result)
				}
				return nil
			},
		}
		return call, replies
	}
	return makeCall, sessionID
}

func TestQueueCancelWithdrawsTakenPrompt(t *testing.T) {
	t.Parallel()
	makeCall, sessionID := newQueueFixture(t)
	var queue PromptQueue
	queue.NoUserMessage = true
	call, replies := makeCall("")
	queue.Add(call)
	prompt, ok := queue.TryNext(sessionID)
	if !ok {
		t.Fatal("no prompt")
	}
	queue.Cancel(sessionID)
	if got := <-replies; got != "Request cancelled" {
		t.Fatalf("got %q, want the -32800 answer", got)
	}
	if err := prompt.Insert(context.Background(), "m"); !errors.Is(err, ErrWithdrawn) {
		t.Fatalf("Insert after cancel: %v", err)
	}
}

func TestQueueInvalidArguments(t *testing.T) {
	t.Parallel()
	makeCall, sessionID := newQueueFixture(t)
	var queue PromptQueue
	queue.NoUserMessage = true
	call, replies := makeCall("k")
	queue.Add(call)
	prompt, _ := queue.TryNext(sessionID)
	if err := prompt.Insert(context.Background(), ""); err == nil {
		t.Fatal("Insert with an empty messageId succeeded")
	}
	if err := prompt.Reject(nil); err == nil {
		t.Fatal("Reject with a nil error succeeded")
	}
	// The prompt is still usable, and a retry with its key joins it.
	retry, retryReplies := makeCall("k")
	queue.Add(retry)
	if err := prompt.Insert(context.Background(), "m1"); err != nil {
		t.Fatal(err)
	}
	for _, channel := range []<-chan string{replies, retryReplies} {
		if got := <-channel; got != `{"messageId":"m1"}` {
			t.Fatalf("got %s", got)
		}
	}
}

func TestPromptFromOrderedHandlerIsNotSent(t *testing.T) {
	t.Parallel()
	h := newHarness(t, nil)
	sessionID := h.newSession(t)
	ctx := testContext(t)
	result := make(chan error, 1)
	var once sync.Once
	h.recorder.onUpdate = func(ctx context.Context) {
		once.Do(func() {
			_, err := h.client.Prompt(ctx, textPrompt(sessionID, "from handler"))
			result <- err
		})
	}
	if _, err := h.client.Prompt(ctx, textPrompt(sessionID, "hello")); err != nil {
		t.Fatal(err)
	}
	if err := <-result; !errors.Is(err, acp.ErrBlockingCall) {
		t.Fatalf("got %v, want ErrBlockingCall", err)
	}
	h.recorder.waitFor(t, func(updates []acp.SessionUpdate) bool { return countIdle(updates) == 1 })
	if strings.Contains(describe(h.recorder.snapshot()), "from handler") {
		t.Fatal("the prompt was sent")
	}
}

func TestSystemPromptWithoutCapability(t *testing.T) {
	t.Parallel()
	clientConn := newRawClient(t, nil)
	clientConn.roundTrip(initializeV2)
	got := clientConn.roundTrip(`{"jsonrpc":"2.0","id":1,"method":"session/new","params":{"cwd":"/w","systemPrompt":{"mode":"append","content":[{"type":"text","text":"x"}]}}}`)
	if !strings.Contains(got, `"code":-32602`) {
		t.Fatalf("got %s", got)
	}
}

// TestRequestBeforeEndOfInputIsAnswered: a request in the input before its
// end is handled, like `printf '<request>' | agent`.
func TestRequestBeforeEndOfInputIsAnswered(t *testing.T) {
	t.Parallel()
	for range 50 {
		clientTransport, agentTransport := newPipeTransports()
		agent := newTestAgent()
		agent.conn = New(transport.NewStream(agentTransport, nil), &Options{Info: acp.Implementation{Name: "a", Version: "1"}})
		served := make(chan error, 1)
		go func() { served <- serveHandler(agent.conn, agent) }()
		go func() {
			_, _ = io.WriteString(clientTransport, initializeV2+"\n")
			_ = clientTransport.closers[1].Close() // end the Agent's input
		}()
		output, err := io.ReadAll(clientTransport)
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(string(output), `"protocolVersion":2`) {
			t.Fatalf("no answer to the request before the end of input: %q", output)
		}
		if err := <-served; err != nil {
			t.Fatalf("Serve: %v", err)
		}
	}
}

func TestDeleteActiveSessionRunsCloseFlow(t *testing.T) {
	t.Parallel()
	h := newHarness(t, &Options{Capabilities: acp.AgentCapabilities{Session: &acp.SessionCapabilities{Delete: &acp.SessionDeleteCapabilities{}}}})
	sessionID := h.newSession(t)
	ctx := testContext(t)
	if _, err := h.client.Prompt(ctx, textPrompt(sessionID, "block")); err != nil {
		t.Fatal(err)
	}
	h.agent.keepTurnsOnClose = true
	held := make(chan error, 1)
	go func() {
		_, err := h.client.Prompt(ctx, textPrompt(sessionID, "held"))
		held <- err
	}()
	waitUntil(t, func() bool { return h.agent.queue.Len(sessionID) == 1 })
	if _, err := h.client.DeleteSession(ctx, &acp.DeleteSessionRequest{SessionID: sessionID}); err != nil {
		t.Fatal(err)
	}
	if err := <-held; !errors.Is(err, acp.ErrorCodeRequestCancelled) {
		t.Fatalf("held prompt: got %v, want -32800", err)
	}
	if err := h.agent.conn.Session(sessionID).Update(ctx, &acp.RunningStateUpdate{}); !errors.Is(err, ErrSessionClosed) {
		t.Fatalf("update after delete: got %v", err)
	}
	// The connection forgot the session's queue.
	internals(h.agent.conn).queue.mutex.Lock()
	_, kept := internals(h.agent.conn).queue.sessions[sessionID]
	internals(h.agent.conn).queue.mutex.Unlock()
	if kept {
		t.Fatal("the prompt queue of a deleted session is kept")
	}
}

// TestResumeAfterCloseRunsInOrder: a resume sent right after a close of
// the same session starts after the close ended.
func TestResumeAfterCloseRunsInOrder(t *testing.T) {
	t.Parallel()
	h := newHarness(t, nil)
	h.agent.closeGate = make(chan struct{})
	h.agent.closeEntered = make(chan struct{})
	sessionID := h.newSession(t)
	ctx := testContext(t)
	closed := make(chan error, 1)
	go func() {
		_, err := h.client.CloseSession(ctx, &acp.CloseSessionRequest{SessionID: sessionID})
		closed <- err
	}()
	<-h.agent.closeEntered
	resumed := make(chan error, 1)
	go func() {
		_, err := h.client.ResumeSession(ctx, &acp.ResumeSessionRequest{SessionID: sessionID, Cwd: "/work"})
		resumed <- err
	}()
	select {
	case err := <-resumed:
		t.Fatalf("the resume finished before the close: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	close(h.agent.closeGate)
	if err := <-closed; err != nil {
		t.Fatal(err)
	}
	if err := <-resumed; err != nil {
		t.Fatal(err)
	}
	// The session is active after the resume.
	if _, err := h.client.Prompt(ctx, textPrompt(sessionID, "hello")); err != nil {
		t.Fatalf("prompt after the resume: %v", err)
	}
}

// extensionAgent adds custom methods to the test agent.
type extensionAgent struct {
	*testAgent
	notified chan string
	// slowGate holds "_com.example/slow" until it is closed.
	slowGate chan struct{}
}

func (a *extensionAgent) HandleExtension(_ context.Context, method string, params jsontext.Value) (any, error) {
	if method == "_com.example/slow" {
		<-a.slowGate
		return params, nil
	}
	if method != "_com.example/echo" {
		return nil, acp.NewError(acp.ErrorCodeMethodNotFound, "Method not found")
	}
	return params, nil
}

func (a *extensionAgent) HandleExtensionNotification(_ context.Context, method string, _ jsontext.Value) {
	a.notified <- method
}

func TestExtensionMethods(t *testing.T) {
	t.Parallel()
	clientTransport, agentTransport := newPipeTransports()
	agent := &extensionAgent{testAgent: newTestAgent(), notified: make(chan string, 1)}
	agent.conn = New(transport.NewStream(agentTransport, nil), &Options{Info: acp.Implementation{Name: "a", Version: "1"}})
	served := make(chan error, 1)
	go func() { served <- serveHandler(agent.conn, agent) }()
	clientConn := client.New(transport.NewStream(clientTransport, nil), nil, nil)
	t.Cleanup(func() {
		close(agent.unblock)
		_ = clientConn.Close()
		if err := <-served; err != nil {
			t.Errorf("Serve: %v", err)
		}
	})
	ctx := testContext(t)
	if _, err := clientConn.Initialize(ctx, &acp.InitializeRequest{Info: acp.Implementation{Name: "c", Version: "1"}}); err != nil {
		t.Fatal(err)
	}
	var result struct {
		Value int `json:"value"`
	}
	if err := clientConn.CallExtension(ctx, "_com.example/echo", map[string]int{"value": 7}, &result); err != nil {
		t.Fatal(err)
	}
	if result.Value != 7 {
		t.Fatalf("result %+v", result)
	}
	if err := clientConn.CallExtension(ctx, "not_underscore", nil, nil); err == nil {
		t.Fatal("a custom method without _ was sent")
	}
	if err := clientConn.NotifyExtension(ctx, "_com.example/ping", map[string]int{}); err != nil {
		t.Fatal(err)
	}
	if got := <-agent.notified; got != "_com.example/ping" {
		t.Fatalf("notified %q", got)
	}
}

// elicitationClient answers form elicitations.
type elicitationClient struct {
	nopClientHandler
	got chan *acp.CreateElicitationRequest
}

func (c *elicitationClient) CreateElicitation(_ context.Context, request *acp.CreateElicitationRequest) (*acp.CreateElicitationResponse, error) {
	c.got <- request
	return &acp.CreateElicitationResponse{Action: acp.ElicitationActionAccept, Content: map[string]jsontext.Value{"name": jsontext.Value(`"Ada"`)}}, nil
}

func (*elicitationClient) CompleteElicitation(context.Context, *acp.CompleteElicitationNotification) {
}

func TestFormElicitation(t *testing.T) {
	t.Parallel()
	clientTransport, agentTransport := newPipeTransports()
	agent := newTestAgent()
	agent.conn = New(transport.NewStream(agentTransport, nil), &Options{Info: acp.Implementation{Name: "a", Version: "1"}})
	served := make(chan error, 1)
	go func() { served <- serveHandler(agent.conn, agent) }()
	handler := &elicitationClient{got: make(chan *acp.CreateElicitationRequest, 1)}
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
		Capabilities: &acp.ClientCapabilities{Elicitation: &acp.ElicitationCapabilities{Form: &acp.ElicitationFormCapabilities{}}},
	}); err != nil {
		t.Fatal(err)
	}
	session, err := clientConn.NewSession(ctx, &acp.NewSessionRequest{Cwd: "/w"})
	if err != nil {
		t.Fatal(err)
	}
	out := agent.conn.Session(session.SessionID)
	response, err := out.CreateElicitation(ctx, &acp.CreateElicitationRequest{
		Mode:    acp.ElicitationModeForm,
		Message: "Who are you?",
		RequestedSchema: &acp.ElicitationSchema{
			Type:       acp.ElicitationSchemaTypeObject,
			Properties: map[string]acp.ElicitationPropertySchema{"name": &acp.StringPropertySchema{Title: "Name"}},
			Required:   []string{"name"},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if response.Action != acp.ElicitationActionAccept || string(response.Content["name"]) != `"Ada"` {
		t.Fatalf("response %+v", response)
	}
	request := <-handler.got
	if _, ok := request.RequestedSchema.Properties["name"].(*acp.StringPropertySchema); !ok || request.SessionID != session.SessionID {
		t.Fatalf("request %+v", request)
	}
	// The Client did not advertise URL mode.
	if _, err := out.CreateElicitation(ctx, &acp.CreateElicitationRequest{Mode: acp.ElicitationModeURL, Message: "Open", URL: "https://example.com", ElicitationID: "e1"}); !errors.Is(err, acp.ErrNotSupported) {
		t.Fatalf("URL mode: got %v, want ErrNotSupported", err)
	}
}

func TestCommitAfterCloseSweepFails(t *testing.T) {
	t.Parallel()
	makeCall, _ := newQueueFixture(t)
	call, _ := makeCall("")
	// The close sweep answers a pending call in one step.
	if !call.state.CompareAndSwap(promptPending, promptAnswered) {
		t.Fatal("sweep failed")
	}
	if err := call.Commit(); !errors.Is(err, ErrWithdrawn) {
		t.Fatalf("Commit after the sweep: got %v, want ErrWithdrawn", err)
	}
	committed, _ := makeCall("")
	if err := committed.Commit(); err != nil {
		t.Fatal(err)
	}
	if committed.state.CompareAndSwap(promptPending, promptAnswered) {
		t.Fatal("the sweep answered a committed call")
	}
}

// countingAgent counts CloseSession and DeleteSession calls.
type countingAgent struct {
	*testAgent
	mutex   sync.Mutex
	closes  int
	deletes int
}

func (a *countingAgent) CloseSession(ctx context.Context, request *acp.CloseSessionRequest) (*acp.CloseSessionResponse, error) {
	a.mutex.Lock()
	a.closes++
	a.mutex.Unlock()
	return a.testAgent.CloseSession(ctx, request)
}

func (a *countingAgent) DeleteSession(ctx context.Context, request *acp.DeleteSessionRequest) (*acp.DeleteSessionResponse, error) {
	a.mutex.Lock()
	a.deletes++
	a.mutex.Unlock()
	return &acp.DeleteSessionResponse{}, nil
}

func TestCloseAndDeleteHandlerCalls(t *testing.T) {
	t.Parallel()
	clientTransport, agentTransport := newPipeTransports()
	agent := &countingAgent{testAgent: newTestAgent()}
	agent.closeGate = make(chan struct{})
	agent.closeEntered = make(chan struct{})
	agent.conn = New(transport.NewStream(agentTransport, nil), &Options{
		Info:         acp.Implementation{Name: "a", Version: "1"},
		Capabilities: acp.AgentCapabilities{Session: &acp.SessionCapabilities{Delete: &acp.SessionDeleteCapabilities{}}},
	})
	served := make(chan error, 1)
	go func() { served <- serveHandler(agent.conn, agent) }()
	clientConn := client.New(transport.NewStream(clientTransport, nil), nil, nil)
	t.Cleanup(func() {
		close(agent.unblock)
		_ = clientConn.Close()
		if err := <-served; err != nil {
			t.Errorf("Serve: %v", err)
		}
	})
	ctx := testContext(t)
	if _, err := clientConn.Initialize(ctx, &acp.InitializeRequest{Info: acp.Implementation{Name: "c", Version: "1"}}); err != nil {
		t.Fatal(err)
	}
	session, err := clientConn.NewSession(ctx, &acp.NewSessionRequest{Cwd: "/w"})
	if err != nil {
		t.Fatal(err)
	}
	closed := make(chan error, 1)
	go func() {
		_, err := clientConn.CloseSession(ctx, &acp.CloseSessionRequest{SessionID: session.SessionID})
		closed <- err
	}()
	<-agent.closeEntered
	deleted := make(chan error, 1)
	go func() {
		_, err := clientConn.DeleteSession(ctx, &acp.DeleteSessionRequest{SessionID: session.SessionID})
		deleted <- err
	}()
	time.Sleep(50 * time.Millisecond)
	close(agent.closeGate)
	if err := <-closed; err != nil {
		t.Fatal(err)
	}
	if err := <-deleted; err != nil {
		t.Fatal(err)
	}
	// A repeated close of the closed session does not call CloseSession.
	if _, err := clientConn.CloseSession(ctx, &acp.CloseSessionRequest{SessionID: session.SessionID}); err != nil {
		t.Fatal(err)
	}
	agent.mutex.Lock()
	defer agent.mutex.Unlock()
	if agent.closes != 1 || agent.deletes != 1 {
		t.Fatalf("CloseSession ran %d times, DeleteSession %d times; want 1 and 1", agent.closes, agent.deletes)
	}
}

func TestActivateDoesNotUndoClosing(t *testing.T) {
	t.Parallel()
	conn := internals(New(nil, &Options{Info: acp.Implementation{Name: "a", Version: "1"}}))
	conn.sessions["s"] = &sessionRecord{state: sessionClosing, prompts: map[*PromptCall]struct{}{}}
	conn.activate("s")
	if conn.sessions["s"].state != sessionClosing {
		t.Fatal("a resume that ends during a close reopened the session")
	}
}

func TestResumeCanReplayClosedChildren(t *testing.T) {
	t.Parallel()
	h := newHarness(t, nil)
	rootID := h.newSession(t)
	ctx := testContext(t)
	if err := h.agent.conn.Session(rootID).Update(ctx, &acp.SubagentUpdate{SessionID: "child"}); err != nil {
		t.Fatal(err)
	}
	if _, err := h.client.CloseSession(ctx, &acp.CloseSessionRequest{SessionID: rootID}); err != nil {
		t.Fatal(err)
	}
	rollback := internals(h.agent.conn).beginResume(rootID, false)
	if err := h.agent.conn.Session("child").Update(ctx, &acp.ReplayComplete{}); err != nil {
		t.Fatalf("a child of a resuming root: %v", err)
	}
	rollback()
	if err := h.agent.conn.Session("child").Update(ctx, &acp.ReplayComplete{}); !errors.Is(err, ErrSessionClosed) {
		t.Fatalf("after a failed resume: got %v, want ErrSessionClosed", err)
	}
}

func TestLenientRepairKeepsDestinationFields(t *testing.T) {
	t.Parallel()
	update := acp.ToolCallUpdate{Title: acp.PatchValue("saved")}
	if err := acp.Unmarshal([]byte(`{"toolCallId":"c1","status":123}`), &update); err != nil {
		t.Fatal(err)
	}
	if title, _ := update.Title.Get(); title != "saved" || update.ToolCallID != "c1" || !update.Status.IsZero() {
		t.Fatalf("got %+v", update)
	}
}

// TestQueueKeyOfAnsweredCall: when the SDK answered a call before Insert,
// for example on session/close, Insert fails and does not record the key:
// a retry is held as a new prompt.
func TestQueueKeyOfAnsweredCall(t *testing.T) {
	t.Parallel()
	makeCall, sessionID := newQueueFixture(t)
	var queue PromptQueue
	queue.NoUserMessage = true
	call, _ := makeCall("k")
	queue.Add(call)
	prompt, _ := queue.TryNext(sessionID)
	_ = call.Reject(acprpc.ErrRequestCancelled)
	if err := prompt.Insert(context.Background(), "m1"); err == nil {
		t.Fatal("Insert of an answered call succeeded")
	}
	retry, retryReplies := makeCall("k")
	queue.Add(retry)
	select {
	case got := <-retryReplies:
		t.Fatalf("the retry was answered with %s", got)
	default:
	}
	if _, ok := queue.TryNext(sessionID); !ok {
		t.Fatal("the retry is not held")
	}
}

// resultObserver records the results that a client.Observer sees.
type resultObserver struct {
	calls   chan any
	results chan any
}

func (*resultObserver) ObserveUpdate(*acp.UpdateSessionNotification) {}
func (*resultObserver) ObserveRequest(string, any)                   {}
func (o *resultObserver) ObserveCall(_ string, params any)           { o.calls <- params }
func (o *resultObserver) ObserveResult(_ string, _, result any, _ error) {
	o.results <- result
}

// TestLateResultDoesNotWriteCallerValues: a response that arrives after
// the caller stopped waiting goes to the observer, not into the caller's
// result, and the observer does not share the caller's params.
func TestLateResultDoesNotWriteCallerValues(t *testing.T) {
	t.Parallel()
	clientTransport, agentTransport := newPipeTransports()
	agent := &extensionAgent{testAgent: newTestAgent(), notified: make(chan string, 1), slowGate: make(chan struct{})}
	agent.conn = New(transport.NewStream(agentTransport, nil), &Options{Info: acp.Implementation{Name: "a", Version: "1"}})
	served := make(chan error, 1)
	go func() { served <- serveHandler(agent.conn, agent) }()
	observer := &resultObserver{calls: make(chan any, 4), results: make(chan any, 4)}
	clientConn := client.New(transport.NewStream(clientTransport, nil), nil, &client.Options{Observer: observer})
	t.Cleanup(func() {
		close(agent.unblock)
		_ = clientConn.Close()
		if err := <-served; err != nil {
			t.Errorf("Serve: %v", err)
		}
	})
	ctx := testContext(t)
	if _, err := clientConn.Initialize(ctx, &acp.InitializeRequest{Info: acp.Implementation{Name: "c", Version: "1"}}); err != nil {
		t.Fatal(err)
	}
	<-observer.calls
	<-observer.results
	type value struct {
		Value int `json:"value"`
	}
	params := &value{Value: 7}
	var result value
	callCtx, cancel := context.WithCancel(ctx)
	cancel()
	if err := clientConn.CallExtension(callCtx, "_com.example/slow", params, &result); !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v, want context.Canceled", err)
	}
	if observed := <-observer.calls; observed == any(params) {
		t.Fatal("the observer got the caller's params")
	}
	close(agent.slowGate)
	select {
	case observed := <-observer.results:
		if observed == any(&result) {
			t.Fatal("the late result was decoded into the caller's value")
		}
	case <-time.After(testTimeout):
		t.Fatal("the observer did not see the late result")
	}
	if result.Value != 0 {
		t.Fatalf("the caller's result changed to %+v", result)
	}
}

// forgettingRecorder is a Recorder that implements Forgetter.
type forgettingRecorder struct {
	mutex     sync.Mutex
	forgotten []acp.SessionID
}

func (*forgettingRecorder) Apply(acp.SessionID, acp.SessionUpdate) {}

func (r *forgettingRecorder) Forget(sessionID acp.SessionID) {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	r.forgotten = append(r.forgotten, sessionID)
}

// Regression (API review 2026-12-02). Before the fix: the SDK forgets a
// deleted session but does not tell the Recorder, so a *state.Store
// recorder keeps the history of every deleted session.
func TestDeleteForgetsRecordedSession(t *testing.T) {
	t.Parallel()
	recorder := new(forgettingRecorder)
	h := newHarness(t, &Options{
		Capabilities: acp.AgentCapabilities{Session: &acp.SessionCapabilities{Delete: &acp.SessionDeleteCapabilities{}}},
		Recorder:     recorder,
	})
	sessionID := h.newSession(t)
	if _, err := h.client.DeleteSession(testContext(t), &acp.DeleteSessionRequest{SessionID: sessionID}); err != nil {
		t.Fatal(err)
	}
	recorder.mutex.Lock()
	defer recorder.mutex.Unlock()
	if len(recorder.forgotten) != 1 || recorder.forgotten[0] != sessionID {
		t.Fatalf("forgotten %v, want [%s]", recorder.forgotten, sessionID)
	}
}

// Regression (API review 2026-12-02). Before the fix: Done is nil before
// Serve, Close during Serve races with Serve, and Serve after Close starts
// on a closed transport.
func TestConnCloseAndDone(t *testing.T) {
	t.Parallel()
	t.Run("close during serve", func(t *testing.T) {
		t.Parallel()
		clientTransport, agentTransport := newPipeTransports()
		defer func() { _ = clientTransport.Close() }()
		agent := newTestAgent()
		agent.conn = New(transport.NewStream(agentTransport, nil), &Options{Info: acp.Implementation{Name: "a", Version: "1"}})
		done := agent.conn.Done()
		if done == nil {
			t.Fatal("Done is nil before Serve")
		}
		served := make(chan error, 1)
		go func() { served <- serveHandler(agent.conn, agent) }()
		go func() { _ = agent.conn.Close() }()
		select {
		case err := <-served:
			// Close can win the race with Serve.
			if err != nil && !errors.Is(err, acp.ErrClosed) {
				t.Errorf("Serve: %v", err)
			}
		case <-time.After(testTimeout):
			t.Fatal("Serve did not return after Close")
		}
	})
	t.Run("close before serve", func(t *testing.T) {
		t.Parallel()
		_, agentTransport := newPipeTransports()
		agent := newTestAgent()
		agent.conn = New(transport.NewStream(agentTransport, nil), &Options{Info: acp.Implementation{Name: "a", Version: "1"}})
		if err := agent.conn.Close(); err != nil {
			t.Fatal(err)
		}
		if err := serveHandler(agent.conn, agent); !errors.Is(err, acp.ErrClosed) {
			t.Fatalf("Serve after Close: %v", err)
		}
	})
}
