package agent

import (
	"context"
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

// countingRecorder counts Apply calls per session and gives fixed
// histories.
type countingRecorder struct {
	mutex     sync.Mutex
	applied   map[acp.SessionID][]string
	histories map[acp.SessionID][]acp.SessionUpdate
}

func (r *countingRecorder) Apply(sessionID acp.SessionID, update acp.SessionUpdate) {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	if r.applied == nil {
		r.applied = map[acp.SessionID][]string{}
	}
	r.applied[sessionID] = append(r.applied[sessionID], describe([]acp.SessionUpdate{update}))
}

func (r *countingRecorder) History(sessionID acp.SessionID) []acp.SessionUpdate {
	return r.histories[sessionID]
}

func (r *countingRecorder) of(sessionID acp.SessionID) []string {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	return append([]string{}, r.applied[sessionID]...)
}

func newAgentHarness(t *testing.T, agent Handler, bind func(Conn), options *Options, clientOptions *client.Options) (Conn, client.Conn, *recorder) {
	t.Helper()
	return newAgentHarnessFull(t, agent, bind, options, clientOptions, nil)
}

// newAgentHarnessWithCapabilities is newAgentHarness for a Client that
// advertises capabilities.
func newAgentHarnessWithCapabilities(t *testing.T, agent Handler, bind func(Conn), capabilities *acp.ClientCapabilities) (Conn, client.Conn, *recorder) {
	t.Helper()
	return newAgentHarnessFull(t, agent, bind, nil, nil, capabilities)
}

func newAgentHarnessFull(t *testing.T, agent Handler, bind func(Conn), options *Options, clientOptions *client.Options, capabilities *acp.ClientCapabilities) (Conn, client.Conn, *recorder) {
	t.Helper()
	clientTransport, agentTransport := newPipeTransports()
	if options == nil {
		options = &Options{}
	}
	options.Info = acp.Implementation{Name: "a", Version: "1"}
	conn := New(transport.NewStream(agentTransport, nil), options)
	bind(conn)
	served := make(chan error, 1)
	go func() { served <- serveHandler(conn, agent) }()
	recorder := newRecorder()
	clientConn := client.New(transport.NewStream(clientTransport, nil), recorder, clientOptions)
	t.Cleanup(func() {
		_ = clientConn.Close()
		if err := <-served; err != nil {
			t.Errorf("Serve: %v", err)
		}
	})
	if _, err := clientConn.Initialize(testContext(t), &acp.InitializeRequest{Info: acp.Implementation{Name: "c", Version: "1"}, Capabilities: capabilities}); err != nil {
		t.Fatal(err)
	}
	return conn, clientConn, recorder
}

// the replay of a child of a closed root is recorded again.
func TestReplayedChildHistoryIsNotRecorded(t *testing.T) {
	t.Parallel()
	recorderA := &countingRecorder{histories: map[acp.SessionID][]acp.SessionUpdate{
		"child": {&acp.AgentMessageChunk{MessageID: "old", Content: acp.Text("child-old")}},
	}}
	agent := &servingAgent{finished: make(chan acp.SessionID, 8)}
	agent.resume = func(ctx context.Context, request *acp.ResumeSessionRequest) error {
		session := agent.conn.Session(request.SessionID)
		history := []acp.SessionUpdate{
			&acp.AgentMessageChunk{MessageID: "root-old", Content: acp.Text("root-old")},
			&acp.SubagentUpdate{SessionID: "child"},
		}
		if err := session.Replay(ctx, history); err != nil {
			return err
		}
		return session.SyncState(ctx)
	}
	_, clientConn, _ := newAgentHarness(t, agent, func(conn Conn) { agent.conn = conn }, &Options{Recorder: recorderA}, nil)
	ctx := testContext(t)
	session, err := clientConn.NewSession(ctx, &acp.NewSessionRequest{Cwd: "/w"})
	if err != nil {
		t.Fatal(err)
	}
	root := agent.conn.Session(session.SessionID)
	if err := root.Update(ctx, &acp.SubagentUpdate{SessionID: "child"}); err != nil {
		t.Fatal(err)
	}
	if err := agent.conn.Session("child").Update(ctx, &acp.AgentMessageChunk{MessageID: "old", Content: acp.Text("child-old")}); err != nil {
		t.Fatal(err)
	}
	if _, err := clientConn.CloseSession(ctx, &acp.CloseSessionRequest{SessionID: session.SessionID}); err != nil {
		t.Fatal(err)
	}
	beforeChild, beforeRoot := recorderA.of("child"), recorderA.of(session.SessionID)
	if _, err := clientConn.ResumeSession(ctx, &acp.ResumeSessionRequest{SessionID: session.SessionID, Cwd: "/w", ReplayFrom: &acp.ReplayFromStart{}}); err != nil {
		t.Fatal(err)
	}
	afterChild, afterRoot := recorderA.of("child"), recorderA.of(session.SessionID)
	// The current state that follows the replay is recorded; the history
	// is not.
	for _, recorded := range afterRoot[len(beforeRoot):] {
		if strings.Contains(recorded, "root-old") || strings.Contains(recorded, "SubagentUpdate") {
			t.Fatalf("replayed root history was recorded again: %v", afterRoot[len(beforeRoot):])
		}
	}
	if len(afterChild) != len(beforeChild) {
		t.Fatalf("replayed child history was recorded again: %v", afterChild[len(beforeChild):])
	}
}

// during a replay of an active root, a live announcement of a new
// child is held, but the child's own updates are not.
func TestChildAnnouncedDuringReplayIsHeld(t *testing.T) {
	t.Parallel()
	agent := &servingAgent{finished: make(chan acp.SessionID, 8)}
	agent.resume = func(ctx context.Context, request *acp.ResumeSessionRequest) error {
		session := agent.conn.Session(request.SessionID)
		live := context.Background()
		if err := session.Update(live, &acp.SubagentUpdate{SessionID: "c2"}); err != nil {
			return err
		}
		if err := agent.conn.Session("c2").Update(live, &acp.AgentMessageChunk{MessageID: "x", Content: acp.Text("c2-live")}); err != nil {
			return err
		}
		if err := session.Replay(ctx, []acp.SessionUpdate{&acp.AgentMessageChunk{MessageID: "old", Content: acp.Text("old")}}); err != nil {
			return err
		}
		return session.SyncState(ctx)
	}
	_, clientConn, recorder := newAgentHarness(t, agent, func(conn Conn) { agent.conn = conn }, nil, nil)
	ctx := testContext(t)
	session, err := clientConn.NewSession(ctx, &acp.NewSessionRequest{Cwd: "/w"})
	if err != nil {
		t.Fatal(err)
	}
	recorder.waitFor(t, func(updates []acp.SessionUpdate) bool { return countIdle(updates) == 1 })
	before := len(recorder.snapshot())
	if _, err := clientConn.ResumeSession(ctx, &acp.ResumeSessionRequest{SessionID: session.SessionID, Cwd: "/w", ReplayFrom: &acp.ReplayFromStart{}}); err != nil {
		t.Fatal(err)
	}
	// The child announced during the resume gets its own replay_complete,
	// after its announcement and before its live update.
	got := describe(recorder.snapshot()[before:])
	want := "agent_chunk(old) *acp.ReplayComplete *acp.SubagentUpdate *acp.ReplayComplete agent_chunk(c2-live)"
	if !strings.HasPrefix(got, want) {
		t.Fatalf("got %s, want prefix %s", got, want)
	}
}

// resume, close, resume pipelined: the second resume must leave
// the session active.
func TestDeferredRequestsRunOneAtATime(t *testing.T) {
	t.Parallel()
	entered := make(chan struct{}, 4)
	release := make(chan struct{})
	agent := &servingAgent{finished: make(chan acp.SessionID, 8)}
	var calls int
	var mutex sync.Mutex
	agent.resume = func(context.Context, *acp.ResumeSessionRequest) error {
		mutex.Lock()
		calls++
		first := calls == 1
		mutex.Unlock()
		if first {
			entered <- struct{}{}
			<-release
		}
		return nil
	}
	_, clientConn, _ := newAgentHarness(t, agent, func(conn Conn) { agent.conn = conn }, nil, nil)
	ctx := testContext(t)
	results := make(chan string, 3)
	go func() {
		_, err := clientConn.ResumeSession(ctx, &acp.ResumeSessionRequest{SessionID: "stored", Cwd: "/w"})
		results <- fmt.Sprintf("resume1: %v", err)
	}()
	<-entered
	go func() {
		_, err := clientConn.CloseSession(ctx, &acp.CloseSessionRequest{SessionID: "stored"})
		results <- fmt.Sprintf("close: %v", err)
	}()
	waitUntil(t, func() bool {
		internals(agent.conn).mutex.Lock()
		defer internals(agent.conn).mutex.Unlock()
		return len(internals(agent.conn).sessions["stored"].afterSettle) == 1
	})
	go func() {
		_, err := clientConn.ResumeSession(ctx, &acp.ResumeSessionRequest{SessionID: "stored", Cwd: "/w"})
		results <- fmt.Sprintf("resume2: %v", err)
	}()
	waitUntil(t, func() bool {
		internals(agent.conn).mutex.Lock()
		defer internals(agent.conn).mutex.Unlock()
		return len(internals(agent.conn).sessions["stored"].afterSettle) == 2
	})
	close(release)
	for range 3 {
		if result := <-results; !strings.HasSuffix(result, "<nil>") {
			t.Fatal(result)
		}
	}
	if _, err := clientConn.Prompt(ctx, textPrompt("stored", "late")); err != nil {
		t.Fatalf("prompt after resume, close, resume (all succeeded): %v", err)
	}
}

// batchAgent inserts two prompts before it runs the turn of the first.
type batchAgent struct {
	*servingAgent
	gotSecond chan struct{}
	proceed   chan struct{}
	log       chan string
}

func (a *batchAgent) ServeSession(ctx context.Context, session Session) error {
	for {
		first, err := session.NextPrompt(ctx)
		if err != nil {
			return err
		}
		if err := first.Insert(ctx, "m1"); err != nil {
			continue
		}
		text := first.Request().Prompt[0].(*acp.TextContent).Text
		if text == "noturn" {
			// A prompt that needs no turn, for example a local command.
			a.log <- "noturn inserted"
			continue
		}
		if text == "batch" {
			second, err := session.NextPrompt(ctx)
			if err != nil {
				return err
			}
			a.gotSecond <- struct{}{}
			<-a.proceed
			a.log <- fmt.Sprintf("insert second: %v", second.Insert(ctx, "m2"))
		}
		ran := false
		_ = session.RunTurn(ctx, func(ctx context.Context) (acp.StopReason, error) {
			ran = true
			return "", nil
		})
		a.log <- fmt.Sprintf("turn of %q ran work: %v", text, ran)
	}
}

// Insert(A) ok; cancel arrives (withdraws taken prompt B, marks
// cancelPending); Insert(B) fails and abortInsert clears the mark; the turn
// of A runs although the cancel followed its insertion.
func TestCancelCoversInsertedPromptOfBatch(t *testing.T) {
	t.Parallel()
	agent := &batchAgent{servingAgent: &servingAgent{finished: make(chan acp.SessionID, 8)}, gotSecond: make(chan struct{}), proceed: make(chan struct{}), log: make(chan string, 8)}
	_, clientConn, recorder := newAgentHarness(t, agent, func(conn Conn) { agent.conn = conn }, nil, nil)
	ctx := testContext(t)
	session, err := clientConn.NewSession(ctx, &acp.NewSessionRequest{Cwd: "/w"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := clientConn.Prompt(ctx, textPrompt(session.SessionID, "batch")); err != nil {
		t.Fatal(err)
	}
	secondDone := make(chan error, 1)
	go func() {
		_, err := clientConn.Prompt(ctx, textPrompt(session.SessionID, "second"))
		secondDone <- err
	}()
	<-agent.gotSecond
	if err := clientConn.CancelSession(ctx, &acp.CancelSessionNotification{SessionID: session.SessionID}); err != nil {
		t.Fatal(err)
	}
	if _, err := clientConn.ListSessions(ctx, &acp.ListSessionsRequest{}); err != nil {
		t.Fatal(err)
	}
	close(agent.proceed)
	if err := <-secondDone; !errors.Is(err, acp.ErrorCodeRequestCancelled) {
		t.Fatalf("second prompt: got %v, want -32800", err)
	}
	<-agent.log
	result := <-agent.log
	updates := recorder.waitFor(t, func(updates []acp.SessionUpdate) bool { return countIdle(updates) == 1 })
	if strings.Contains(result, "ran work: true") {
		t.Fatalf("the turn ran although session/cancel followed the insertion: %s", describe(updates))
	}
}

// a prompt inserted without a turn leaves turnPending set; a
// later session/cancel (nothing runs) cancels the turn of the next prompt.
func TestOldCancelDoesNotCancelLaterTurn(t *testing.T) {
	t.Parallel()
	agent := &batchAgent{servingAgent: &servingAgent{finished: make(chan acp.SessionID, 8)}, gotSecond: make(chan struct{}), proceed: make(chan struct{}), log: make(chan string, 8)}
	_, clientConn, recorder := newAgentHarness(t, agent, func(conn Conn) { agent.conn = conn }, nil, nil)
	ctx := testContext(t)
	session, err := clientConn.NewSession(ctx, &acp.NewSessionRequest{Cwd: "/w"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := clientConn.Prompt(ctx, textPrompt(session.SessionID, "noturn")); err != nil {
		t.Fatal(err)
	}
	<-agent.log
	// The user presses cancel while nothing runs.
	if err := clientConn.CancelSession(ctx, &acp.CancelSessionNotification{SessionID: session.SessionID}); err != nil {
		t.Fatal(err)
	}
	if _, err := clientConn.ListSessions(ctx, &acp.ListSessionsRequest{}); err != nil {
		t.Fatal(err)
	}
	if _, err := clientConn.Prompt(ctx, textPrompt(session.SessionID, "real work")); err != nil {
		t.Fatal(err)
	}
	result := <-agent.log
	updates := recorder.waitFor(t, func(updates []acp.SessionUpdate) bool { return countIdle(updates) == 1 })
	if strings.Contains(result, "ran work: false") {
		t.Fatalf("a later prompt's turn was cancelled by an old session/cancel: %s", describe(updates))
	}
}

// a close during a replay-resume of an active session with a
// running turn: the turn's final idle is held and then dropped.
func TestCloseDuringReplayOfActiveSession(t *testing.T) {
	t.Parallel()
	entered := make(chan struct{})
	release := make(chan struct{})
	agent := &servingAgent{finished: make(chan acp.SessionID, 8)}
	agent.resume = func(ctx context.Context, request *acp.ResumeSessionRequest) error {
		close(entered)
		<-release
		session := agent.conn.Session(request.SessionID)
		if err := session.Replay(ctx, nil); err != nil {
			return err
		}
		return session.SyncState(ctx)
	}
	_, clientConn, recorder := newAgentHarness(t, agent, func(conn Conn) { agent.conn = conn }, nil, nil)
	ctx := testContext(t)
	session, err := clientConn.NewSession(ctx, &acp.NewSessionRequest{Cwd: "/w"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := clientConn.Prompt(ctx, textPrompt(session.SessionID, "block")); err != nil {
		t.Fatal(err)
	}
	recorder.waitFor(t, func(updates []acp.SessionUpdate) bool { return strings.Contains(describe(updates), "running") })
	resumed := make(chan error, 1)
	go func() {
		_, err := clientConn.ResumeSession(ctx, &acp.ResumeSessionRequest{SessionID: session.SessionID, Cwd: "/w", ReplayFrom: &acp.ReplayFromStart{}})
		resumed <- err
	}()
	<-entered
	closed := make(chan string, 1)
	go func() {
		_, err := clientConn.CloseSession(ctx, &acp.CloseSessionRequest{SessionID: session.SessionID})
		closed <- fmt.Sprintf("%v %s", err, describe(recorder.snapshot()))
	}()
	// The close waits for the resume.
	waitUntil(t, func() bool {
		internals(agent.conn).mutex.Lock()
		defer internals(agent.conn).mutex.Unlock()
		return len(internals(agent.conn).sessions[session.SessionID].afterSettle) == 1
	})
	close(release)
	if err := <-resumed; err != nil {
		t.Fatal(err)
	}
	if atClose := <-closed; !strings.HasPrefix(atClose, "<nil>") || !strings.HasSuffix(atClose, "idle(cancelled)") {
		t.Fatalf("close: %s, want success after idle(cancelled)", atClose)
	}
}

// a close during a replay-resume of an active root leaves the
// hold on its children; after a later resume their updates are swallowed.
func TestChildUpdatesAfterResumeReachClient(t *testing.T) {
	t.Parallel()
	entered := make(chan struct{}, 1)
	release := make(chan struct{})
	agent := &servingAgent{finished: make(chan acp.SessionID, 8)}
	agent.resume = func(ctx context.Context, request *acp.ResumeSessionRequest) error {
		session := agent.conn.Session(request.SessionID)
		if request.ReplayFrom == nil {
			return session.SyncState(ctx)
		}
		entered <- struct{}{}
		<-release
		if err := session.Replay(ctx, nil); err != nil {
			return err
		}
		return session.SyncState(ctx)
	}
	_, clientConn, recorder := newAgentHarness(t, agent, func(conn Conn) { agent.conn = conn }, nil, nil)
	ctx := testContext(t)
	session, err := clientConn.NewSession(ctx, &acp.NewSessionRequest{Cwd: "/w"})
	if err != nil {
		t.Fatal(err)
	}
	root := agent.conn.Session(session.SessionID)
	if err := root.Update(ctx, &acp.SubagentUpdate{SessionID: "child"}); err != nil {
		t.Fatal(err)
	}
	resumed := make(chan error, 1)
	go func() {
		_, err := clientConn.ResumeSession(ctx, &acp.ResumeSessionRequest{SessionID: session.SessionID, Cwd: "/w", ReplayFrom: &acp.ReplayFromStart{}})
		resumed <- err
	}()
	<-entered
	closed := make(chan error, 1)
	go func() {
		_, err := clientConn.CloseSession(ctx, &acp.CloseSessionRequest{SessionID: session.SessionID})
		closed <- err
	}()
	waitUntil(t, func() bool {
		internals(agent.conn).mutex.Lock()
		defer internals(agent.conn).mutex.Unlock()
		return len(internals(agent.conn).sessions[session.SessionID].afterSettle) == 1
	})
	close(release)
	if err := <-resumed; err != nil {
		t.Fatal(err)
	}
	if err := <-closed; err != nil {
		t.Fatal(err)
	}
	if _, err := clientConn.ResumeSession(ctx, &acp.ResumeSessionRequest{SessionID: session.SessionID, Cwd: "/w"}); err != nil {
		t.Fatal(err)
	}
	// Live work after the resume: the child is announced again and works.
	if err := root.Update(ctx, &acp.SubagentUpdate{SessionID: "child"}); err != nil {
		t.Fatal(err)
	}
	if err := agent.conn.Session("child").Update(ctx, &acp.AgentMessageChunk{MessageID: "x", Content: acp.Text("child-live")}); err != nil {
		t.Fatal(err)
	}
	if _, err := clientConn.ListSessions(ctx, &acp.ListSessionsRequest{}); err != nil {
		t.Fatal(err)
	}
	got := describe(recorder.snapshot())
	if !strings.Contains(got, "child-live") {
		t.Fatalf("Update returned nil but the child's update never reached the Client: %s", got)
	}
}

// TestRequestWaitsForReplayComplete: a permission request that the Agent
// sends during a replay reaches the Client after replay_complete.
func TestRequestWaitsForReplayComplete(t *testing.T) {
	t.Parallel()
	asked := make(chan error, 1)
	agent := &servingAgent{finished: make(chan acp.SessionID, 8)}
	agent.resume = func(ctx context.Context, request *acp.ResumeSessionRequest) error {
		session := agent.conn.Session(request.SessionID)
		go func() {
			_, err := session.RequestPermission(context.Background(), &acp.RequestPermissionRequest{
				Title:   "Run it?",
				Subject: &acp.ToolCallPermissionSubject{ToolCall: acp.ToolCallUpdate{ToolCallID: "call_1"}},
				Options: []acp.PermissionOption{{OptionID: "allow", Name: "Allow", Kind: acp.PermissionOptionKindAllowOnce}},
			})
			asked <- err
		}()
		// Give the request a chance to start before the history.
		time.Sleep(20 * time.Millisecond)
		if err := session.Replay(ctx, []acp.SessionUpdate{&acp.AgentMessageChunk{MessageID: "old", Content: acp.Text("old")}}); err != nil {
			return err
		}
		return session.SyncState(ctx)
	}
	_, clientConn, recorder := newAgentHarness(t, agent, func(conn Conn) { agent.conn = conn }, nil, nil)
	seenAtRequest := make(chan string, 1)
	recorder.permissions = func(context.Context, *acp.RequestPermissionRequest) (*acp.RequestPermissionResponse, error) {
		seenAtRequest <- describe(recorder.snapshot())
		return &acp.RequestPermissionResponse{Outcome: &acp.SelectedPermissionOutcome{OptionID: "allow"}}, nil
	}
	ctx := testContext(t)
	session, err := clientConn.NewSession(ctx, &acp.NewSessionRequest{Cwd: "/w"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := clientConn.ResumeSession(ctx, &acp.ResumeSessionRequest{SessionID: session.SessionID, Cwd: "/w", ReplayFrom: &acp.ReplayFromStart{}}); err != nil {
		t.Fatal(err)
	}
	if err := <-asked; err != nil {
		t.Fatal(err)
	}
	if got := <-seenAtRequest; !strings.Contains(got, "*acp.ReplayComplete") {
		t.Fatalf("the request came before replay_complete: %s", got)
	}
}

// TestFailedReplayAnswersBeforeLiveUpdates: when a resume with replay of
// an active session fails, its error response comes before the live
// updates held during it.
func TestFailedReplayAnswersBeforeLiveUpdates(t *testing.T) {
	t.Parallel()
	agent := &servingAgent{finished: make(chan acp.SessionID, 8)}
	agent.resume = func(_ context.Context, request *acp.ResumeSessionRequest) error {
		if err := agent.conn.Session(request.SessionID).Update(context.Background(), &acp.AgentMessageChunk{MessageID: "live", Content: acp.Text("live")}); err != nil {
			return err
		}
		return acp.InvalidParamsError("unknown replay cursor")
	}
	observer := &sequenceObserver{}
	_, clientConn, recorder := newAgentHarness(t, agent, func(conn Conn) { agent.conn = conn }, nil, &client.Options{Observer: observer})
	ctx := testContext(t)
	session, err := clientConn.NewSession(ctx, &acp.NewSessionRequest{Cwd: "/w"})
	if err != nil {
		t.Fatal(err)
	}
	recorder.waitFor(t, func(updates []acp.SessionUpdate) bool { return countIdle(updates) == 1 })
	if _, err := clientConn.ResumeSession(ctx, &acp.ResumeSessionRequest{SessionID: session.SessionID, Cwd: "/w", ReplayFrom: &acp.ReplayFromStart{}}); !errors.Is(err, acp.ErrorCodeInvalidParams) {
		t.Fatalf("got %v, want -32602", err)
	}
	recorder.waitFor(t, func(updates []acp.SessionUpdate) bool {
		return strings.Contains(describe(updates), "agent_chunk(live)")
	})
	if got := observer.String(); !strings.HasSuffix(got, "session/resume agent_chunk(live)") {
		t.Fatalf("got %s, want the resume outcome before the live update", got)
	}
}

// sequenceObserver records updates and call outcomes in receive order.
type sequenceObserver struct {
	mutex  sync.Mutex
	events []string
}

func (o *sequenceObserver) add(event string) {
	o.mutex.Lock()
	defer o.mutex.Unlock()
	o.events = append(o.events, event)
}

func (o *sequenceObserver) String() string {
	o.mutex.Lock()
	defer o.mutex.Unlock()
	return strings.Join(o.events, " ")
}

func (o *sequenceObserver) ObserveUpdate(notification *acp.UpdateSessionNotification) {
	o.add(describe([]acp.SessionUpdate{notification.Update}))
}
func (*sequenceObserver) ObserveRequest(string, any) {}
func (*sequenceObserver) ObserveCall(string, any)    {}
func (o *sequenceObserver) ObserveResult(method string, _, _ any, _ error) {
	o.add(method)
}

// TestChildContextEndsWithRoot: the context of a child session ends when
// its root closes, so that work that the root waits for stops.
func TestChildContextEndsWithRoot(t *testing.T) {
	t.Parallel()
	agent, clientConn, _ := newServingHarness(t)
	ctx := testContext(t)
	session, err := clientConn.NewSession(ctx, &acp.NewSessionRequest{Cwd: "/w"})
	if err != nil {
		t.Fatal(err)
	}
	if err := agent.conn.Session(session.SessionID).Update(ctx, &acp.SubagentUpdate{SessionID: "child"}); err != nil {
		t.Fatal(err)
	}
	childCtx := agent.conn.Session("child").Context()
	if childCtx.Err() != nil {
		t.Fatal("the child context ended early")
	}
	if _, err := clientConn.CloseSession(ctx, &acp.CloseSessionRequest{SessionID: session.SessionID}); err != nil {
		t.Fatal(err)
	}
	if childCtx.Err() == nil {
		t.Fatal("the child context did not end with its root")
	}
}

// TestReplayedCapabilitiesDoNotAllowCancel: a replayed subagent_update
// that advertises cancel does not let the Client cancel the child.
func TestReplayedCapabilitiesDoNotAllowCancel(t *testing.T) {
	t.Parallel()
	agent := &servingAgent{finished: make(chan acp.SessionID, 8)}
	agent.resume = func(ctx context.Context, request *acp.ResumeSessionRequest) error {
		session := agent.conn.Session(request.SessionID)
		history := []acp.SessionUpdate{&acp.SubagentUpdate{SessionID: "child", Capabilities: acp.PatchValue(acp.SubagentSessionCapabilities{Cancel: &acp.SessionCancelCapabilities{}})}}
		if err := session.Replay(ctx, history); err != nil {
			return err
		}
		return session.SyncState(ctx)
	}
	_, clientConn, _ := newAgentHarness(t, agent, func(conn Conn) { agent.conn = conn }, nil, nil)
	ctx := testContext(t)
	if _, err := clientConn.ResumeSession(ctx, &acp.ResumeSessionRequest{SessionID: "stored", Cwd: "/w", ReplayFrom: &acp.ReplayFromStart{}}); err != nil {
		t.Fatal(err)
	}
	child, ok := internals(agent.conn).child("child")
	if !ok || child.cancel {
		t.Fatalf("child %+v, %v: want announced without cancel", child, ok)
	}
}

// TestCancelAfterCommitCancelsTurn: a session/cancel that arrives after
// Commit, while the Agent inserts the prompt in its runtime, cancels the
// prompt's turn.
func TestCancelAfterCommitCancelsTurn(t *testing.T) {
	t.Parallel()
	committed := make(chan struct{})
	proceed := make(chan struct{})
	_, clientConn, recorder := newServingHarness(t, func(serving *servingAgent) {
		serving.beforeInsert = func(prompt *QueuedPrompt) {
			if err := prompt.Commit(); err != nil {
				t.Error(err)
			}
			close(committed)
			<-proceed
		}
	})
	ctx := testContext(t)
	session, err := clientConn.NewSession(ctx, &acp.NewSessionRequest{Cwd: "/w"})
	if err != nil {
		t.Fatal(err)
	}
	prompted := make(chan error, 1)
	go func() {
		_, err := clientConn.Prompt(ctx, textPrompt(session.SessionID, "work"))
		prompted <- err
	}()
	<-committed
	if err := clientConn.CancelSession(ctx, &acp.CancelSessionNotification{SessionID: session.SessionID}); err != nil {
		t.Fatal(err)
	}
	if _, err := clientConn.ListSessions(ctx, &acp.ListSessionsRequest{}); err != nil {
		t.Fatal(err)
	}
	close(proceed)
	if err := <-prompted; err != nil {
		t.Fatal(err)
	}
	updates := recorder.waitFor(t, func(updates []acp.SessionUpdate) bool { return countIdle(updates) == 2 })
	if got := describe(updates); strings.Contains(got, "echo: work") || !strings.HasSuffix(got, "running idle(cancelled)") {
		t.Fatalf("got %s, want a cancelled turn without work", got)
	}
}

// TestFailedResumeClosesHeldChildren: a child whose announcement was still
// held when a resume of a closed root failed is closed, and its held
// updates never reach the Client.
func TestFailedResumeClosesHeldChildren(t *testing.T) {
	t.Parallel()
	agent := &servingAgent{finished: make(chan acp.SessionID, 8)}
	agent.resume = func(_ context.Context, request *acp.ResumeSessionRequest) error {
		live := context.Background()
		if err := agent.conn.Session(request.SessionID).Update(live, &acp.SubagentUpdate{SessionID: "held_child"}); err != nil {
			return err
		}
		if err := agent.conn.Session("held_child").Update(live, &acp.AgentMessageChunk{MessageID: "x", Content: acp.Text("held-child")}); err != nil {
			return err
		}
		return errors.New("the resume failed")
	}
	_, clientConn, recorder := newAgentHarness(t, agent, func(conn Conn) { agent.conn = conn }, nil, nil)
	ctx := testContext(t)
	if _, err := clientConn.ResumeSession(ctx, &acp.ResumeSessionRequest{SessionID: "stored", Cwd: "/w", ReplayFrom: &acp.ReplayFromStart{}}); err == nil {
		t.Fatal("the resume succeeded")
	}
	if err := agent.conn.Session("held_child").Update(ctx, &acp.AgentMessageChunk{MessageID: "y", Content: acp.Text("later")}); !errors.Is(err, ErrSessionClosed) {
		t.Fatalf("update for the child: got %v, want ErrSessionClosed", err)
	}
	if _, err := clientConn.ListSessions(ctx, &acp.ListSessionsRequest{}); err != nil {
		t.Fatal(err)
	}
	if got := describe(recorder.snapshot()); strings.Contains(got, "held-child") || strings.Contains(got, "SubagentUpdate") {
		t.Fatalf("held output of the failed resume reached the Client: %s", got)
	}
}

// TestCloseKeepsSessionBusyUntilItEnds: a close keeps the session busy
// from its start to its end, so that a later lifecycle request waits.
func TestCloseKeepsSessionBusyUntilItEnds(t *testing.T) {
	t.Parallel()
	var agent *servingAgent
	busyInHandler := make(chan bool, 1)
	agent, clientConn, _ := newServingHarness(t, func(serving *servingAgent) {
		serving.closeHook = func() {
			internals(serving.conn).mutex.Lock()
			defer internals(serving.conn).mutex.Unlock()
			for _, record := range internals(serving.conn).sessions {
				busyInHandler <- record.busy
			}
		}
	})
	ctx := testContext(t)
	session, err := clientConn.NewSession(ctx, &acp.NewSessionRequest{Cwd: "/w"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := clientConn.CloseSession(ctx, &acp.CloseSessionRequest{SessionID: session.SessionID}); err != nil {
		t.Fatal(err)
	}
	if !<-busyInHandler {
		t.Fatal("the session was not busy during its close")
	}
	waitUntil(t, func() bool {
		internals(agent.conn).mutex.Lock()
		defer internals(agent.conn).mutex.Unlock()
		return !internals(agent.conn).sessions[session.SessionID].busy
	})
}

// serveHandler serves conn with Serve for a SessionServer and with
// ServePrompts for a PromptHandler, so that a test harness takes either.
func serveHandler(conn Conn, handler Handler) error {
	switch handler := handler.(type) {
	case SessionServer:
		return conn.Serve(handler)
	case PromptHandler:
		return conn.ServePrompts(handler)
	}
	return fmt.Errorf("%T is neither a SessionServer nor a PromptHandler", handler)
}
