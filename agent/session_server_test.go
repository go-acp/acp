package agent

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-acp/acp"
	"github.com/go-acp/acp/client"
	"github.com/go-acp/acp/transport"
)

// servingAgent implements SessionServer. Each prompt runs one turn that
// echoes the prompt text. A prompt "block" waits until its turn is
// cancelled; "fail" returns an error.
type servingAgent struct {
	conn     Conn
	nextID   atomic.Int64
	serving  atomic.Int64
	finished chan acp.SessionID
	// resume, when set, runs in ResumeSession in place of the default.
	resume func(ctx context.Context, request *acp.ResumeSessionRequest) error
	// failClose makes the next CloseSession fail.
	failClose atomic.Bool
	// afterInsert, when set, runs after each Insert, before RunTurn.
	afterInsert func()
	// beforeInsert, when set, runs before each Insert.
	beforeInsert func(prompt *QueuedPrompt)
	// closeHook, when set, runs in CloseSession.
	closeHook func()
}

func (a *servingAgent) NewSession(context.Context, *acp.NewSessionRequest) (*acp.NewSessionResponse, error) {
	return &acp.NewSessionResponse{SessionID: acp.SessionID(fmt.Sprintf("s%d", a.nextID.Add(1)))}, nil
}

func (a *servingAgent) ResumeSession(ctx context.Context, request *acp.ResumeSessionRequest) (*acp.ResumeSessionResponse, error) {
	if a.resume != nil {
		if err := a.resume(ctx, request); err != nil {
			return nil, err
		}
		return &acp.ResumeSessionResponse{}, nil
	}
	return &acp.ResumeSessionResponse{}, a.conn.Session(request.SessionID).Update(ctx, &acp.IdleStateUpdate{})
}

func (a *servingAgent) ListSessions(context.Context, *acp.ListSessionsRequest) (*acp.ListSessionsResponse, error) {
	return &acp.ListSessionsResponse{Sessions: []acp.SessionInfo{}}, nil
}

func (a *servingAgent) CloseSession(context.Context, *acp.CloseSessionRequest) (*acp.CloseSessionResponse, error) {
	if a.closeHook != nil {
		a.closeHook()
	}
	if a.failClose.CompareAndSwap(true, false) {
		return nil, errors.New("the close failed")
	}
	return &acp.CloseSessionResponse{}, nil
}

func (a *servingAgent) ServeSession(ctx context.Context, session Session) error {
	a.serving.Add(1)
	defer func() {
		a.serving.Add(-1)
		a.finished <- session.ID()
	}()
	if err := session.SetBackground(ctx, nil); err != nil {
		return err
	}
	for {
		prompt, err := session.NextPrompt(ctx)
		if err != nil {
			return err
		}
		messageID := acp.MessageID(fmt.Sprintf("m%d", a.nextID.Add(1)))
		if a.beforeInsert != nil {
			a.beforeInsert(prompt)
		}
		if err := prompt.Insert(ctx, messageID); err != nil {
			continue
		}
		if a.afterInsert != nil {
			a.afterInsert()
		}
		text := prompt.Request().Prompt[0].(*acp.TextContent).Text
		_ = session.RunTurn(ctx, func(ctx context.Context) (acp.StopReason, error) {
			switch text {
			case "block":
				<-ctx.Done()
				return acp.StopReasonEndTurn, ctx.Err()
			case "fail":
				return "", errors.New("the model is down")
			case "action":
				if err := session.Update(ctx, &acp.RequiresActionStateUpdate{}); err != nil {
					return "", err
				}
				return "", session.SyncState(ctx)
			}
			return "", session.Update(ctx, &acp.AgentMessageChunk{MessageID: messageID + "_reply", Content: acp.Text("echo: " + text)})
		})
	}
}

func newServingHarness(t *testing.T, configure ...func(*servingAgent)) (*servingAgent, client.Conn, *recorder) {
	t.Helper()
	clientTransport, agentTransport := newPipeTransports()
	agent := &servingAgent{finished: make(chan acp.SessionID, 8)}
	for _, apply := range configure {
		apply(agent)
	}
	agent.conn = New(transport.NewStream(agentTransport, nil), &Options{Info: acp.Implementation{Name: "a", Version: "1"}, StrictDecoding: true})
	served := make(chan error, 1)
	go func() { served <- serveHandler(agent.conn, agent) }()
	recorder := newRecorder()
	clientConn := client.New(transport.NewStream(clientTransport, nil), recorder, &client.Options{StrictDecoding: true})
	t.Cleanup(func() {
		_ = clientConn.Close()
		if err := <-served; err != nil {
			t.Errorf("Serve: %v", err)
		}
		if agent.serving.Load() != 0 {
			t.Error("ServeSession still runs after Serve returned")
		}
	})
	ctx := testContext(t)
	if _, err := clientConn.Initialize(ctx, &acp.InitializeRequest{Info: acp.Implementation{Name: "c", Version: "1"}}); err != nil {
		t.Fatal(err)
	}
	return agent, clientConn, recorder
}

func TestSessionServerTurns(t *testing.T) {
	t.Parallel()
	_, clientConn, recorder := newServingHarness(t)
	ctx := testContext(t)
	session, err := clientConn.NewSession(ctx, &acp.NewSessionRequest{Cwd: "/w"})
	if err != nil {
		t.Fatal(err)
	}
	for _, text := range []string{"one", "fail", "two"} {
		if _, err := clientConn.Prompt(ctx, textPrompt(session.SessionID, text)); err != nil {
			t.Fatal(err)
		}
	}
	updates := recorder.waitFor(t, func(updates []acp.SessionUpdate) bool { return countIdle(updates) == 4 })
	got := describe(updates)
	for _, want := range []string{"running agent_chunk(echo: one) idle(end_turn)", "running idle(error)", "running agent_chunk(echo: two) idle(end_turn)"} {
		if !strings.Contains(got, want) {
			t.Fatalf("missing %q in %s", want, got)
		}
	}
	// Every state update carries the background list once it is set.
	for _, update := range updates {
		switch update := update.(type) {
		case *acp.RunningStateUpdate:
			if update.Background == nil {
				t.Fatal("a running state without the background list")
			}
		case *acp.IdleStateUpdate:
			if update.Background == nil {
				t.Fatal("an idle state without the background list")
			}
		}
	}
}

func TestSessionServerCancel(t *testing.T) {
	t.Parallel()
	agent, clientConn, recorder := newServingHarness(t)
	ctx := testContext(t)
	session, err := clientConn.NewSession(ctx, &acp.NewSessionRequest{Cwd: "/w"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := clientConn.Prompt(ctx, textPrompt(session.SessionID, "block")); err != nil {
		t.Fatal(err)
	}
	recorder.waitFor(t, func(updates []acp.SessionUpdate) bool { return strings.Contains(describe(updates), "running") })
	held := make(chan error, 1)
	go func() {
		_, err := clientConn.Prompt(ctx, textPrompt(session.SessionID, "held"))
		held <- err
	}()
	waitUntil(t, func() bool { return internals(agent.conn).queue.Len(session.SessionID) == 1 })
	if err := clientConn.CancelSession(ctx, &acp.CancelSessionNotification{SessionID: session.SessionID}); err != nil {
		t.Fatal(err)
	}
	if err := <-held; !errors.Is(err, acp.ErrorCodeRequestCancelled) {
		t.Fatalf("held prompt: got %v, want -32800", err)
	}
	updates := recorder.waitFor(t, func(updates []acp.SessionUpdate) bool { return countIdle(updates) == 2 })
	if !strings.HasSuffix(describe(updates), "running idle(cancelled)") {
		t.Fatalf("got %s", describe(updates))
	}
}

// TestSessionServerClose: session/close cancels the running turn, and its
// idle(cancelled) is sent before the close response. ServeSession returns.
func TestSessionServerClose(t *testing.T) {
	t.Parallel()
	agent, clientConn, recorder := newServingHarness(t)
	ctx := testContext(t)
	session, err := clientConn.NewSession(ctx, &acp.NewSessionRequest{Cwd: "/w"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := clientConn.Prompt(ctx, textPrompt(session.SessionID, "block")); err != nil {
		t.Fatal(err)
	}
	recorder.waitFor(t, func(updates []acp.SessionUpdate) bool { return strings.Contains(describe(updates), "running") })
	if _, err := clientConn.CloseSession(ctx, &acp.CloseSessionRequest{SessionID: session.SessionID}); err != nil {
		t.Fatal(err)
	}
	// CloseSession returned after the updates before its response.
	if got := describe(recorder.snapshot()); !strings.HasSuffix(got, "idle(cancelled)") {
		t.Fatalf("the close response came before the final idle: %s", got)
	}
	select {
	case <-agent.finished:
	case <-time.After(testTimeout):
		t.Fatal("ServeSession did not return")
	}
	// Resume serves the session again.
	if _, err := clientConn.ResumeSession(ctx, &acp.ResumeSessionRequest{SessionID: session.SessionID, Cwd: "/w"}); err != nil {
		t.Fatal(err)
	}
	if _, err := clientConn.Prompt(ctx, textPrompt(session.SessionID, "again")); err != nil {
		t.Fatal(err)
	}
	recorder.waitFor(t, func(updates []acp.SessionUpdate) bool { return strings.Contains(describe(updates), "echo: again") })
}

// TestReplayHoldsLiveUpdates: a live update sent during a resume with
// replay reaches the Client after replay_complete, not between the
// historical updates.
func TestReplayHoldsLiveUpdates(t *testing.T) {
	t.Parallel()
	_, clientConn, recorder := newServingHarness(t, func(serving *servingAgent) {
		serving.resume = func(ctx context.Context, request *acp.ResumeSessionRequest) error {
			session := serving.conn.Session(request.SessionID)
			// A live update from other work: its context is not the
			// handler's.
			if err := session.Update(context.Background(), &acp.AgentMessageChunk{MessageID: "live", Content: acp.Text("live")}); err != nil {
				return err
			}
			history := []acp.SessionUpdate{&acp.AgentMessageChunk{MessageID: "old", Content: acp.Text("old")}}
			if err := session.Replay(ctx, history); err != nil {
				return err
			}
			return session.SyncState(ctx)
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
	before := len(recorder.snapshot())
	if _, err := clientConn.ResumeSession(ctx, &acp.ResumeSessionRequest{SessionID: session.SessionID, Cwd: "/w", ReplayFrom: &acp.ReplayFromStart{}}); err != nil {
		t.Fatal(err)
	}
	got := describe(recorder.snapshot()[before:])
	if want := "agent_chunk(old) *acp.ReplayComplete agent_chunk(live) idle()"; !strings.HasPrefix(got, want) {
		t.Fatalf("got %s, want prefix %s", got, want)
	}
}

// TestReplayAnnouncesEachChildOnce: a history that announces a child two
// times gives one replay of that child, with one replay_complete.
func TestReplayAnnouncesEachChildOnce(t *testing.T) {
	t.Parallel()
	_, clientConn, recorder := newServingHarness(t, func(serving *servingAgent) {
		serving.resume = func(ctx context.Context, request *acp.ResumeSessionRequest) error {
			history := []acp.SessionUpdate{
				&acp.SubagentUpdate{SessionID: "child"},
				&acp.SubagentUpdate{SessionID: "child", Title: acp.PatchValue("renamed")},
			}
			return serving.conn.Session(request.SessionID).Replay(ctx, history)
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
	before := len(recorder.snapshot())
	if _, err := clientConn.ResumeSession(ctx, &acp.ResumeSessionRequest{SessionID: session.SessionID, Cwd: "/w", ReplayFrom: &acp.ReplayFromStart{}}); err != nil {
		t.Fatal(err)
	}
	if got := strings.Count(describe(recorder.snapshot()[before:]), "*acp.ReplayComplete"); got != 2 {
		t.Fatalf("got %d replay_complete, want 2 (the child and the root)", got)
	}
}

// TestFailedCloseKeepsServing: when CloseSession fails, the session stays
// active and its prompts are served again.
func TestFailedCloseKeepsServing(t *testing.T) {
	t.Parallel()
	agent, clientConn, recorder := newServingHarness(t)
	ctx := testContext(t)
	session, err := clientConn.NewSession(ctx, &acp.NewSessionRequest{Cwd: "/w"})
	if err != nil {
		t.Fatal(err)
	}
	agent.failClose.Store(true)
	if _, err := clientConn.CloseSession(ctx, &acp.CloseSessionRequest{SessionID: session.SessionID}); err == nil {
		t.Fatal("the close succeeded")
	}
	if _, err := clientConn.Prompt(ctx, textPrompt(session.SessionID, "after")); err != nil {
		t.Fatal(err)
	}
	recorder.waitFor(t, func(updates []acp.SessionUpdate) bool { return strings.Contains(describe(updates), "echo: after") })
}

// TestFailedResumeClosesNewChildren: a child that a failed resume
// announced cannot send updates after the failure.
func TestFailedResumeClosesNewChildren(t *testing.T) {
	t.Parallel()
	agent, clientConn, _ := newServingHarness(t, func(serving *servingAgent) {
		serving.resume = func(ctx context.Context, request *acp.ResumeSessionRequest) error {
			if err := serving.conn.Session(request.SessionID).Update(ctx, &acp.SubagentUpdate{SessionID: "new_child"}); err != nil {
				return err
			}
			return errors.New("the resume failed")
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
	if _, err := clientConn.ResumeSession(ctx, &acp.ResumeSessionRequest{SessionID: session.SessionID, Cwd: "/w"}); err == nil {
		t.Fatal("the resume succeeded")
	}
	if err := agent.conn.Session("new_child").Update(ctx, &acp.ReplayComplete{}); !errors.Is(err, ErrSessionClosed) {
		t.Fatalf("a child of a failed resume: got %v, want ErrSessionClosed", err)
	}
}

// TestCancelBeforeRunTurn: a session/cancel that arrives after the prompt
// was inserted, and before its turn started, cancels that turn.
func TestCancelBeforeRunTurn(t *testing.T) {
	t.Parallel()
	inserted := make(chan struct{})
	proceed := make(chan struct{})
	_, clientConn, recorder := newServingHarness(t, func(serving *servingAgent) {
		serving.afterInsert = func() {
			inserted <- struct{}{}
			<-proceed
		}
	})
	ctx := testContext(t)
	session, err := clientConn.NewSession(ctx, &acp.NewSessionRequest{Cwd: "/w"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := clientConn.Prompt(ctx, textPrompt(session.SessionID, "work")); err != nil {
		t.Fatal(err)
	}
	<-inserted
	if err := clientConn.CancelSession(ctx, &acp.CancelSessionNotification{SessionID: session.SessionID}); err != nil {
		t.Fatal(err)
	}
	// A round trip: the Agent handled the cancel before this answer.
	if _, err := clientConn.ListSessions(ctx, &acp.ListSessionsRequest{}); err != nil {
		t.Fatal(err)
	}
	close(proceed)
	updates := recorder.waitFor(t, func(updates []acp.SessionUpdate) bool { return countIdle(updates) == 2 })
	if got := describe(updates); strings.Contains(got, "echo: work") || !strings.HasSuffix(got, "running idle(cancelled)") {
		t.Fatalf("got %s, want a cancelled turn without work", got)
	}
}

// TestSyncStateReportsRequiresAction: during a turn that waits for the
// Client, SyncState reports requires_action, and state updates from the
// Agent get the background list.
func TestSyncStateReportsRequiresAction(t *testing.T) {
	t.Parallel()
	_, clientConn, recorder := newServingHarness(t)
	ctx := testContext(t)
	session, err := clientConn.NewSession(ctx, &acp.NewSessionRequest{Cwd: "/w"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := clientConn.Prompt(ctx, textPrompt(session.SessionID, "action")); err != nil {
		t.Fatal(err)
	}
	updates := recorder.waitFor(t, func(updates []acp.SessionUpdate) bool { return countIdle(updates) == 2 })
	want := "running *acp.RequiresActionStateUpdate *acp.RequiresActionStateUpdate idle(end_turn)"
	if got := describe(updates); !strings.HasSuffix(got, want) {
		t.Fatalf("got %s, want suffix %s", got, want)
	}
	for _, update := range updates {
		if update, ok := update.(*acp.RequiresActionStateUpdate); ok && update.Background == nil {
			t.Fatal("a requires_action state without the background list")
		}
	}
}

// TestContextEndsAfterClose: the session's context stays ended after the
// close, until a resume serves the session again.
func TestContextEndsAfterClose(t *testing.T) {
	t.Parallel()
	agent, clientConn, _ := newServingHarness(t)
	ctx := testContext(t)
	session, err := clientConn.NewSession(ctx, &acp.NewSessionRequest{Cwd: "/w"})
	if err != nil {
		t.Fatal(err)
	}
	handle := agent.conn.Session(session.SessionID)
	if handle.Context().Err() != nil {
		t.Fatal("the context of an active session ended")
	}
	if _, err := clientConn.CloseSession(ctx, &acp.CloseSessionRequest{SessionID: session.SessionID}); err != nil {
		t.Fatal(err)
	}
	if handle.Context().Err() == nil {
		t.Fatal("the context of a closed session did not end")
	}
	if _, err := clientConn.ResumeSession(ctx, &acp.ResumeSessionRequest{SessionID: session.SessionID, Cwd: "/w"}); err != nil {
		t.Fatal(err)
	}
	if handle.Context().Err() != nil {
		t.Fatal("the context of a resumed session ended")
	}
}

// TestCloseDuringResumeClosesResumedSession: a session/close that arrives
// while a resume of the same session runs waits for the resume, then
// closes the resumed session.
func TestCloseDuringResumeClosesResumedSession(t *testing.T) {
	t.Parallel()
	entered := make(chan struct{})
	release := make(chan struct{})
	agent, clientConn, _ := newServingHarness(t, func(serving *servingAgent) {
		serving.resume = func(context.Context, *acp.ResumeSessionRequest) error {
			close(entered)
			<-release
			return nil
		}
	})
	ctx := testContext(t)
	resumed := make(chan error, 1)
	go func() {
		_, err := clientConn.ResumeSession(ctx, &acp.ResumeSessionRequest{SessionID: "stored", Cwd: "/w"})
		resumed <- err
	}()
	<-entered
	closed := make(chan error, 1)
	go func() {
		_, err := clientConn.CloseSession(ctx, &acp.CloseSessionRequest{SessionID: "stored"})
		closed <- err
	}()
	// The close waits for the resume.
	waitUntil(t, func() bool {
		internals(agent.conn).mutex.Lock()
		defer internals(agent.conn).mutex.Unlock()
		return len(internals(agent.conn).sessions["stored"].afterSettle) == 1
	})
	close(release)
	if err := <-resumed; err != nil {
		t.Fatal(err)
	}
	if err := <-closed; err != nil {
		t.Fatal(err)
	}
	if _, err := clientConn.Prompt(ctx, textPrompt("stored", "late")); !errors.Is(err, acp.ErrorCodeResourceNotFound) {
		t.Fatalf("prompt after the close: got %v, want -32002", err)
	}
}

// TestRootCloseCancelsChildTurn: closing a root session cancels the turn
// that runs in RunTurn for its child.
func TestRootCloseCancelsChildTurn(t *testing.T) {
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
	child := agent.conn.Session("child")
	started := make(chan struct{})
	turnErr := make(chan error, 1)
	go func() {
		turnErr <- child.RunTurn(ctx, func(ctx context.Context) (acp.StopReason, error) {
			close(started)
			<-ctx.Done()
			return "", nil
		})
	}()
	<-started
	if _, err := clientConn.CloseSession(ctx, &acp.CloseSessionRequest{SessionID: session.SessionID}); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-turnErr:
		// The child's final idle may come after the close, when its send
		// fails.
		if err != nil && !errors.Is(err, ErrSessionClosed) {
			t.Fatal(err)
		}
	case <-time.After(testTimeout):
		t.Fatal("the child turn was not cancelled")
	}
}

// lookupAgent is a servingAgent that implements PromptKeyLookup.
type lookupAgent struct{ *servingAgent }

func (*lookupAgent) LookupPromptKey(_ context.Context, _ acp.SessionID, key acp.IdempotencyKey) (acp.MessageID, bool, error) {
	return "earlier", key == "known", nil
}

// TestLookupPromptKey: PromptKeyLookup answers a prompt whose key an
// earlier connection inserted, without a new turn.
func TestLookupPromptKey(t *testing.T) {
	t.Parallel()
	clientTransport, agentTransport := newPipeTransports()
	agent := &lookupAgent{&servingAgent{finished: make(chan acp.SessionID, 8)}}
	agent.conn = New(transport.NewStream(agentTransport, nil), &Options{
		Info: acp.Implementation{Name: "a", Version: "1"},
	})
	served := make(chan error, 1)
	go func() { served <- serveHandler(agent.conn, agent) }()
	clientConn := client.New(transport.NewStream(clientTransport, nil), newRecorder(), nil)
	t.Cleanup(func() {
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
	request := textPrompt(session.SessionID, "again")
	request.IdempotencyKey = "known"
	response, err := clientConn.Prompt(ctx, request)
	if err != nil {
		t.Fatal(err)
	}
	if response.MessageID != "earlier" {
		t.Fatalf("got messageId %q, want the earlier one", response.MessageID)
	}
}

// historyRecorder is a HistorySource with fixed histories.
type historyRecorder map[acp.SessionID][]acp.SessionUpdate

func (historyRecorder) Apply(acp.SessionID, acp.SessionUpdate) {}

func (h historyRecorder) History(sessionID acp.SessionID) []acp.SessionUpdate {
	return h[sessionID]
}

// TestReplayFiltersAndStopsCycles: Replay leaves out past values, and a
// child history that announces its parent does not replay the parent
// again.
func TestReplayFiltersAndStopsCycles(t *testing.T) {
	t.Parallel()
	clientTransport, agentTransport := newPipeTransports()
	agent := &servingAgent{finished: make(chan acp.SessionID, 8)}
	agent.resume = func(ctx context.Context, request *acp.ResumeSessionRequest) error {
		history := []acp.SessionUpdate{
			&acp.UsageUpdate{Used: 1, Size: 2},
			&acp.SessionInfoUpdate{Title: acp.PatchValue("old")},
			&acp.ConfigOptionUpdate{ConfigOptions: []acp.SessionConfigOption{}},
			&acp.AvailableCommandsUpdate{AvailableCommands: []acp.AvailableCommand{}},
			&acp.SubagentUpdate{SessionID: "child"},
		}
		return agent.conn.Session(request.SessionID).Replay(ctx, history)
	}
	agent.conn = New(transport.NewStream(agentTransport, nil), &Options{
		Info:     acp.Implementation{Name: "a", Version: "1"},
		Recorder: historyRecorder{"child": {&acp.SubagentUpdate{SessionID: "stored"}}},
	})
	served := make(chan error, 1)
	go func() { served <- serveHandler(agent.conn, agent) }()
	recorder := newRecorder()
	clientConn := client.New(transport.NewStream(clientTransport, nil), recorder, nil)
	t.Cleanup(func() {
		_ = clientConn.Close()
		if err := <-served; err != nil {
			t.Errorf("Serve: %v", err)
		}
	})
	ctx := testContext(t)
	if _, err := clientConn.Initialize(ctx, &acp.InitializeRequest{Info: acp.Implementation{Name: "c", Version: "1"}}); err != nil {
		t.Fatal(err)
	}
	if _, err := clientConn.ResumeSession(ctx, &acp.ResumeSessionRequest{SessionID: "stored", Cwd: "/w", ReplayFrom: &acp.ReplayFromStart{}}); err != nil {
		t.Fatal(err)
	}
	// The stored history of child announces stored, its own parent: the
	// SDK leaves that announcement out, as the spec forbids cycles.
	want := "*acp.SubagentUpdate *acp.ReplayComplete *acp.ReplayComplete"
	if got := describe(recorder.snapshot()); !strings.HasPrefix(got, want) {
		t.Fatalf("got %s, want prefix %s", got, want)
	}
}
