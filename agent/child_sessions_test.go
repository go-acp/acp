package agent

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"

	"github.com/go-acp/acp"
	"github.com/go-acp/acp/client"
)

// sessionObserver records updates with their session, in receive order.
type sessionObserver struct {
	mutex  sync.Mutex
	events []string
}

func (o *sessionObserver) snapshot() []string {
	o.mutex.Lock()
	defer o.mutex.Unlock()
	return append([]string{}, o.events...)
}

func (o *sessionObserver) ObserveUpdate(notification *acp.UpdateSessionNotification) {
	o.mutex.Lock()
	defer o.mutex.Unlock()
	o.events = append(o.events, string(notification.SessionID)+":"+describe([]acp.SessionUpdate{notification.Update}))
}

func (*sessionObserver) ObserveRequest(string, any)            {}
func (*sessionObserver) ObserveCall(string, any)               {}
func (*sessionObserver) ObserveResult(string, any, any, error) {}

// a known child p that the replay does not announce
// stays held until the response. A new child c3 that p announces during
// the request gets its replay_complete, and its live updates, from the tail
// of Replay, before its announcement on p reaches the wire.
func TestChildMarkerFollowsHeldAnnouncement(t *testing.T) {
	t.Parallel()
	agent := &servingAgent{finished: make(chan acp.SessionID, 8)}
	agent.resume = func(ctx context.Context, request *acp.ResumeSessionRequest) error {
		session := agent.conn.Session(request.SessionID)
		live := context.Background()
		if err := agent.conn.Session("p").Update(live, &acp.SubagentUpdate{SessionID: "c3"}); err != nil {
			return err
		}
		if err := agent.conn.Session("c3").Update(live, &acp.AgentMessageChunk{MessageID: "x", Content: acp.Text("c3-live")}); err != nil {
			return err
		}
		if err := session.Replay(ctx, []acp.SessionUpdate{&acp.AgentMessageChunk{MessageID: "old", Content: acp.Text("old")}}); err != nil {
			return err
		}
		return session.SyncState(ctx)
	}
	observer := &sessionObserver{}
	_, clientConn, recorder := newAgentHarness(t, agent, func(conn Conn) { agent.conn = conn }, nil, &client.Options{Observer: observer})
	ctx := testContext(t)
	session, err := clientConn.NewSession(ctx, &acp.NewSessionRequest{Cwd: "/w"})
	if err != nil {
		t.Fatal(err)
	}
	recorder.waitFor(t, func(updates []acp.SessionUpdate) bool { return countIdle(updates) == 1 })
	if err := agent.conn.Session(session.SessionID).Update(ctx, &acp.SubagentUpdate{SessionID: "p"}); err != nil {
		t.Fatal(err)
	}
	if _, err := clientConn.ListSessions(ctx, &acp.ListSessionsRequest{}); err != nil {
		t.Fatal(err)
	}
	before := len(observer.snapshot())
	if _, err := clientConn.ResumeSession(ctx, &acp.ResumeSessionRequest{SessionID: session.SessionID, Cwd: "/w", ReplayFrom: &acp.ReplayFromStart{}}); err != nil {
		t.Fatal(err)
	}
	if _, err := clientConn.ListSessions(ctx, &acp.ListSessionsRequest{}); err != nil {
		t.Fatal(err)
	}
	got := strings.Join(observer.snapshot()[before:], " | ")
	announce := strings.Index(got, "p:*acp.SubagentUpdate")
	if strings.Index(got, "c3:*acp.ReplayComplete") < announce || strings.Index(got, "c3:agent_chunk") < announce {
		t.Fatalf("c3 sent updates before its announcing subagent_update")
	}
}

// a child that the handler announces after Replay
// returned (the current subagent_update that the spec asks for) gets no
// replay_complete, and its live updates wait for the response.
func TestChildAnnouncedAfterReplayGetsMarker(t *testing.T) {
	t.Parallel()
	agent := &servingAgent{finished: make(chan acp.SessionID, 8)}
	agent.resume = func(ctx context.Context, request *acp.ResumeSessionRequest) error {
		session := agent.conn.Session(request.SessionID)
		if err := session.Replay(ctx, []acp.SessionUpdate{&acp.AgentMessageChunk{MessageID: "old", Content: acp.Text("old")}}); err != nil {
			return err
		}
		// Current state of a background child, after the parent's marker.
		if err := session.Update(ctx, &acp.SubagentUpdate{SessionID: "bg", State: acp.PatchValue[acp.StateUpdate](&acp.RunningStateUpdate{})}); err != nil {
			return err
		}
		if err := agent.conn.Session("bg").Update(context.Background(), &acp.AgentMessageChunk{MessageID: "x", Content: acp.Text("bg-live")}); err != nil {
			return err
		}
		return session.SyncState(ctx)
	}
	observer := &sessionObserver{}
	_, clientConn, _ := newAgentHarness(t, agent, func(conn Conn) { agent.conn = conn }, nil, &client.Options{Observer: observer})
	ctx := testContext(t)
	if _, err := clientConn.ResumeSession(ctx, &acp.ResumeSessionRequest{SessionID: "stored", Cwd: "/w", ReplayFrom: &acp.ReplayFromStart{}}); err != nil {
		t.Fatal(err)
	}
	if _, err := clientConn.ListSessions(ctx, &acp.ListSessionsRequest{}); err != nil {
		t.Fatal(err)
	}
	got := strings.Join(observer.snapshot(), " | ")
	if !strings.Contains(got, "bg:*acp.ReplayComplete") {
		t.Fatalf("bg was announced between the request and the response, and got no replay_complete")
	}
}

// a failed session/resume that names a child of a closed root
// leaves a closed record for the child. After the root is resumed and
// announces the child again, sends for the child fail.
func TestFailedRequestLeavesNoRecord(t *testing.T) {
	t.Parallel()
	agent := &servingAgent{finished: make(chan acp.SessionID, 8)}
	agent.resume = func(ctx context.Context, request *acp.ResumeSessionRequest) error {
		if request.SessionID == "child" {
			return acp.SessionNotFoundError(request.SessionID)
		}
		return agent.conn.Session(request.SessionID).SyncState(ctx)
	}
	_, clientConn, _ := newAgentHarness(t, agent, func(conn Conn) { agent.conn = conn }, nil, nil)
	ctx := testContext(t)
	session, err := clientConn.NewSession(ctx, &acp.NewSessionRequest{Cwd: "/w"})
	if err != nil {
		t.Fatal(err)
	}
	root := agent.conn.Session(session.SessionID)
	if err := root.Update(ctx, &acp.SubagentUpdate{SessionID: "child"}); err != nil {
		t.Fatal(err)
	}
	if _, err := clientConn.CloseSession(ctx, &acp.CloseSessionRequest{SessionID: session.SessionID}); err != nil {
		t.Fatal(err)
	}
	if _, err := clientConn.ResumeSession(ctx, &acp.ResumeSessionRequest{SessionID: "child", Cwd: "/w"}); err == nil {
		t.Fatal("the resume of a closed child succeeded")
	}
	if _, err := clientConn.ResumeSession(ctx, &acp.ResumeSessionRequest{SessionID: session.SessionID, Cwd: "/w"}); err != nil {
		t.Fatal(err)
	}
	if err := root.Update(ctx, &acp.SubagentUpdate{SessionID: "child"}); err != nil {
		t.Fatal(err)
	}
	if err := agent.conn.Session("child").Update(ctx, &acp.AgentMessageChunk{MessageID: "x", Content: acp.Text("child-live")}); errors.Is(err, ErrSessionClosed) {
		t.Fatalf("the child of the resumed root cannot send: %v", err)
	}
}

// delegatingAgent runs each prompt as a root turn that waits for a turn of
// a child session.
type delegatingAgent struct {
	*servingAgent
	childRunning chan struct{}
}

func (a *delegatingAgent) ServeSession(ctx context.Context, session Session) error {
	for {
		prompt, err := session.NextPrompt(ctx)
		if err != nil {
			return err
		}
		if err := prompt.Insert(ctx, "m1"); err != nil {
			continue
		}
		_ = session.RunTurn(ctx, func(ctx context.Context) (acp.StopReason, error) {
			if err := session.Update(ctx, &acp.SubagentUpdate{SessionID: "child"}); err != nil {
				return "", err
			}
			child := a.conn.Session("child")
			err := child.RunTurn(ctx, func(ctx context.Context) (acp.StopReason, error) {
				a.childRunning <- struct{}{}
				<-ctx.Done()
				return "", ctx.Err()
			})
			return "", err
		})
	}
}

// session/cancel on the root stops the child turn that the root
// waits for; the child reports stopReason error, not cancelled.
func TestChildTurnCancelledByParent(t *testing.T) {
	t.Parallel()
	agent := &delegatingAgent{servingAgent: &servingAgent{finished: make(chan acp.SessionID, 8)}, childRunning: make(chan struct{}, 1)}
	observer := &sessionObserver{}
	_, clientConn, _ := newAgentHarness(t, agent, func(conn Conn) { agent.conn = conn }, nil, &client.Options{Observer: observer})
	ctx := testContext(t)
	session, err := clientConn.NewSession(ctx, &acp.NewSessionRequest{Cwd: "/w"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := clientConn.Prompt(ctx, textPrompt(session.SessionID, "delegate")); err != nil {
		t.Fatal(err)
	}
	<-agent.childRunning
	if err := clientConn.CancelSession(ctx, &acp.CancelSessionNotification{SessionID: session.SessionID}); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, func() bool { return strings.Contains(strings.Join(observer.snapshot(), " | "), "s1:idle(cancelled)") })
	got := strings.Join(observer.snapshot(), " | ")
	if !strings.Contains(got, "child:idle(cancelled)") {
		t.Fatalf("the child did not report idle(cancelled)")
	}
}

// at the end of a resume, the holds of the children that were
// known before it are released in map order: a grandchild's update can
// come before the held announcement on its parent.
func TestKnownChildrenReleaseParentFirst(t *testing.T) {
	t.Parallel()
	wrong := 0
	const rounds = 20
	for round := range rounds {
		agent := &servingAgent{finished: make(chan acp.SessionID, 8)}
		agent.resume = func(ctx context.Context, request *acp.ResumeSessionRequest) error {
			session := agent.conn.Session(request.SessionID)
			live := context.Background()
			// Live work, in the right order: root announces p, p
			// announces c, c works.
			if err := session.Update(live, &acp.SubagentUpdate{SessionID: "p"}); err != nil {
				return err
			}
			if err := agent.conn.Session("p").Update(live, &acp.SubagentUpdate{SessionID: "c"}); err != nil {
				return err
			}
			if err := agent.conn.Session("c").Update(live, &acp.AgentMessageChunk{MessageID: "x", Content: acp.Text("c-live")}); err != nil {
				return err
			}
			if err := session.Replay(ctx, nil); err != nil {
				return err
			}
			return session.SyncState(ctx)
		}
		observer := &sessionObserver{}
		_, clientConn, recorder := newAgentHarness(t, agent, func(conn Conn) { agent.conn = conn }, nil, &client.Options{Observer: observer})
		ctx := testContext(t)
		session, err := clientConn.NewSession(ctx, &acp.NewSessionRequest{Cwd: "/w"})
		if err != nil {
			t.Fatal(err)
		}
		recorder.waitFor(t, func(updates []acp.SessionUpdate) bool { return countIdle(updates) == 1 })
		root := agent.conn.Session(session.SessionID)
		if err := root.Update(ctx, &acp.SubagentUpdate{SessionID: "p"}); err != nil {
			t.Fatal(err)
		}
		if err := agent.conn.Session("p").Update(ctx, &acp.SubagentUpdate{SessionID: "c"}); err != nil {
			t.Fatal(err)
		}
		before := len(observer.snapshot())
		if _, err := clientConn.ResumeSession(ctx, &acp.ResumeSessionRequest{SessionID: session.SessionID, Cwd: "/w", ReplayFrom: &acp.ReplayFromStart{}}); err != nil {
			t.Fatal(err)
		}
		got := strings.Join(observer.snapshot()[before:], " | ")
		if strings.Index(got, "c:agent_chunk(c-live)") < strings.Index(got, "p:*acp.SubagentUpdate") {
			wrong++
			if wrong == 1 {
				t.Logf("round %d: %s", round, got)
			}
		}
	}
	if wrong > 0 {
		t.Fatalf("in %d of %d rounds the grandchild's live update came before the held announcement on its parent", wrong, rounds)
	}
}
