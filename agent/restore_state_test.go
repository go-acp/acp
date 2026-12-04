package agent

import (
	"context"
	"fmt"
	"slices"
	"sync/atomic"
	"testing"

	"github.com/go-acp/acp"
	"github.com/go-acp/acp/client"
	"github.com/go-acp/acp/state"
)

type restoringAgent struct {
	conn   Conn
	turns  atomic.Int64
	resume func(ctx context.Context, session Session) error
	work   func(ctx context.Context, session Session, text string) (acp.StopReason, error)
}

func (a *restoringAgent) NewSession(context.Context, *acp.NewSessionRequest) (*acp.NewSessionResponse, error) {
	return &acp.NewSessionResponse{SessionID: "s1"}, nil
}

func (a *restoringAgent) ResumeSession(ctx context.Context, request *acp.ResumeSessionRequest) (*acp.ResumeSessionResponse, error) {
	return &acp.ResumeSessionResponse{}, a.resume(ctx, a.conn.Session(request.SessionID))
}

func (a *restoringAgent) ListSessions(context.Context, *acp.ListSessionsRequest) (*acp.ListSessionsResponse, error) {
	return &acp.ListSessionsResponse{Sessions: []acp.SessionInfo{}}, nil
}

func (a *restoringAgent) CloseSession(context.Context, *acp.CloseSessionRequest) (*acp.CloseSessionResponse, error) {
	return &acp.CloseSessionResponse{}, nil
}

func (a *restoringAgent) ServeSession(ctx context.Context, session Session) error {
	for {
		prompt, err := session.NextPrompt(ctx)
		if err != nil {
			return err
		}
		messageID := acp.MessageID(fmt.Sprintf("m%d", a.turns.Add(1)))
		if err := prompt.Insert(ctx, messageID); err != nil {
			continue
		}
		text := prompt.Request().Prompt[0].(*acp.TextContent).Text
		_ = session.RunTurn(ctx, func(ctx context.Context) (acp.StopReason, error) {
			return a.work(ctx, session, text)
		})
	}
}

func stateUpdates(updates []acp.SessionUpdate) []int {
	var indexes []int
	for index, update := range updates {
		if _, ok := update.(acp.StateUpdate); ok {
			indexes = append(indexes, index)
		}
	}
	return indexes
}

func firstProcess(t *testing.T, background []acp.BackgroundWork) *state.Store {
	t.Helper()
	store := &state.Store{}
	agent := &restoringAgent{}
	agent.work = func(ctx context.Context, session Session, _ string) (acp.StopReason, error) {
		for _, item := range background {
			if item, ok := item.(*acp.BackgroundToolCall); ok {
				if err := session.Update(ctx, &acp.ToolCallUpdate{ToolCallID: item.ToolCallID, Title: acp.PatchValue("watch"), Status: acp.PatchValue(acp.ToolCallStatusInProgress)}); err != nil {
					return "", err
				}
			}
		}
		return acp.StopReasonEndTurn, session.SetBackground(ctx, background)
	}
	_, clientConn, recorder := newAgentHarness(t, agent, func(conn Conn) { agent.conn = conn }, &Options{Recorder: store}, nil)
	ctx := testContext(t)
	if _, err := clientConn.NewSession(ctx, &acp.NewSessionRequest{Cwd: "/w"}); err != nil {
		t.Fatal(err)
	}
	if _, err := clientConn.Prompt(ctx, textPrompt("s1", "hello")); err != nil {
		t.Fatal(err)
	}
	recorder.waitFor(t, func(updates []acp.SessionUpdate) bool { return countIdle(updates) == 1 })
	return store
}

func TestRestoreStateResumesInNewProcess(t *testing.T) {
	t.Parallel()
	for name, background := range map[string][]acp.BackgroundWork{
		"empty":     {},
		"non-empty": {&acp.BackgroundToolCall{ToolCallID: "call_1"}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			previous := firstProcess(t, background)
			persisted := previous.Session("s1")
			if persisted == nil || persisted.State == nil {
				t.Fatal("the first process recorded no state")
			}

			store := &state.Store{}
			for _, update := range previous.History("s1") {
				store.Apply("s1", update)
			}
			agent := &restoringAgent{}
			var restoreDuringTurn atomic.Value
			agent.resume = func(ctx context.Context, session Session) error {
				if err := session.RestoreState(persisted.State); err != nil {
					return err
				}
				if err := session.Replay(ctx, store.History("s1")); err != nil {
					return err
				}
				return session.SyncState(ctx)
			}
			agent.work = func(context.Context, Session, string) (acp.StopReason, error) {
				restoreDuringTurn.Store(fmt.Sprint(agent.conn.Session("s1").RestoreState(&acp.IdleStateUpdate{})))
				return acp.StopReasonEndTurn, nil
			}
			clientStore := &state.Store{}
			_, clientConn, recorder := newAgentHarness(t, agent, func(conn Conn) { agent.conn = conn }, &Options{Recorder: store}, &client.Options{Observer: clientStore})
			ctx := testContext(t)
			if _, err := clientConn.ResumeSession(ctx, &acp.ResumeSessionRequest{SessionID: "s1", Cwd: "/w", ReplayFrom: &acp.ReplayFromStart{}}); err != nil {
				t.Fatal(err)
			}
			resumed := recorder.snapshot()
			states := stateUpdates(resumed)
			if len(states) != 1 {
				t.Fatalf("resume sent %s; want exactly one state snapshot", describe(resumed))
			}
			marker := slices.IndexFunc(resumed, func(update acp.SessionUpdate) bool {
				_, ok := update.(*acp.ReplayComplete)
				return ok
			})
			if marker < 0 || states[0] < marker {
				t.Fatalf("resume sent %s; want the snapshot after replay_complete", describe(resumed))
			}
			idle, ok := resumed[states[0]].(*acp.IdleStateUpdate)
			if !ok || idle.StopReason != acp.StopReasonEndTurn {
				t.Fatalf("snapshot %+v, want idle with end_turn", resumed[states[0]])
			}
			if idle.Background == nil || len(idle.Background) != len(background) {
				t.Fatalf("snapshot background %v, want %v", idle.Background, background)
			}
			for _, item := range background {
				item := item.(*acp.BackgroundToolCall)
				announced := slices.IndexFunc(resumed, func(update acp.SessionUpdate) bool {
					toolCall, ok := update.(*acp.ToolCallUpdate)
					return ok && toolCall.ToolCallID == item.ToolCallID
				})
				if announced < 0 || announced > states[0] {
					t.Fatalf("resume sent %s; want %s announced before the snapshot", describe(resumed), item.ToolCallID)
				}
			}

			if session := clientStore.Session("s1"); session.LastStopReason != acp.StopReasonEndTurn || session.Completions != 0 || !session.BackgroundReported {
				t.Fatalf("client store: last stop reason %q, completions %d, background reported %v; want end_turn, 0, true",
					session.LastStopReason, session.Completions, session.BackgroundReported)
			}

			before := len(resumed)
			if _, err := clientConn.Prompt(ctx, textPrompt("s1", "again")); err != nil {
				t.Fatal(err)
			}
			turn := recorder.waitFor(t, func(updates []acp.SessionUpdate) bool { return countIdle(updates[before:]) == 1 })[before:]
			for _, index := range stateUpdates(turn) {
				if backgroundOf(turn[index].(acp.StateUpdate)) == nil {
					t.Fatalf("turn sent %s; a state omits the restored background list", describe(turn))
				}
			}
			if got, _ := restoreDuringTurn.Load().(string); got == "<nil>" || got == "" {
				t.Fatal("RestoreState during a turn did not fail")
			}
		})
	}
}

func TestSetBackgroundKeepsStopReason(t *testing.T) {
	t.Parallel()
	agent := &restoringAgent{}
	agent.work = func(context.Context, Session, string) (acp.StopReason, error) {
		return "", &acp.Error{Code: acp.ErrorCodeInternalError, Message: "the model is down"}
	}
	_, clientConn, recorder := newAgentHarness(t, agent, func(conn Conn) { agent.conn = conn }, nil, nil)
	ctx := testContext(t)
	if _, err := clientConn.NewSession(ctx, &acp.NewSessionRequest{Cwd: "/w"}); err != nil {
		t.Fatal(err)
	}
	if _, err := clientConn.Prompt(ctx, textPrompt("s1", "fail")); err != nil {
		t.Fatal(err)
	}
	recorder.waitFor(t, func(updates []acp.SessionUpdate) bool { return countIdle(updates) == 1 })
	session := agent.conn.Session("s1")
	if err := session.SetBackground(ctx, []acp.BackgroundWork{}); err != nil {
		t.Fatal(err)
	}
	if err := session.SyncState(ctx); err != nil {
		t.Fatal(err)
	}
	updates := recorder.waitFor(t, func(updates []acp.SessionUpdate) bool { return countIdle(updates) == 3 })
	for _, update := range updates[len(updates)-2:] {
		idle := update.(*acp.IdleStateUpdate)
		if idle.StopReason != acp.StopReasonError || idle.Error == nil || idle.Error.Message != "the model is down" {
			t.Fatalf("repeated idle %+v, want the error stop reason and its error", idle)
		}
		if idle.Background == nil {
			t.Fatalf("repeated idle %+v, want the background list", idle)
		}
	}
}

func TestRestoreStateNilDoesNothing(t *testing.T) {
	t.Parallel()
	agent := &restoringAgent{}
	_, clientConn, recorder := newAgentHarness(t, agent, func(conn Conn) { agent.conn = conn }, nil, nil)
	ctx := testContext(t)
	if _, err := clientConn.NewSession(ctx, &acp.NewSessionRequest{Cwd: "/w"}); err != nil {
		t.Fatal(err)
	}
	session := agent.conn.Session("s1")
	if err := session.RestoreState(&acp.IdleStateUpdate{StopReason: acp.StopReasonEndTurn, Background: []acp.BackgroundWork{}}); err != nil {
		t.Fatal(err)
	}
	if err := session.RestoreState(nil); err != nil {
		t.Fatalf("RestoreState(nil): %v, want nil", err)
	}
	if err := session.SyncState(ctx); err != nil {
		t.Fatal(err)
	}
	updates := recorder.waitFor(t, func(updates []acp.SessionUpdate) bool { return countIdle(updates) == 1 })
	idle := updates[len(updates)-1].(*acp.IdleStateUpdate)
	if idle.StopReason != acp.StopReasonEndTurn || idle.Background == nil {
		t.Fatalf("idle after RestoreState(nil) %+v, want the earlier restored state", idle)
	}
}

func TestRestoreStateFailsWhileActive(t *testing.T) {
	t.Parallel()
	agent := &restoringAgent{}
	_, clientConn, _ := newAgentHarness(t, agent, func(conn Conn) { agent.conn = conn }, nil, nil)
	ctx := testContext(t)
	if _, err := clientConn.NewSession(ctx, &acp.NewSessionRequest{Cwd: "/w"}); err != nil {
		t.Fatal(err)
	}
	session := agent.conn.Session("s1")
	for _, active := range []acp.StateUpdate{&acp.RunningStateUpdate{}, &acp.RequiresActionStateUpdate{}} {
		if err := session.Update(ctx, active); err != nil {
			t.Fatal(err)
		}
		if err := session.RestoreState(&acp.IdleStateUpdate{}); err == nil {
			t.Fatalf("RestoreState after %T did not fail", active)
		}
	}
	if err := session.Update(ctx, &acp.IdleStateUpdate{StopReason: acp.StopReasonEndTurn}); err != nil {
		t.Fatal(err)
	}
	if err := session.RestoreState(&acp.IdleStateUpdate{}); err != nil {
		t.Fatalf("RestoreState after idle: %v", err)
	}
}

func TestSyncStateSendsRestoredRunning(t *testing.T) {
	t.Parallel()
	agent := &restoringAgent{}
	_, clientConn, recorder := newAgentHarness(t, agent, func(conn Conn) { agent.conn = conn }, nil, nil)
	ctx := testContext(t)
	if _, err := clientConn.NewSession(ctx, &acp.NewSessionRequest{Cwd: "/w"}); err != nil {
		t.Fatal(err)
	}
	session := agent.conn.Session("s1")
	if err := session.RestoreState(&acp.RunningStateUpdate{Background: []acp.BackgroundWork{}}); err != nil {
		t.Fatal(err)
	}
	if err := session.SyncState(ctx); err != nil {
		t.Fatal(err)
	}
	updates := recorder.waitFor(t, func(updates []acp.SessionUpdate) bool { return len(stateUpdates(updates)) == 1 })
	running, ok := updates[stateUpdates(updates)[0]].(*acp.RunningStateUpdate)
	if !ok || running.Background == nil {
		t.Fatalf("SyncState sent %s, want running with the restored background list", describe(updates))
	}
}
