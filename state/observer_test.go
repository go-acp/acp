package state_test

import (
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-acp/acp"
	"github.com/go-acp/acp/agent"
	"github.com/go-acp/acp/client"
	"github.com/go-acp/acp/state"
	"github.com/go-acp/acp/transport"
)

type replayAgent struct {
	conn agent.Conn

	resumeGate chan struct{}
}

func (a *replayAgent) options(value bool) []acp.SessionConfigOption {
	return []acp.SessionConfigOption{acp.BooleanConfigOption("brave", "Brave", value)}
}

func (a *replayAgent) NewSession(ctx context.Context, _ *acp.NewSessionRequest) (*acp.NewSessionResponse, error) {

	session := a.conn.Session("s1")
	if err := session.Update(ctx, &acp.ConfigOptionUpdate{ConfigOptions: a.options(true)}); err != nil {
		return nil, err
	}
	return &acp.NewSessionResponse{SessionID: "s1", ConfigOptions: a.options(false)}, nil
}

func (a *replayAgent) ResumeSession(ctx context.Context, request *acp.ResumeSessionRequest) (*acp.ResumeSessionResponse, error) {
	if a.resumeGate != nil {
		<-a.resumeGate
		ctx = context.WithoutCancel(ctx)
	}
	session := a.conn.Session(request.SessionID)
	for _, update := range []acp.SessionUpdate{
		&acp.AgentMessage{MessageID: "old", Content: acp.PatchValue([]acp.ContentBlock{acp.Text("history")})},
		&acp.ReplayComplete{},
		&acp.IdleStateUpdate{Background: []acp.BackgroundWork{}},
	} {
		if err := session.Update(ctx, update); err != nil {
			return nil, err
		}
	}
	return &acp.ResumeSessionResponse{ConfigOptions: a.options(true)}, nil
}

func (a *replayAgent) ListSessions(context.Context, *acp.ListSessionsRequest) (*acp.ListSessionsResponse, error) {
	return &acp.ListSessionsResponse{Sessions: []acp.SessionInfo{}}, nil
}

func (a *replayAgent) CloseSession(context.Context, *acp.CloseSessionRequest) (*acp.CloseSessionResponse, error) {
	return &acp.CloseSessionResponse{}, nil
}

func (a *replayAgent) Prompt(_ context.Context, call *agent.PromptCall) {
	go func() {
		ctx := context.Background()
		session := call.Session()
		_ = session.Update(ctx, &acp.RunningStateUpdate{})
		if err := call.Insert("u1"); err != nil {
			return
		}
		_ = session.Update(ctx, &acp.AgentMessageChunk{MessageID: "a1", Content: acp.Text("reply")})
		_ = session.Update(ctx, &acp.IdleStateUpdate{StopReason: acp.StopReasonEndTurn})
	}()
}

func (a *replayAgent) Cancel(context.Context, *acp.CancelSessionNotification) {}

func newStoreHarness(t *testing.T, handler *replayAgent) (client.Conn, *state.Store) {
	t.Helper()
	clientTransport, agentTransport := transport.Pipe()
	handler.conn = agent.New(agentTransport,
		&agent.Options{Info: acp.Implementation{Name: "a", Version: "1"}})
	served := make(chan error, 1)
	go func() { served <- handler.conn.ServePrompts(handler) }()
	store := new(state.Store)
	conn := client.New(clientTransport,
		nil, &client.Options{Observer: store, StrictDecoding: true})
	t.Cleanup(func() {
		_ = conn.Close()
		if err := <-served; err != nil {
			t.Errorf("Serve: %v", err)
		}
	})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := conn.Initialize(ctx, &acp.InitializeRequest{Info: acp.Implementation{Name: "c", Version: "1"}}); err != nil {
		t.Fatal(err)
	}
	return conn, store
}

func TestStoreObservesConnection(t *testing.T) {
	t.Parallel()
	client, store := newStoreHarness(t, &replayAgent{})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	session, err := client.NewSession(ctx, &acp.NewSessionRequest{Cwd: "/w"})
	if err != nil {
		t.Fatal(err)
	}

	if value, _ := store.Session(session.SessionID).ConfigOptions[0].BooleanValue(); value {
		t.Fatal("the session/new response did not replace the config options")
	}
	if _, err := client.Prompt(ctx, &acp.PromptRequest{SessionID: session.SessionID, Prompt: []acp.ContentBlock{acp.Text("hi")}}); err != nil {
		t.Fatal(err)
	}
	current, err := store.Wait(ctx, session.SessionID, func(s *state.Session) bool { return s.Completions == 1 })
	if err != nil {
		t.Fatal(err)
	}
	if len(current.AgentMessages["a1"].Content) != 1 {
		t.Fatal("the reply is missing")
	}
	if _, err := client.ResumeSession(ctx, &acp.ResumeSessionRequest{SessionID: session.SessionID, Cwd: "/w", ReplayFrom: &acp.ReplayFromStart{}}); err != nil {
		t.Fatal(err)
	}

	current = store.Session(session.SessionID)
	if current.Replay != state.ReplayComplete || current.AgentMessages["old"] == nil || !current.IsQuiet() {
		t.Fatalf("after resume: replay %v, quiet %v", current.Replay, current.IsQuiet())
	}
	if value, _ := current.ConfigOptions[0].BooleanValue(); !value {
		t.Fatal("the resume response did not replace the config options")
	}
}

func TestStoreSeesAbandonedResume(t *testing.T) {
	t.Parallel()
	agent := &replayAgent{}
	client, store := newStoreHarness(t, agent)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	session, err := client.NewSession(ctx, &acp.NewSessionRequest{Cwd: "/w"})
	if err != nil {
		t.Fatal(err)
	}
	gate := make(chan struct{})
	agent.resumeGate = gate
	resumeCtx, stop := context.WithCancel(ctx)
	stop()
	if _, err := client.ResumeSession(resumeCtx, &acp.ResumeSessionRequest{SessionID: session.SessionID, Cwd: "/w", ReplayFrom: &acp.ReplayFromStart{}}); !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v, want context.Canceled", err)
	}
	close(gate)
	if _, err := store.Wait(ctx, session.SessionID, func(s *state.Session) bool {
		return s.Replay == state.ReplayComplete || s.Replay == state.ReplayTruncated
	}); err != nil {
		t.Fatal(err)
	}
}

func TestStoreConcurrentResumeClosePrompt(t *testing.T) {
	t.Parallel()
	client, store := newStoreHarness(t, &replayAgent{})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	session, err := client.NewSession(ctx, &acp.NewSessionRequest{Cwd: "/w"})
	if err != nil {
		t.Fatal(err)
	}
	sessionID := session.SessionID
	resume := func() error {
		_, err := client.ResumeSession(ctx, &acp.ResumeSessionRequest{SessionID: sessionID, Cwd: "/w", ReplayFrom: &acp.ReplayFromStart{}})
		return err
	}
	stop := make(chan struct{})
	var torn atomic.Bool
	var poller sync.WaitGroup
	poller.Go(func() {
		for {
			select {
			case <-stop:
				return
			default:
			}
			if current := store.Session(sessionID); current.Replay == state.ReplayComplete {
				if value, _ := current.ConfigOptions[0].BooleanValue(); !value {
					torn.Store(true)
				}
			}
		}
	})
	var group sync.WaitGroup
	for range 3 {
		group.Go(func() {
			for range 10 {
				_ = resume()
			}
		})
		group.Go(func() {
			for range 10 {
				_, _ = client.CloseSession(ctx, &acp.CloseSessionRequest{SessionID: sessionID})
			}
		})
		group.Go(func() {
			for range 10 {
				_, _ = client.Prompt(ctx, &acp.PromptRequest{SessionID: sessionID, Prompt: []acp.ContentBlock{acp.Text("hi")}})
			}
		})
	}
	group.Wait()
	close(stop)
	poller.Wait()
	if torn.Load() {
		t.Fatal("a snapshot showed the replay complete with the old config options")
	}
	if err := resume(); err != nil {
		t.Fatal(err)
	}
	current := store.Session(sessionID)
	if value, _ := current.ConfigOptions[0].BooleanValue(); current.Replay != state.ReplayComplete || current.Lifecycle != state.LifecycleOpen || !value {
		t.Fatalf("after the last resume: replay %v, lifecycle %v, brave %v", current.Replay, current.Lifecycle, value)
	}
}

func readMessage(t *testing.T, peer acp.Transport) (jsontext.Value, string) {
	t.Helper()
	message, err := peer.ReadMessage()
	if err != nil {
		t.Fatal(err)
	}
	var envelope struct {
		ID     jsontext.Value `json:"id"`
		Method string         `json:"method"`
	}
	if err := json.Unmarshal(message, &envelope); err != nil {
		t.Fatal(err)
	}
	return envelope.ID, envelope.Method
}

func answer(t *testing.T, peer acp.Transport, method, result string) {
	t.Helper()
	id, got := readMessage(t, peer)
	if got != method {
		t.Fatalf("got %s, want %s", got, method)
	}
	if err := peer.WriteMessage(jsontext.Value(`{"jsonrpc":"2.0","id":` + string(id) + `,"result":` + result + `}`)); err != nil {
		t.Fatal(err)
	}
}

func TestStoreEndsSessionOnInvalidCloseResult(t *testing.T) {
	t.Parallel()
	tests := []struct {
		method string
		want   state.Lifecycle
		call   func(context.Context, client.Conn) error
	}{
		{acp.MethodSessionClose, state.LifecycleClosed, func(ctx context.Context, conn client.Conn) error {
			_, err := conn.CloseSession(ctx, &acp.CloseSessionRequest{SessionID: "s"})
			return err
		}},
		{acp.MethodSessionDelete, state.LifecycleDeleted, func(ctx context.Context, conn client.Conn) error {
			_, err := conn.DeleteSession(ctx, &acp.DeleteSessionRequest{SessionID: "s"})
			return err
		}},
	}
	for _, test := range tests {
		t.Run(test.method, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			clientTransport, agentTransport := transport.Pipe()
			store := new(state.Store)
			conn := client.New(clientTransport, nil, &client.Options{Observer: store})
			t.Cleanup(func() {
				_ = conn.Close()
				_ = agentTransport.Close()
			})
			errs := make(chan error, 1)
			go func() {
				if _, err := conn.Initialize(ctx, &acp.InitializeRequest{Info: acp.Implementation{Name: "c", Version: "1"}}); err != nil {
					errs <- err
					return
				}
				if _, err := conn.NewSession(ctx, &acp.NewSessionRequest{Cwd: "/w"}); err != nil {
					errs <- err
					return
				}
				errs <- test.call(ctx, conn)
			}()
			answer(t, agentTransport, acp.MethodInitialize, `{"protocolVersion":2,"info":{"name":"a","version":"1"},"capabilities":{"session":{"delete":{}}}}`)
			answer(t, agentTransport, acp.MethodSessionNew, `{"sessionId":"s"}`)
			answer(t, agentTransport, test.method, `7`)
			if err := <-errs; !errors.Is(err, acp.ErrInvalidResponse) {
				t.Fatalf("got %v, want ErrInvalidResponse", err)
			}
			if got := store.Session("s").Lifecycle; got != test.want {
				t.Fatalf("lifecycle %v, want %v", got, test.want)
			}
		})
	}
}

var (
	_ client.Observer     = (*state.Store)(nil)
	_ agent.Recorder      = (*state.Store)(nil)
	_ agent.Forgetter     = (*state.Store)(nil)
	_ agent.HistorySource = (*state.Store)(nil)
)
