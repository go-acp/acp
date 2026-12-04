package agent

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-acp/acp"
	"github.com/go-acp/acp/client"
	"github.com/go-acp/acp/transport"
)

type logRecorder struct {
	mutex   sync.Mutex
	entries []string
}

func (l *logRecorder) Enabled(context.Context, slog.Level) bool { return true }

func (l *logRecorder) Handle(_ context.Context, record slog.Record) error {
	if record.Level < slog.LevelError {
		return nil
	}
	parts := []string{record.Message}
	record.Attrs(func(attr slog.Attr) bool {
		parts = append(parts, attr.Key+"="+attr.Value.String())
		return true
	})
	l.mutex.Lock()
	l.entries = append(l.entries, strings.Join(parts, " "))
	l.mutex.Unlock()
	return nil
}

func (l *logRecorder) WithAttrs([]slog.Attr) slog.Handler { return l }

func (l *logRecorder) WithGroup(string) slog.Handler { return l }

func (l *logRecorder) errors() []string {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	return append([]string{}, l.entries...)
}

func (l *logRecorder) has(substring string) bool {
	for _, entry := range l.errors() {
		if strings.Contains(entry, substring) {
			return true
		}
	}
	return false
}

type loopAgent struct {
	conn   Conn
	nextID atomic.Int64
	serve  func(ctx context.Context, session Session) error
}

func (a *loopAgent) NewSession(context.Context, *acp.NewSessionRequest) (*acp.NewSessionResponse, error) {
	return &acp.NewSessionResponse{SessionID: acp.SessionID(fmt.Sprintf("s%d", a.nextID.Add(1)))}, nil
}

func (a *loopAgent) ResumeSession(context.Context, *acp.ResumeSessionRequest) (*acp.ResumeSessionResponse, error) {
	return &acp.ResumeSessionResponse{}, nil
}

func (a *loopAgent) ListSessions(context.Context, *acp.ListSessionsRequest) (*acp.ListSessionsResponse, error) {
	return &acp.ListSessionsResponse{Sessions: []acp.SessionInfo{}}, nil
}

func (a *loopAgent) CloseSession(context.Context, *acp.CloseSessionRequest) (*acp.CloseSessionResponse, error) {
	return &acp.CloseSessionResponse{}, nil
}

func (a *loopAgent) ServeSession(ctx context.Context, session Session) error {
	return a.serve(ctx, session)
}

func (a *loopAgent) documentedLoop(ctx context.Context, session Session) error {
	for {
		prompt, err := session.NextPrompt(ctx)
		if err != nil {
			return err
		}
		messageID := acp.MessageID(fmt.Sprintf("m%d", a.nextID.Add(1)))
		if err := prompt.Insert(ctx, messageID); err != nil {
			continue
		}
		_ = session.RunTurn(ctx, func(context.Context) (acp.StopReason, error) {
			return acp.StopReasonEndTurn, nil
		})
	}
}

type keyedLoopAgent struct {
	*loopAgent
	lookup func(key acp.IdempotencyKey) (acp.MessageID, bool, error)
}

func (a *keyedLoopAgent) LookupPromptKey(_ context.Context, _ acp.SessionID, key acp.IdempotencyKey) (acp.MessageID, bool, error) {
	return a.lookup(key)
}

type loopHarness struct {
	agent    *loopAgent
	client   client.Conn
	recorder *recorder
	logs     *logRecorder
}

func newLoopHarness(t *testing.T, agent *loopAgent, lookup func(acp.IdempotencyKey) (acp.MessageID, bool, error), grace time.Duration) *loopHarness {
	t.Helper()
	clientTransport, agentTransport := newPipeTransports()
	logs := &logRecorder{}
	agent.conn = New(transport.NewStream(agentTransport, nil), &Options{
		Info:                 acp.Implementation{Name: "a", Version: "1"},
		StrictDecoding:       true,
		Logger:               slog.New(logs),
		CommittedPromptGrace: grace,
	})
	var server SessionServer = agent
	if lookup != nil {
		server = &keyedLoopAgent{loopAgent: agent, lookup: lookup}
	}
	served := make(chan error, 1)
	go func() { served <- agent.conn.Serve(server) }()
	recorder := newRecorder()
	clientConn := client.New(transport.NewStream(clientTransport, nil), recorder, &client.Options{StrictDecoding: true})
	t.Cleanup(func() {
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
	if _, err := clientConn.Initialize(testContext(t), &acp.InitializeRequest{Info: acp.Implementation{Name: "c", Version: "1"}}); err != nil {
		t.Fatal(err)
	}
	return &loopHarness{agent: agent, client: clientConn, recorder: recorder, logs: logs}
}

func (h *loopHarness) newSession(t *testing.T) acp.SessionID {
	t.Helper()
	response, err := h.client.NewSession(testContext(t), &acp.NewSessionRequest{Cwd: "/w"})
	if err != nil {
		t.Fatal(err)
	}
	return response.SessionID
}

func (h *loopHarness) prompt(ctx context.Context, request *acp.PromptRequest) <-chan promptResult {
	result := make(chan promptResult, 1)
	go func() {
		response, err := h.client.Prompt(ctx, request)
		result <- promptResult{response: response, err: err}
	}()
	return result
}

type promptResult struct {
	response *acp.PromptResponse
	err      error
}

func keyedPrompt(sessionID acp.SessionID, text string, key acp.IdempotencyKey) *acp.PromptRequest {
	request := textPrompt(sessionID, text)
	request.IdempotencyKey = key
	return request
}

func awaitResult(t *testing.T, result <-chan promptResult) promptResult {
	t.Helper()
	select {
	case got := <-result:
		return got
	case <-time.After(testTimeout):
		t.Fatal("the prompt got no answer")
		return promptResult{}
	}
}

func TestLoopEndAnswersPrompts(t *testing.T) {
	t.Parallel()
	for _, returned := range []error{nil, errors.New("the loop failed")} {
		t.Run(fmt.Sprint(returned), func(t *testing.T) {
			t.Parallel()
			taken := make(chan struct{})
			release := make(chan struct{})
			var loops atomic.Int64
			agent := &loopAgent{}
			agent.serve = func(ctx context.Context, session Session) error {
				if loops.Add(1) > 1 {
					return agent.documentedLoop(ctx, session)
				}
				if _, err := session.NextPrompt(ctx); err != nil {
					return err
				}
				close(taken)
				<-release
				return returned
			}
			h := newLoopHarness(t, agent, nil, 0)
			sessionID := h.newSession(t)
			ctx := testContext(t)
			first := h.prompt(ctx, textPrompt(sessionID, "one"))
			<-taken
			second := h.prompt(ctx, textPrompt(sessionID, "two"))
			waitUntil(t, func() bool { return internals(agent.conn).queue.Len(sessionID) == 1 })
			close(release)
			for _, result := range []<-chan promptResult{first, second} {
				if got := awaitResult(t, result); !errors.Is(got.err, acp.ErrorCodeInternalError) {
					t.Fatalf("a queued prompt got %v, want -32603", got.err)
				}
			}
			if _, err := h.client.Prompt(ctx, textPrompt(sessionID, "later")); !errors.Is(err, acp.ErrorCodeInternalError) {
				t.Fatalf("a later prompt got %v, want -32603", err)
			}
			if !h.logs.has("ServeSession returned while the session is active") {
				t.Fatalf("no error log; got %q", h.logs.errors())
			}
			if strings.Contains(describe(h.recorder.snapshot()), "idle(error)") {
				t.Fatal("an idle loop got an idle(error) update")
			}
			if _, err := h.client.CloseSession(ctx, &acp.CloseSessionRequest{SessionID: sessionID}); err != nil {
				t.Fatal(err)
			}
			if _, err := h.client.ResumeSession(ctx, &acp.ResumeSessionRequest{SessionID: sessionID, Cwd: "/w"}); err != nil {
				t.Fatal(err)
			}
			response, err := h.client.Prompt(ctx, textPrompt(sessionID, "again"))
			if err != nil || response.MessageID == "" {
				t.Fatalf("a prompt after resume got %v, %v", response, err)
			}
		})
	}
}

func TestLoopEndReportsIdleOnce(t *testing.T) {
	t.Parallel()
	agent := &loopAgent{}
	agent.serve = func(ctx context.Context, session Session) error {
		return session.Update(ctx, &acp.RunningStateUpdate{})
	}
	h := newLoopHarness(t, agent, nil, 0)
	sessionID := h.newSession(t)
	ctx := testContext(t)
	h.recorder.waitFor(t, func(updates []acp.SessionUpdate) bool { return countIdle(updates) == 1 })
	if _, err := h.client.CloseSession(ctx, &acp.CloseSessionRequest{SessionID: sessionID}); err != nil {
		t.Fatal(err)
	}
	updates := h.recorder.snapshot()
	if got := describe(updates); got != "running idle(error)" {
		t.Fatalf("got %s, want running idle(error)", got)
	}
	idle := updates[1].(*acp.IdleStateUpdate)
	if idle.Error == nil || idle.Error.Code != acp.ErrorCodeInternalError {
		t.Fatalf("the idle update has error %+v, want -32603", idle.Error)
	}
}

func TestLoopEndKeepsRecordedKey(t *testing.T) {
	t.Parallel()
	agent := &loopAgent{}
	agent.serve = func(ctx context.Context, session Session) error {
		prompt, err := session.NextPrompt(ctx)
		if err != nil {
			return err
		}
		return prompt.Insert(ctx, "m_first")
	}
	h := newLoopHarness(t, agent, nil, 0)
	sessionID := h.newSession(t)
	ctx := testContext(t)
	response, err := h.client.Prompt(ctx, keyedPrompt(sessionID, "one", "k1"))
	if err != nil || response.MessageID != "m_first" {
		t.Fatalf("got %v, %v", response, err)
	}
	waitUntil(t, func() bool { return h.logs.has("ServeSession returned") })
	response, err = h.client.Prompt(ctx, keyedPrompt(sessionID, "one", "k1"))
	if err != nil || response.MessageID != "m_first" {
		t.Fatalf("a retry with a recorded key got %v, %v, want m_first", response, err)
	}
	if _, err := h.client.Prompt(ctx, keyedPrompt(sessionID, "two", "k2")); !errors.Is(err, acp.ErrorCodeInternalError) {
		t.Fatalf("a new key got %v, want -32603", err)
	}
}

func TestLoopEndLeavesSiblingsServing(t *testing.T) {
	t.Parallel()
	agent := &loopAgent{}
	agent.serve = func(ctx context.Context, session Session) error {
		if session.ID() == "s1" {
			return nil
		}
		return agent.documentedLoop(ctx, session)
	}
	h := newLoopHarness(t, agent, nil, 0)
	failed := h.newSession(t)
	sibling := h.newSession(t)
	ctx := testContext(t)
	waitUntil(t, func() bool { return h.logs.has("session=" + string(failed)) })
	if _, err := h.client.Prompt(ctx, textPrompt(failed, "x")); !errors.Is(err, acp.ErrorCodeInternalError) {
		t.Fatalf("the failed session got %v, want -32603", err)
	}
	for range 3 {
		if _, err := h.client.Prompt(ctx, textPrompt(sibling, "y")); err != nil {
			t.Fatalf("the sibling session got %v", err)
		}
	}
	if h.logs.has("session=" + string(sibling)) {
		t.Fatalf("the sibling session was logged as failed: %q", h.logs.errors())
	}
}

func TestNormalCloseIsNotLoopEnd(t *testing.T) {
	t.Parallel()
	agent := &loopAgent{}
	agent.serve = agent.documentedLoop
	h := newLoopHarness(t, agent, nil, 0)
	ctx := testContext(t)
	for range 1000 {
		sessionID := h.newSession(t)
		if _, err := h.client.CloseSession(ctx, &acp.CloseSessionRequest{SessionID: sessionID}); err != nil {
			t.Fatal(err)
		}
	}
	if entries := h.logs.errors(); len(entries) > 0 {
		t.Fatalf("a normal close took the failure path: %q", entries)
	}
}

type settlementCase struct {
	name   string
	lookup bool
	found  bool
	grace  time.Duration
	finish func(t *testing.T, h *loopHarness, prompt *QueuedPrompt, result <-chan promptResult, missCode acp.ErrorCode)
}

func TestCommittedPromptSettlement(t *testing.T) {
	t.Parallel()
	cases := []settlementCase{
		{name: "lookup found", lookup: true, found: true, finish: func(t *testing.T, h *loopHarness, _ *QueuedPrompt, result <-chan promptResult, _ acp.ErrorCode) {
			got := awaitResult(t, result)
			if got.err != nil || got.response.MessageID != "stored" {
				t.Fatalf("got %v, %v, want messageId stored", got.response, got.err)
			}
			h.recorder.waitFor(t, func(updates []acp.SessionUpdate) bool {
				return strings.Contains(describe(updates), "user_message(stored)")
			})
		}},
		{name: "lookup miss", lookup: true, finish: func(t *testing.T, h *loopHarness, _ *QueuedPrompt, result <-chan promptResult, missCode acp.ErrorCode) {
			if got := awaitResult(t, result); !errors.Is(got.err, missCode) {
				t.Fatalf("got %v, want %d", got.err, missCode)
			}
		}},
		{name: "late insert", finish: func(t *testing.T, h *loopHarness, prompt *QueuedPrompt, result <-chan promptResult, _ acp.ErrorCode) {
			waitUntil(t, func() bool {
				prompt.queue.mutex.Lock()
				defer prompt.queue.mutex.Unlock()
				return prompt.settling
			})
			if err := prompt.Insert(testContext(t), "late"); err != nil {
				t.Fatal(err)
			}
			got := awaitResult(t, result)
			if got.err != nil || got.response.MessageID != "late" {
				t.Fatalf("got %v, %v, want messageId late", got.response, got.err)
			}
			if h.logs.has("ending the connection") {
				t.Fatal("the connection ended although the Agent inserted the prompt")
			}
		}},
		{name: "grace expires", grace: 300 * time.Millisecond, finish: func(t *testing.T, h *loopHarness, _ *QueuedPrompt, result <-chan promptResult, _ acp.ErrorCode) {
			if got := awaitResult(t, result); got.err == nil {
				t.Fatalf("got messageId %q, want no answer", got.response.MessageID)
			}
			select {
			case <-h.agent.conn.Done():
			case <-time.After(testTimeout):
				t.Fatal("the connection did not end")
			}
			if !h.logs.has("idempotencyKey=k1") {
				t.Fatalf("no error log with the key: %q", h.logs.errors())
			}
		}},
	}
	paths := []struct {
		name     string
		close    bool
		missCode acp.ErrorCode
	}{
		{"loop end", false, acp.ErrorCodeInternalError},
		{"close", true, acp.ErrorCodeRequestCancelled},
	}
	for _, path := range paths {
		for _, test := range cases {
			t.Run(path.name+"/"+test.name, func(t *testing.T) {
				t.Parallel()
				runSettlement(t, test, path.close, path.missCode)
			})
		}
	}
}

func runSettlement(t *testing.T, test settlementCase, closePath bool, missCode acp.ErrorCode) {
	committed := make(chan *QueuedPrompt, 1)
	proceed := make(chan struct{})
	agent := &loopAgent{}
	agent.serve = func(ctx context.Context, session Session) error {
		prompt, err := session.NextPrompt(ctx)
		if err != nil {
			return err
		}
		if err := prompt.Commit(); err != nil {
			return err
		}
		committed <- prompt
		<-proceed
		if closePath {
			<-ctx.Done()
		}
		return nil
	}
	var armed atomic.Bool
	var lookup func(acp.IdempotencyKey) (acp.MessageID, bool, error)
	if test.lookup {
		lookup = func(acp.IdempotencyKey) (acp.MessageID, bool, error) {
			return "stored", armed.Load() && test.found, nil
		}
	}
	h := newLoopHarness(t, agent, lookup, test.grace)
	sessionID := h.newSession(t)
	ctx := testContext(t)
	result := h.prompt(ctx, keyedPrompt(sessionID, "x", "k1"))
	prompt := <-committed
	armed.Store(true)
	close(proceed)
	if closePath {
		if _, err := h.client.CloseSession(ctx, &acp.CloseSessionRequest{SessionID: sessionID}); err != nil {
			t.Fatal(err)
		}
		if h.logs.has("ServeSession returned") {
			t.Fatalf("a normal close took the failure path: %q", h.logs.errors())
		}
	}
	test.finish(t, h, prompt, result, missCode)
}
