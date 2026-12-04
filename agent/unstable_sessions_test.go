package agent

import (
	"bufio"
	"context"
	"encoding/json/jsontext"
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

// Tests of the unstable session methods: session/set_title,
// session/status, session/options, session/archive, session/unarchive and
// session/fork.

// unstableAgent is a specAgentSessions that implements the optional
// interfaces of the unstable session methods. Hooks replace the default
// answers.
type unstableAgent struct {
	*specAgentSessions

	setTitle func(ctx context.Context, request *acp.SetSessionTitleRequest) (*acp.SetSessionTitleResponse, error)
	status   func(ctx context.Context, request *acp.SessionStatusRequest) (*acp.SessionStatusResponse, error)
	options  func(ctx context.Context, request *acp.SessionOptionsRequest) (*acp.SessionOptionsResponse, error)
	archive  func(ctx context.Context, request *acp.ArchiveSessionRequest) (*acp.ArchiveSessionResponse, error)
	fork     func(ctx context.Context, request *acp.ForkSessionRequest) (*acp.ForkSessionResponse, error)
	// archived are the sessions that exist and are archived. Sessions that
	// are not in it and are not "unknown" exist and are not archived.
	archived map[acp.SessionID]bool
}

func (a *unstableAgent) SetSessionTitle(ctx context.Context, request *acp.SetSessionTitleRequest) (*acp.SetSessionTitleResponse, error) {
	a.record(acp.MethodSessionSetTitle, request.SessionID)
	if a.setTitle != nil {
		return a.setTitle(ctx, request)
	}
	return &acp.SetSessionTitleResponse{Title: request.Title}, nil
}

func (a *unstableAgent) SessionStatus(ctx context.Context, request *acp.SessionStatusRequest) (*acp.SessionStatusResponse, error) {
	a.record(acp.MethodSessionStatus, request.SessionID)
	if a.status != nil {
		return a.status(ctx, request)
	}
	return &acp.SessionStatusResponse{Status: acp.SessionStatusSaved}, nil
}

func (a *unstableAgent) SessionOptions(ctx context.Context, request *acp.SessionOptionsRequest) (*acp.SessionOptionsResponse, error) {
	a.record(acp.MethodSessionOptions, request.SessionID)
	if a.options != nil {
		return a.options(ctx, request)
	}
	return nil, nil
}

func (a *unstableAgent) ArchiveSession(ctx context.Context, request *acp.ArchiveSessionRequest) (*acp.ArchiveSessionResponse, error) {
	a.record(acp.MethodSessionArchive, request.SessionID)
	if a.archive != nil {
		if response, err := a.archive(ctx, request); response != nil || err != nil {
			return response, err
		}
	}
	return nil, a.setArchived(request.SessionID, true)
}

func (a *unstableAgent) UnarchiveSession(_ context.Context, request *acp.UnarchiveSessionRequest) (*acp.UnarchiveSessionResponse, error) {
	a.record(acp.MethodSessionUnarchive, request.SessionID)
	return nil, a.setArchived(request.SessionID, false)
}

func (a *unstableAgent) setArchived(sessionID acp.SessionID, archived bool) error {
	if sessionID == "unknown" {
		return acp.SessionNotFoundError(sessionID)
	}
	a.mutex.Lock()
	defer a.mutex.Unlock()
	if a.archived == nil {
		a.archived = map[acp.SessionID]bool{}
	}
	a.archived[sessionID] = archived
	return nil
}

func (a *unstableAgent) isArchived(sessionID acp.SessionID) bool {
	a.mutex.Lock()
	defer a.mutex.Unlock()
	return a.archived[sessionID]
}

func (a *unstableAgent) ForkSession(ctx context.Context, request *acp.ForkSessionRequest) (*acp.ForkSessionResponse, error) {
	a.record(acp.MethodSessionFork, request.SessionID)
	if a.fork != nil {
		return a.fork(ctx, request)
	}
	if request.SessionID == "unknown" {
		return nil, acp.SessionNotFoundError(request.SessionID)
	}
	return &acp.ForkSessionResponse{SessionID: request.SessionID + "_fork"}, nil
}

// allUnstableCapabilities advertises every unstable session method that
// unstableAgent implements.
func allUnstableCapabilities() *acp.SessionCapabilities {
	return &acp.SessionCapabilities{
		Title:   &acp.SessionTitleCapabilities{},
		Status:  &acp.SessionStatusCapabilities{},
		Options: &acp.SessionOptionsCapabilities{},
		Archive: &acp.SessionArchiveCapabilities{},
		Fork:    &acp.SessionForkCapabilities{},
	}
}

// newUnstableHarness serves an unstableAgent over transport.Pipe with the
// session capabilities, and returns an initialized client.Conn for it.
func newUnstableHarness(t *testing.T, capabilities *acp.SessionCapabilities) (*unstableAgent, client.Conn, *recorder) {
	t.Helper()
	agent := &unstableAgent{specAgentSessions: &specAgentSessions{}}
	clientTransport, agentTransport := transport.Pipe()
	options := &Options{Info: acp.Implementation{Name: "a", Version: "1"}, StrictDecoding: true}
	options.Capabilities.Session = capabilities
	conn := New(agentTransport, options)
	agent.conn = conn
	served := make(chan error, 1)
	go func() { served <- conn.ServePrompts(agent) }()
	recorder := newRecorder()
	clientConn := client.New(clientTransport, recorder, &client.Options{StrictDecoding: true})
	t.Cleanup(func() {
		_ = clientConn.Close()
		if err := <-served; err != nil {
			t.Errorf("Serve: %v", err)
		}
	})
	if _, err := clientConn.Initialize(testContext(t), &acp.InitializeRequest{Info: acp.Implementation{Name: "c", Version: "1"}}); err != nil {
		t.Fatal(err)
	}
	return agent, clientConn, recorder
}

// Serve fails when an unstable session capability is advertised and the
// Agent does not implement its optional interface.
func TestUnstableCapabilityNeedsInterface(t *testing.T) {
	t.Parallel()
	tests := []struct {
		capabilities *acp.SessionCapabilities
		iface        string
	}{
		{&acp.SessionCapabilities{Title: &acp.SessionTitleCapabilities{}}, "SessionTitleSetter"},
		{&acp.SessionCapabilities{Status: &acp.SessionStatusCapabilities{}}, "SessionStatusReporter"},
		{&acp.SessionCapabilities{Options: &acp.SessionOptionsCapabilities{}}, "SessionOptionsResolver"},
		{&acp.SessionCapabilities{Archive: &acp.SessionArchiveCapabilities{}}, "SessionArchiver"},
		{&acp.SessionCapabilities{Fork: &acp.SessionForkCapabilities{}}, "SessionForker"},
	}
	for _, test := range tests {
		options := &Options{Info: acp.Implementation{Name: "a", Version: "1"}}
		options.Capabilities.Session = test.capabilities
		_, agentTransport := transport.Pipe()
		conn := New(agentTransport, options)
		err := conn.ServePrompts(&specAgentSessions{})
		if err == nil || !strings.Contains(err.Error(), test.iface) {
			t.Errorf("Serve without %s: got %v", test.iface, err)
		}
		_ = conn.Close()
	}
}

// Without an advertised capability, the Agent answers the unstable
// session methods with -32601, also when it implements their interfaces.
func TestUnstableMethodsNeedCapability(t *testing.T) {
	t.Parallel()
	agent := &unstableAgent{specAgentSessions: &specAgentSessions{}}
	raw := newUnstableRawClient(t, agent, &acp.SessionCapabilities{})
	requests := []string{
		`"method":"session/set_title","params":{"sessionId":"s","title":"t"}`,
		`"method":"session/status","params":{"sessionId":"s"}`,
		`"method":"session/options","params":{"cwd":"/w"}`,
		`"method":"session/archive","params":{"sessionId":"s"}`,
		`"method":"session/unarchive","params":{"sessionId":"s"}`,
		`"method":"session/fork","params":{"sessionId":"s","cwd":"/w"}`,
	}
	for index, request := range requests {
		id := strings.Repeat("9", index+1)
		got := raw.roundTrip(`{"jsonrpc":"2.0","id":` + id + `,` + request + `}`)
		if !strings.Contains(got, `"id":`+id+`,"error":{"code":-32601`) {
			t.Errorf("%s\ngot: %s\nwant -32601", request, got)
		}
	}
	agent.mutex.Lock()
	defer agent.mutex.Unlock()
	if len(agent.calls) != 0 {
		t.Errorf("handlers ran without a capability: %v", agent.calls)
	}
}

// newUnstableRawClient serves an unstableAgent with the session
// capabilities, and returns an initialized raw Client for it.
func newUnstableRawClient(t *testing.T, agent *unstableAgent, capabilities *acp.SessionCapabilities) *rawClient {
	t.Helper()
	clientTransport, agentTransport := newPipeTransports()
	options := &Options{Info: acp.Implementation{Name: "a", Version: "1"}}
	options.Capabilities.Session = capabilities
	agent.conn = New(transport.NewStream(agentTransport, nil), options)
	served := make(chan error, 1)
	go func() { served <- agent.conn.ServePrompts(agent) }()
	t.Cleanup(func() {
		_ = clientTransport.Close()
		if err := <-served; err != nil {
			t.Errorf("Serve: %v", err)
		}
	})
	scanner := bufio.NewScanner(clientTransport)
	scanner.Buffer(nil, 1<<20)
	raw := &rawClient{t: t, writer: clientTransport, scanner: scanner}
	if got := raw.roundTrip(initializeV2); !strings.Contains(got, `"result"`) {
		t.Fatalf("initialize: %s", got)
	}
	return raw
}

// The Client does not send an unstable session method without its
// capability: it returns acp.ErrNotSupported.
func TestUnstableClientNeedsCapability(t *testing.T) {
	t.Parallel()
	agent, clientConn, _ := newUnstableHarness(t, &acp.SessionCapabilities{})
	ctx := testContext(t)
	if _, err := clientConn.SetSessionTitle(ctx, &acp.SetSessionTitleRequest{SessionID: "s", Title: "t"}); !errors.Is(err, acp.ErrNotSupported) {
		t.Errorf("SetSessionTitle: got %v, want ErrNotSupported", err)
	}
	if _, err := clientConn.SessionStatus(ctx, &acp.SessionStatusRequest{SessionID: "s"}); !errors.Is(err, acp.ErrNotSupported) {
		t.Errorf("SessionStatus: got %v, want ErrNotSupported", err)
	}
	if _, err := clientConn.SessionOptions(ctx, &acp.SessionOptionsRequest{Cwd: "/w"}); !errors.Is(err, acp.ErrNotSupported) {
		t.Errorf("SessionOptions: got %v, want ErrNotSupported", err)
	}
	entries := []acp.InitialSessionConfigOption{modelEntry("m")}
	if _, err := clientConn.NewSession(ctx, &acp.NewSessionRequest{Cwd: "/w", ConfigOptions: entries}); !errors.Is(err, acp.ErrNotSupported) {
		t.Errorf("NewSession with configOptions: got %v, want ErrNotSupported", err)
	}
	if _, err := clientConn.ResumeSession(ctx, &acp.ResumeSessionRequest{SessionID: "s", Cwd: "/w", ConfigOptions: entries}); !errors.Is(err, acp.ErrNotSupported) {
		t.Errorf("ResumeSession with configOptions: got %v, want ErrNotSupported", err)
	}
	if _, err := clientConn.ArchiveSession(ctx, &acp.ArchiveSessionRequest{SessionID: "s"}); !errors.Is(err, acp.ErrNotSupported) {
		t.Errorf("ArchiveSession: got %v, want ErrNotSupported", err)
	}
	if _, err := clientConn.UnarchiveSession(ctx, &acp.UnarchiveSessionRequest{SessionID: "s"}); !errors.Is(err, acp.ErrNotSupported) {
		t.Errorf("UnarchiveSession: got %v, want ErrNotSupported", err)
	}
	if _, err := clientConn.ListSessions(ctx, &acp.ListSessionsRequest{Archived: acp.SessionArchiveFilterOnly}); !errors.Is(err, acp.ErrNotSupported) {
		t.Errorf("ListSessions with archived: got %v, want ErrNotSupported", err)
	}
	if _, err := clientConn.ForkSession(ctx, &acp.ForkSessionRequest{SessionID: "s", Cwd: "/w"}); !errors.Is(err, acp.ErrNotSupported) {
		t.Errorf("ForkSession: got %v, want ErrNotSupported", err)
	}
	agent.mutex.Lock()
	defer agent.mutex.Unlock()
	if len(agent.calls) != 0 {
		t.Errorf("requests reached the Agent: %v", agent.calls)
	}
}

// session/set_title runs for a session that is not active on the
// connection, and the Client gets the title that the Agent stored.
func TestSetSessionTitle(t *testing.T) {
	t.Parallel()
	agent, clientConn, _ := newUnstableHarness(t, allUnstableCapabilities())
	agent.setTitle = func(_ context.Context, request *acp.SetSessionTitleRequest) (*acp.SetSessionTitleResponse, error) {
		if request.SessionID == "unknown" {
			return nil, acp.SessionNotFoundError(request.SessionID)
		}
		return &acp.SetSessionTitleResponse{Title: strings.TrimSpace(request.Title)}, nil
	}
	ctx := testContext(t)
	response, err := clientConn.SetSessionTitle(ctx, &acp.SetSessionTitleRequest{SessionID: "stored", Title: "  Fix the build  "})
	if err != nil {
		t.Fatal(err)
	}
	if response.Title != "Fix the build" {
		t.Errorf("title: got %q, want the stored title", response.Title)
	}
	if _, err := clientConn.SetSessionTitle(ctx, &acp.SetSessionTitleRequest{SessionID: "unknown", Title: "t"}); !errors.Is(err, acp.ErrorCodeResourceNotFound) {
		t.Errorf("unknown session: got %v, want -32002", err)
	}
	if _, err := clientConn.SetSessionTitle(ctx, &acp.SetSessionTitleRequest{SessionID: "stored", Title: ""}); !errors.Is(err, acp.ErrorCodeInvalidParams) {
		t.Errorf("empty title: got %v, want -32602", err)
	}
	newRootWithChild(t, agent.specAgentSessions, clientConn, "child", nil)
	if _, err := clientConn.SetSessionTitle(ctx, &acp.SetSessionTitleRequest{SessionID: "child", Title: "t"}); !errors.Is(err, acp.ErrorCodeInvalidParams) {
		t.Errorf("child session: got %v, want -32602", err)
	}
	if agent.called(acp.MethodSessionSetTitle, "child") {
		t.Error("SetSessionTitle ran for a child session")
	}
}

// A handler that returns no title is an internal error, not an answer
// without the required title.
func TestSetSessionTitleNeedsTitle(t *testing.T) {
	t.Parallel()
	agent, clientConn, _ := newUnstableHarness(t, allUnstableCapabilities())
	agent.setTitle = func(context.Context, *acp.SetSessionTitleRequest) (*acp.SetSessionTitleResponse, error) {
		return &acp.SetSessionTitleResponse{}, nil
	}
	if _, err := clientConn.SetSessionTitle(testContext(t), &acp.SetSessionTitleRequest{SessionID: "s", Title: "t"}); !errors.Is(err, acp.ErrorCodeInternalError) {
		t.Errorf("got %v, want -32603", err)
	}
}

// session/status reports a session that is not active on the connection,
// with its foreground state, and does not make it active. An unknown
// session gets -32002 with the sessionId in data.
func TestSessionStatus(t *testing.T) {
	t.Parallel()
	agent, clientConn, _ := newUnstableHarness(t, allUnstableCapabilities())
	agent.status = func(_ context.Context, request *acp.SessionStatusRequest) (*acp.SessionStatusResponse, error) {
		switch request.SessionID {
		case "elsewhere":
			return &acp.SessionStatusResponse{Status: acp.SessionStatusOpen, State: &acp.RequiresActionStateUpdate{}}, nil
		case "stored":
			return &acp.SessionStatusResponse{Status: acp.SessionStatusSaved}, nil
		}
		return nil, acp.SessionNotFoundError(request.SessionID)
	}
	ctx := testContext(t)
	response, err := clientConn.SessionStatus(ctx, &acp.SessionStatusRequest{SessionID: "elsewhere"})
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := response.State.(*acp.RequiresActionStateUpdate); response.Status != acp.SessionStatusOpen || !ok {
		t.Errorf("open session: got %+v", response)
	}
	response, err = clientConn.SessionStatus(ctx, &acp.SessionStatusRequest{SessionID: "stored"})
	if err != nil {
		t.Fatal(err)
	}
	if response.Status != acp.SessionStatusSaved || response.State != nil {
		t.Errorf("saved session: got %+v", response)
	}
	// Status does not attach the connection: a prompt still gets -32002.
	if _, err := clientConn.Prompt(ctx, textPrompt("elsewhere", "hi")); !errors.Is(err, acp.ErrorCodeResourceNotFound) {
		t.Errorf("prompt after session/status: got %v, want -32002", err)
	}
	_, err = clientConn.SessionStatus(ctx, &acp.SessionStatusRequest{SessionID: "unknown"})
	var rpcErr *acp.Error
	if !errors.As(err, &rpcErr) || rpcErr.Code != acp.ErrorCodeResourceNotFound || !strings.Contains(string(rpcErr.Data), `"sessionId":"unknown"`) {
		t.Errorf("unknown session: got %v, want -32002 with the sessionId", err)
	}
	newRootWithChild(t, agent.specAgentSessions, clientConn, "child", nil)
	if _, err := clientConn.SessionStatus(ctx, &acp.SessionStatusRequest{SessionID: "child"}); !errors.Is(err, acp.ErrorCodeInvalidParams) {
		t.Errorf("child session: got %v, want -32602", err)
	}
	if agent.called(acp.MethodSessionStatus, "child") {
		t.Error("SessionStatus ran for a child session")
	}
}

// A handler that returns no status is an internal error.
func TestSessionStatusNeedsStatus(t *testing.T) {
	t.Parallel()
	agent, clientConn, _ := newUnstableHarness(t, allUnstableCapabilities())
	agent.status = func(context.Context, *acp.SessionStatusRequest) (*acp.SessionStatusResponse, error) {
		return nil, nil
	}
	if _, err := clientConn.SessionStatus(testContext(t), &acp.SessionStatusRequest{SessionID: "s"}); !errors.Is(err, acp.ErrorCodeInternalError) {
		t.Errorf("got %v, want -32603", err)
	}
}

// modelEntry returns an initial value for the config option "model".
func modelEntry(value acp.SessionConfigValueID) acp.InitialSessionConfigOption {
	return acp.InitialSessionConfigOption{Type: acp.SessionConfigValueTypeID, ConfigID: "model", Value: jsontext.Value(`"` + string(value) + `"`)}
}

// session/options returns the options for a new session, or for a stored
// session, without creating or resuming one. The SDK checks the paths and
// rejects a child session.
func TestSessionOptions(t *testing.T) {
	t.Parallel()
	agent, clientConn, _ := newUnstableHarness(t, allUnstableCapabilities())
	agent.options = func(_ context.Context, request *acp.SessionOptionsRequest) (*acp.SessionOptionsResponse, error) {
		switch request.SessionID {
		case "":
			return &acp.SessionOptionsResponse{ConfigOptions: []acp.SessionConfigOption{acp.SelectConfigOption("model", "Model", "m1", acp.SessionConfigSelectOption{Value: "m1", Name: "M1"})}}, nil
		case "stored":
			return &acp.SessionOptionsResponse{}, nil
		}
		return nil, acp.SessionNotFoundError(request.SessionID)
	}
	ctx := testContext(t)
	response, err := clientConn.SessionOptions(ctx, &acp.SessionOptionsRequest{Cwd: "/w"})
	if err != nil {
		t.Fatal(err)
	}
	if len(response.ConfigOptions) != 1 || response.ConfigOptions[0].ConfigID != "model" {
		t.Errorf("new session options: got %+v", response.ConfigOptions)
	}
	if _, err := clientConn.SessionOptions(ctx, &acp.SessionOptionsRequest{Cwd: "/w", SessionID: "stored"}); err != nil {
		t.Errorf("stored session: %v", err)
	}
	if _, err := clientConn.SessionOptions(ctx, &acp.SessionOptionsRequest{Cwd: "/w", SessionID: "unknown"}); !errors.Is(err, acp.ErrorCodeResourceNotFound) {
		t.Errorf("unknown session: got %v, want -32002", err)
	}
	if _, err := clientConn.SessionOptions(ctx, &acp.SessionOptionsRequest{Cwd: "relative"}); !errors.Is(err, acp.ErrorCodeInvalidParams) {
		t.Errorf("relative cwd: got %v, want -32602", err)
	}
	// Nothing became active: a prompt for the stored session gets -32002.
	if _, err := clientConn.Prompt(ctx, textPrompt("stored", "hi")); !errors.Is(err, acp.ErrorCodeResourceNotFound) {
		t.Errorf("prompt after session/options: got %v, want -32002", err)
	}
	newRootWithChild(t, agent.specAgentSessions, clientConn, "child", nil)
	if _, err := clientConn.SessionOptions(ctx, &acp.SessionOptionsRequest{Cwd: "/w", SessionID: "child"}); !errors.Is(err, acp.ErrorCodeInvalidParams) {
		t.Errorf("child session: got %v, want -32602", err)
	}
	if agent.called(acp.MethodSessionOptions, "child") {
		t.Error("SessionOptions ran for a child session")
	}
}

// A nil response from SessionOptions is an empty result: no options.
func TestSessionOptionsNilResponse(t *testing.T) {
	t.Parallel()
	_, clientConn, _ := newUnstableHarness(t, allUnstableCapabilities())
	response, err := clientConn.SessionOptions(testContext(t), &acp.SessionOptionsRequest{Cwd: "/w"})
	if err != nil || len(response.ConfigOptions) != 0 {
		t.Fatalf("got %+v, %v", response, err)
	}
}

// With session.options, session/new and session/resume take
// configOptions, and a configId that occurs twice gets -32602. Without
// it, the Agent rejects configOptions with -32602.
func TestInitialConfigOptions(t *testing.T) {
	t.Parallel()
	agent, clientConn, _ := newUnstableHarness(t, allUnstableCapabilities())
	ctx := testContext(t)
	once := []acp.InitialSessionConfigOption{modelEntry("m1")}
	twice := []acp.InitialSessionConfigOption{modelEntry("m1"), modelEntry("m2")}
	if _, err := clientConn.NewSession(ctx, &acp.NewSessionRequest{Cwd: "/w", ConfigOptions: once}); err != nil {
		t.Errorf("configOptions on session/new: %v", err)
	}
	if _, err := clientConn.NewSession(ctx, &acp.NewSessionRequest{Cwd: "/w", ConfigOptions: twice}); !errors.Is(err, acp.ErrorCodeInvalidParams) {
		t.Errorf("duplicate configId on session/new: got %v, want -32602", err)
	}
	if _, err := clientConn.ResumeSession(ctx, &acp.ResumeSessionRequest{SessionID: "stored", Cwd: "/w", ConfigOptions: twice}); !errors.Is(err, acp.ErrorCodeInvalidParams) {
		t.Errorf("duplicate configId on session/resume: got %v, want -32602", err)
	}
	if agent.called(acp.MethodSessionResume, "stored") {
		t.Error("ResumeSession ran with a duplicate configId")
	}

	raw := newUnstableRawClient(t, &unstableAgent{specAgentSessions: &specAgentSessions{}}, &acp.SessionCapabilities{})
	// An Agent without session.options ignores the field, as for
	// additionalDirectories.
	got := raw.roundTrip(`{"jsonrpc":"2.0","id":1,"method":"session/new","params":{"cwd":"/w","configOptions":[{"type":"id","configId":"model","value":"m1"},{"type":"id","configId":"model","value":"m2"}]}}`)
	if !strings.Contains(got, `"sessionId"`) {
		t.Errorf("configOptions without session.options: got %s, want a session", got)
	}
	got = raw.roundTrip(`{"jsonrpc":"2.0","id":2,"method":"session/new","params":{"cwd":"/w","configOptions":[]}}`)
	if !strings.Contains(got, `"sessionId"`) {
		t.Errorf("empty configOptions without session.options: got %s, want a session", got)
	}
}

// session/archive of an active session runs the close flow with
// ArchiveSession in place of CloseSession: the session is closed, and a
// resume makes it active again. A session that is not active is archived
// without a close. Unknown sessions get -32002, and children -32602.
func TestArchiveSession(t *testing.T) {
	t.Parallel()
	agent, clientConn, _ := newUnstableHarness(t, allUnstableCapabilities())
	ctx := testContext(t)
	session, err := clientConn.NewSession(ctx, &acp.NewSessionRequest{Cwd: "/w"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := clientConn.ArchiveSession(ctx, &acp.ArchiveSessionRequest{SessionID: session.SessionID}); err != nil {
		t.Fatal(err)
	}
	if !agent.isArchived(session.SessionID) || agent.called(acp.MethodSessionClose, session.SessionID) {
		t.Errorf("active session: archived %v, CloseSession ran %v; want ArchiveSession only", agent.isArchived(session.SessionID), agent.called(acp.MethodSessionClose, session.SessionID))
	}
	if _, err := clientConn.Prompt(ctx, textPrompt(session.SessionID, "hi")); !errors.Is(err, acp.ErrorCodeResourceNotFound) {
		t.Errorf("prompt after archive: got %v, want -32002", err)
	}
	// Archiving an archived session succeeds.
	if _, err := clientConn.ArchiveSession(ctx, &acp.ArchiveSessionRequest{SessionID: session.SessionID}); err != nil {
		t.Errorf("archive again: %v", err)
	}
	if _, err := clientConn.UnarchiveSession(ctx, &acp.UnarchiveSessionRequest{SessionID: session.SessionID}); err != nil {
		t.Fatal(err)
	}
	if agent.isArchived(session.SessionID) {
		t.Error("UnarchiveSession did not run")
	}
	// Unarchive does not resume: the session stays closed until a resume.
	if _, err := clientConn.Prompt(ctx, textPrompt(session.SessionID, "hi")); !errors.Is(err, acp.ErrorCodeResourceNotFound) {
		t.Errorf("prompt after unarchive: got %v, want -32002", err)
	}
	if _, err := clientConn.ResumeSession(ctx, &acp.ResumeSessionRequest{SessionID: session.SessionID, Cwd: "/w"}); err != nil {
		t.Fatal(err)
	}
	if _, err := clientConn.Prompt(ctx, textPrompt(session.SessionID, "hi")); err != nil {
		t.Errorf("prompt after resume: %v", err)
	}

	if _, err := clientConn.ArchiveSession(ctx, &acp.ArchiveSessionRequest{SessionID: "stored"}); err != nil || !agent.isArchived("stored") {
		t.Errorf("session that is not active: %v, archived %v", err, agent.isArchived("stored"))
	}
	if _, err := clientConn.ArchiveSession(ctx, &acp.ArchiveSessionRequest{SessionID: "unknown"}); !errors.Is(err, acp.ErrorCodeResourceNotFound) {
		t.Errorf("archive of an unknown session: got %v, want -32002", err)
	}
	if _, err := clientConn.UnarchiveSession(ctx, &acp.UnarchiveSessionRequest{SessionID: "unknown"}); !errors.Is(err, acp.ErrorCodeResourceNotFound) {
		t.Errorf("unarchive of an unknown session: got %v, want -32002", err)
	}
	newRootWithChild(t, agent.specAgentSessions, clientConn, "child", nil)
	if _, err := clientConn.ArchiveSession(ctx, &acp.ArchiveSessionRequest{SessionID: "child"}); !errors.Is(err, acp.ErrorCodeInvalidParams) {
		t.Errorf("archive of a child: got %v, want -32602", err)
	}
	if _, err := clientConn.UnarchiveSession(ctx, &acp.UnarchiveSessionRequest{SessionID: "child"}); !errors.Is(err, acp.ErrorCodeInvalidParams) {
		t.Errorf("unarchive of a child: got %v, want -32602", err)
	}
	if agent.called(acp.MethodSessionArchive, "child") || agent.called(acp.MethodSessionUnarchive, "child") {
		t.Error("an archive handler ran for a child")
	}
}

// A failed archive of an active session leaves it active, as a failed
// close does.
func TestArchiveSessionFailureKeepsSessionActive(t *testing.T) {
	t.Parallel()
	agent, clientConn, _ := newUnstableHarness(t, allUnstableCapabilities())
	agent.archive = func(context.Context, *acp.ArchiveSessionRequest) (*acp.ArchiveSessionResponse, error) {
		return nil, errors.New("storage is down")
	}
	ctx := testContext(t)
	session, err := clientConn.NewSession(ctx, &acp.NewSessionRequest{Cwd: "/w"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := clientConn.ArchiveSession(ctx, &acp.ArchiveSessionRequest{SessionID: session.SessionID}); err == nil {
		t.Fatal("archive succeeded, want the handler's error")
	}
	if _, err := clientConn.Prompt(ctx, textPrompt(session.SessionID, "hi")); err != nil {
		t.Errorf("prompt after a failed archive: %v", err)
	}
}

// A session/unarchive that arrives while a session/archive of the same
// session runs waits for it, so the session ends up unarchived.
func TestUnarchiveWaitsForArchive(t *testing.T) {
	t.Parallel()
	agent, clientConn, _ := newUnstableHarness(t, allUnstableCapabilities())
	entered, release := make(chan struct{}), make(chan struct{})
	agent.archive = func(context.Context, *acp.ArchiveSessionRequest) (*acp.ArchiveSessionResponse, error) {
		close(entered)
		<-release
		return nil, nil
	}
	ctx := testContext(t)
	archived := make(chan error, 1)
	go func() {
		_, err := clientConn.ArchiveSession(ctx, &acp.ArchiveSessionRequest{SessionID: "stored"})
		archived <- err
	}()
	<-entered
	unarchived := make(chan error, 1)
	go func() {
		_, err := clientConn.UnarchiveSession(ctx, &acp.UnarchiveSessionRequest{SessionID: "stored"})
		unarchived <- err
	}()
	select {
	case err := <-unarchived:
		t.Fatalf("unarchive returned before the archive ended: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
	close(release)
	if err := <-archived; err != nil {
		t.Fatal(err)
	}
	if err := <-unarchived; err != nil {
		t.Fatal(err)
	}
	if agent.isArchived("stored") {
		t.Error("the session is archived, want the unarchive to run last")
	}
}

// The archived filter of session/list needs session.archive. With it, the
// defined values and custom values reach ListSessions, and another value
// gets -32602.
func TestListSessionsArchivedFilter(t *testing.T) {
	t.Parallel()
	var mutex sync.Mutex
	var filters []acp.SessionArchiveFilter
	agent := &unstableAgent{specAgentSessions: &specAgentSessions{}}
	agent.list = func(_ context.Context, request *acp.ListSessionsRequest) (*acp.ListSessionsResponse, error) {
		mutex.Lock()
		filters = append(filters, request.Archived)
		mutex.Unlock()
		archived := true
		return &acp.ListSessionsResponse{Sessions: []acp.SessionInfo{{SessionID: "s", Cwd: "/w", Archived: &archived}}}, nil
	}
	raw := newUnstableRawClient(t, agent, allUnstableCapabilities())
	tests := []struct {
		params string
		want   string
	}{
		{`{}`, `"archived":true`},
		{`{"archived":null}`, `"archived":true`},
		{`{"archived":"only"}`, `"archived":true`},
		{`{"archived":"_mine"}`, `"archived":true`},
		{`{"archived":"newer"}`, `"code":-32602`},
		{`{"archived":""}`, `"code":-32602`},
	}
	for index, test := range tests {
		got := raw.roundTrip(fmt.Sprintf(`{"jsonrpc":"2.0","id":%d,"method":"session/list","params":%s}`, index+1, test.params))
		if !strings.Contains(got, test.want) {
			t.Errorf("%s: got %s, want %s", test.params, got, test.want)
		}
	}
	mutex.Lock()
	if got := fmt.Sprint(filters); got != "[  only _mine]" {
		t.Errorf("filters that reached ListSessions: %s", got)
	}
	mutex.Unlock()

	without := newUnstableRawClient(t, &unstableAgent{specAgentSessions: &specAgentSessions{}}, &acp.SessionCapabilities{})
	// An Agent without session.archive ignores the filter.
	if got := without.roundTrip(`{"jsonrpc":"2.0","id":1,"method":"session/list","params":{"archived":"only"}}`); !strings.Contains(got, `"sessions"`) {
		t.Errorf("archived filter without session.archive: got %s, want a list", got)
	}
}

// session/fork makes the new session active from its response, as
// session/new does. The source session does not have to be active and
// does not become active.
func TestForkSession(t *testing.T) {
	t.Parallel()
	agent, clientConn, recorder := newUnstableHarness(t, allUnstableCapabilities())
	var mutex sync.Mutex
	var cursors []acp.CursorID
	agent.fork = func(ctx context.Context, request *acp.ForkSessionRequest) (*acp.ForkSessionResponse, error) {
		mutex.Lock()
		cursors = append(cursors, request.CursorID)
		mutex.Unlock()
		switch {
		case request.SessionID == "unknown":
			return nil, acp.SessionNotFoundError(request.SessionID)
		case request.CursorID != "" && request.CursorID != "cur_1":
			return nil, acp.InvalidParamsError("cursor %q does not support fork", request.CursorID)
		}
		return &acp.ForkSessionResponse{SessionID: request.SessionID + "_fork" + acp.SessionID(request.CursorID)}, nil
	}
	ctx := testContext(t)
	response, err := clientConn.ForkSession(ctx, &acp.ForkSessionRequest{SessionID: "stored", Cwd: "/w"})
	if err != nil {
		t.Fatal(err)
	}
	if response.SessionID != "stored_fork" {
		t.Fatalf("sessionId: got %q", response.SessionID)
	}
	// The fork is active without a resume; the source is not.
	if _, err := clientConn.Prompt(ctx, textPrompt(response.SessionID, "hi")); err != nil {
		t.Errorf("prompt for the fork: %v", err)
	}
	if _, err := clientConn.Prompt(ctx, textPrompt("stored", "hi")); !errors.Is(err, acp.ErrorCodeResourceNotFound) {
		t.Errorf("prompt for the source: got %v, want -32002", err)
	}
	// The Agent can send updates for the fork, and close works for it.
	if err := agent.conn.Session(response.SessionID).Update(ctx, &acp.IdleStateUpdate{}); err != nil {
		t.Errorf("update for the fork: %v", err)
	}
	recorder.waitFor(t, func(updates []acp.SessionUpdate) bool { return countIdle(updates) == 1 })
	if _, err := clientConn.CloseSession(ctx, &acp.CloseSessionRequest{SessionID: response.SessionID}); err != nil || !agent.called(acp.MethodSessionClose, response.SessionID) {
		t.Errorf("close of the fork: %v, CloseSession ran %v", err, agent.called(acp.MethodSessionClose, response.SessionID))
	}

	if response, err := clientConn.ForkSession(ctx, &acp.ForkSessionRequest{SessionID: "stored", CursorID: "cur_1", Cwd: "/w"}); err != nil || response.SessionID != "stored_forkcur_1" {
		t.Errorf("fork at a cursor: %+v, %v", response, err)
	}
	if _, err := clientConn.ForkSession(ctx, &acp.ForkSessionRequest{SessionID: "stored", CursorID: "cur_other", Cwd: "/w"}); !errors.Is(err, acp.ErrorCodeInvalidParams) {
		t.Errorf("fork at a cursor without fork: got %v, want -32602", err)
	}
	if _, err := clientConn.ForkSession(ctx, &acp.ForkSessionRequest{SessionID: "unknown", Cwd: "/w"}); !errors.Is(err, acp.ErrorCodeResourceNotFound) {
		t.Errorf("fork of an unknown session: got %v, want -32002", err)
	}
	if _, err := clientConn.ForkSession(ctx, &acp.ForkSessionRequest{SessionID: "stored", Cwd: "relative"}); !errors.Is(err, acp.ErrorCodeInvalidParams) {
		t.Errorf("relative cwd: got %v, want -32602", err)
	}
	twice := []acp.InitialSessionConfigOption{modelEntry("m1"), modelEntry("m2")}
	if _, err := clientConn.ForkSession(ctx, &acp.ForkSessionRequest{SessionID: "stored", Cwd: "/w", ConfigOptions: twice}); !errors.Is(err, acp.ErrorCodeInvalidParams) {
		t.Errorf("duplicate configId: got %v, want -32602", err)
	}
	newRootWithChild(t, agent.specAgentSessions, clientConn, "child", nil)
	if _, err := clientConn.ForkSession(ctx, &acp.ForkSessionRequest{SessionID: "child", Cwd: "/w"}); !errors.Is(err, acp.ErrorCodeInvalidParams) {
		t.Errorf("fork of a child: got %v, want -32602", err)
	}
	mutex.Lock()
	defer mutex.Unlock()
	// The forks that the SDK rejects do not reach the Agent.
	if got := fmt.Sprint(cursors); got != "[ cur_1 cur_other ]" {
		t.Errorf("forks that reached ForkSession, by cursor: %s", got)
	}
}

// A fork with an empty cursorId gets -32602: it is malformed, not a fork
// of the whole session. A fork whose handler returns no sessionId is an
// internal error.
func TestForkSessionMalformed(t *testing.T) {
	t.Parallel()
	agent := &unstableAgent{specAgentSessions: &specAgentSessions{}}
	agent.fork = func(_ context.Context, request *acp.ForkSessionRequest) (*acp.ForkSessionResponse, error) {
		if request.SessionID == "empty" {
			return &acp.ForkSessionResponse{}, nil
		}
		return &acp.ForkSessionResponse{SessionID: "new"}, nil
	}
	raw := newUnstableRawClient(t, agent, allUnstableCapabilities())
	if got := raw.roundTrip(`{"jsonrpc":"2.0","id":1,"method":"session/fork","params":{"sessionId":"s","cwd":"/w","cursorId":""}}`); !strings.Contains(got, `"code":-32602`) {
		t.Errorf("empty cursorId: got %s, want -32602", got)
	}
	if got := raw.roundTrip(`{"jsonrpc":"2.0","id":2,"method":"session/fork","params":{"sessionId":"s","cwd":"/w","cursorId":null}}`); !strings.Contains(got, `"sessionId":"new"`) {
		t.Errorf("null cursorId: got %s, want a fork", got)
	}
	if got := raw.roundTrip(`{"jsonrpc":"2.0","id":3,"method":"session/fork","params":{"sessionId":"empty","cwd":"/w"}}`); !strings.Contains(got, `"code":-32603`) {
		t.Errorf("no sessionId from ForkSession: got %s, want -32603", got)
	}
}

// forkingServingAgent is a servingAgent that implements SessionForker.
type forkingServingAgent struct {
	*servingAgent
}

func (a forkingServingAgent) ForkSession(context.Context, *acp.ForkSessionRequest) (*acp.ForkSessionResponse, error) {
	return &acp.ForkSessionResponse{SessionID: acp.SessionID(fmt.Sprintf("fork%d", a.nextID.Add(1)))}, nil
}

// For a SessionServer, ServeSession starts for the fork after the
// response, and serves its prompts.
func TestForkSessionStartsServeSession(t *testing.T) {
	t.Parallel()
	agent := forkingServingAgent{&servingAgent{finished: make(chan acp.SessionID, 8)}}
	options := &Options{Capabilities: acp.AgentCapabilities{Session: &acp.SessionCapabilities{Fork: &acp.SessionForkCapabilities{}}}}
	_, clientConn, recorder := newAgentHarness(t, agent, func(conn Conn) { agent.conn = conn }, options, nil)
	ctx := testContext(t)
	response, err := clientConn.ForkSession(ctx, &acp.ForkSessionRequest{SessionID: "stored", Cwd: "/w"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := clientConn.Prompt(ctx, textPrompt(response.SessionID, "hello")); err != nil {
		t.Fatal(err)
	}
	updates := recorder.waitFor(t, func(updates []acp.SessionUpdate) bool { return strings.Contains(describe(updates), "echo: hello") })
	if !strings.Contains(describe(updates), "agent_chunk(echo: hello)") {
		t.Errorf("updates: %s", describe(updates))
	}
}
