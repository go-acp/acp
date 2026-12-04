package transport_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"testing"

	"github.com/go-acp/acp"
	"github.com/go-acp/acp/agent"
	"github.com/go-acp/acp/client"
	"github.com/go-acp/acp/state"
	"github.com/go-acp/acp/transport"
)

type helperSessions struct{}

func (helperSessions) NewSession(context.Context, *acp.NewSessionRequest) (*acp.NewSessionResponse, error) {
	return &acp.NewSessionResponse{SessionID: "helper_session"}, nil
}

func (helperSessions) ResumeSession(context.Context, *acp.ResumeSessionRequest) (*acp.ResumeSessionResponse, error) {
	return &acp.ResumeSessionResponse{}, nil
}

func (helperSessions) ListSessions(context.Context, *acp.ListSessionsRequest) (*acp.ListSessionsResponse, error) {
	return &acp.ListSessionsResponse{Sessions: []acp.SessionInfo{}}, nil
}

func (helperSessions) CloseSession(context.Context, *acp.CloseSessionRequest) (*acp.CloseSessionResponse, error) {
	return &acp.CloseSessionResponse{}, nil
}

func (helperSessions) ServeSession(ctx context.Context, _ agent.Session) error {
	<-ctx.Done()
	return nil
}

type crashingSessions struct{ helperSessions }

func (crashingSessions) ServeSession(ctx context.Context, session agent.Session) error {
	prompt, err := session.NextPrompt(ctx)
	if err != nil {
		return err
	}
	if err := prompt.Insert(ctx, "user_1"); err != nil {
		return err
	}
	return session.RunTurn(ctx, func(ctx context.Context) (acp.StopReason, error) {
		if err := session.Update(ctx, &acp.AgentMessageChunk{MessageID: "agent_1", Content: acp.Text("partial")}); err != nil {
			return "", err
		}
		os.Exit(3)
		return "", nil
	})
}

func helperAgent(sessions agent.SessionServer) int {
	conn := agent.New(transport.Stdio(nil), &agent.Options{
		Info:           acp.Implementation{Name: "helper-agent", Version: "1.0.0"},
		StrictDecoding: true,
	})
	if err := conn.Serve(sessions); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	return 0
}

type silentClient struct{}

func (silentClient) SessionUpdate(context.Context, *acp.UpdateSessionNotification) {}

func (silentClient) RequestPermission(context.Context, *acp.RequestPermissionRequest) (*acp.RequestPermissionResponse, error) {
	return nil, errors.New("no permissions in this test")
}

func TestCommandAgent(t *testing.T) {
	t.Parallel()
	var stderr bytes.Buffer
	command := helperCommand(t, "agent")
	command.Stderr = &stderr
	agentProcess := startHelper(t, command, nil)
	conn := client.New(agentProcess, silentClient{}, &client.Options{StrictDecoding: true})
	ctx, cancel := context.WithTimeout(t.Context(), closeLimit)
	defer cancel()
	initialized, err := conn.Initialize(ctx, &acp.InitializeRequest{
		Info: acp.Implementation{Name: "helper-client", Version: "1.0.0"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if initialized.Info.Name != "helper-agent" {
		t.Errorf("agent info: %+v", initialized.Info)
	}
	created, err := conn.NewSession(ctx, &acp.NewSessionRequest{Cwd: acp.AbsolutePath(t.TempDir())})
	if err != nil {
		t.Fatal(err)
	}
	if created.SessionID != "helper_session" {
		t.Errorf("session ID: %q", created.SessionID)
	}
	if err := conn.Close(); err != nil {
		t.Fatalf("Close: %v, stderr: %s", err, stderr.String())
	}
	if err := closeWithin(t, agentProcess); err != nil {
		t.Fatalf("Command Close: %v, stderr: %s", err, stderr.String())
	}
}

func TestCommandAgentCrashDuringTurn(t *testing.T) {
	t.Parallel()
	agentProcess := startHelper(t, helperCommand(t, "crash-agent"), nil)
	store := new(state.Store)
	conn := client.New(agentProcess, silentClient{}, &client.Options{StrictDecoding: true, Observer: store})
	ctx, cancel := context.WithTimeout(t.Context(), closeLimit)
	defer cancel()
	if _, err := conn.Initialize(ctx, &acp.InitializeRequest{
		Info: acp.Implementation{Name: "helper-client", Version: "1.0.0"},
	}); err != nil {
		t.Fatal(err)
	}
	created, err := conn.NewSession(ctx, &acp.NewSessionRequest{Cwd: acp.AbsolutePath(t.TempDir())})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Prompt(ctx, &acp.PromptRequest{SessionID: created.SessionID, Prompt: []acp.ContentBlock{acp.Text("work")}}); err != nil {
		t.Fatal(err)
	}
	checkExitError(t, conn.Wait(), 3)
	checkExitError(t, conn.Close(), 3)
	checkExitError(t, agentProcess.Close(), 3)
	session := store.Session(created.SessionID)
	if session.Lifecycle != state.LifecycleClosed || session.Activity() != state.ActivityUnconfirmed {
		t.Errorf("session after the crash: %v and %v, want closed and unconfirmed", session.Lifecycle, session.Activity())
	}
	reply := session.AgentMessages["agent_1"]
	if reply == nil || len(session.UserMessages) != 1 {
		t.Fatalf("history after the crash: %+v", session.Timeline)
	}
	if text, ok := reply.Content[0].(*acp.TextContent); !ok || text.Text != "partial" {
		t.Errorf("agent message after the crash: %+v", reply.Content)
	}
}
