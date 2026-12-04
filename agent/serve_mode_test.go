package agent

import (
	"context"
	"errors"
	"testing"

	"github.com/go-acp/acp"
	"github.com/go-acp/acp/client"
	"github.com/go-acp/acp/transport"
)

// dualAgent implements both SessionServer and PromptHandler: the entry
// point chooses the mode.
type dualAgent struct {
	*servingAgent
	prompted chan *PromptCall
}

func (a *dualAgent) Prompt(_ context.Context, call *PromptCall) {
	a.prompted <- call
	_ = call.Reject(errors.New("rejected by Prompt"))
}

func (a *dualAgent) Cancel(context.Context, *acp.CancelSessionNotification) {}

func TestServePromptsChoosesPromptHandler(t *testing.T) {
	t.Parallel()
	clientTransport, agentTransport := newPipeTransports()
	agent := &dualAgent{servingAgent: &servingAgent{finished: make(chan acp.SessionID, 8)}, prompted: make(chan *PromptCall, 1)}
	agent.conn = New(transport.NewStream(agentTransport, nil), &Options{Info: acp.Implementation{Name: "a", Version: "1"}})
	served := make(chan error, 1)
	go func() { served <- agent.conn.ServePrompts(agent) }()
	clientConn := client.New(transport.NewStream(clientTransport, nil), newRecorder(), nil)
	t.Cleanup(func() {
		_ = clientConn.Close()
		if err := <-served; err != nil {
			t.Errorf("ServePrompts: %v", err)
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
	if _, err := clientConn.Prompt(ctx, &acp.PromptRequest{SessionID: session.SessionID, Prompt: []acp.ContentBlock{acp.Text("hi")}}); err == nil {
		t.Error("the prompt succeeded; want the rejection from Prompt")
	}
	select {
	case <-agent.prompted:
	default:
		t.Error("Prompt was not called")
	}
	if got := agent.serving.Load(); got != 0 {
		t.Errorf("ServeSession runs %d times; want none", got)
	}
}

func TestServeRejectsNil(t *testing.T) {
	t.Parallel()
	conn := New(transport.NewStream(nil, nil), &Options{Info: acp.Implementation{Name: "a", Version: "1"}})
	if err := conn.Serve(nil); err == nil {
		t.Error("Serve(nil) returned nil")
	}
	if err := conn.ServePrompts(nil); err == nil {
		t.Error("ServePrompts(nil) returned nil")
	}
}
