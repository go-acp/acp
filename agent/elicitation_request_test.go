package agent

import (
	"bufio"
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/go-acp/acp"
	"github.com/go-acp/acp/transport"
)

// loginElicitationAgent runs a request-scoped elicitation in Login.
type loginElicitationAgent struct {
	*testAgent
	// login runs in Login with its context.
	login func(ctx context.Context) error
}

func (a *loginElicitationAgent) Login(ctx context.Context, _ *acp.LoginAuthRequest) (*acp.LoginAuthResponse, error) {
	if err := a.login(ctx); err != nil {
		return nil, err
	}
	return &acp.LoginAuthResponse{}, nil
}

func (*loginElicitationAgent) Logout(context.Context, *acp.LogoutAuthRequest) (*acp.LogoutAuthResponse, error) {
	return &acp.LogoutAuthResponse{}, nil
}

func newLoginElicitationClient(t *testing.T, login func(conn Conn, ctx context.Context) error) *rawClient {
	t.Helper()
	clientTransport, agentTransport := newPipeTransports()
	agent := &loginElicitationAgent{testAgent: newTestAgent()}
	agent.conn = New(transport.NewStream(agentTransport, nil), &Options{
		Info:        acp.Implementation{Name: "a", Version: "1"},
		AuthMethods: []acp.AuthMethod{&acp.AuthMethodAgent{MethodID: "browser", Name: "Browser"}},
	})
	agent.login = func(ctx context.Context) error { return login(agent.conn, ctx) }
	served := make(chan error, 1)
	go func() { served <- serveHandler(agent.conn, agent) }()
	t.Cleanup(func() {
		close(agent.unblock)
		_ = clientTransport.Close()
		if err := <-served; err != nil {
			t.Errorf("Serve: %v", err)
		}
	})
	scanner := bufio.NewScanner(clientTransport)
	scanner.Buffer(nil, 1<<20)
	clientConn := &rawClient{t: t, writer: clientTransport, scanner: scanner}
	clientConn.roundTrip(`{"jsonrpc":"2.0","id":0,"method":"initialize","params":{"protocolVersion":2,"info":{"name":"c","version":"1"},"capabilities":{"elicitation":{"form":{},"url":{}}}}}`)
	return clientConn
}

// A request-scoped elicitation from Login names the login request and no
// session. When Login answers while the elicitation is pending, the SDK
// sends $/cancel_request for it before the login response.
//
// elicitation.mdx: requestId "MUST be the ID of a Client-to-Agent request
// on the same connection that the Agent has not yet responded to", and "The
// Agent MUST cancel any pending request-scoped elicitations before it
// responds to their request."
func TestRequestScopedElicitation(t *testing.T) {
	t.Parallel()
	t.Run("answered", func(t *testing.T) {
		t.Parallel()
		results := make(chan *acp.CreateElicitationResponse, 1)
		clientConn := newLoginElicitationClient(t, func(conn Conn, ctx context.Context) error {
			if id, ok := IncomingRequestID(ctx); !ok || id != acp.StringRequestID("login-1") {
				return errors.New("no incoming request ID")
			}
			response, err := conn.CreateElicitation(ctx, &acp.CreateElicitationRequest{Mode: acp.ElicitationModeURL, Message: "Sign in", ElicitationID: "e1", URL: "https://example.com/login"})
			if err != nil {
				return err
			}
			results <- response
			return conn.CompleteElicitation(ctx, &acp.CompleteElicitationNotification{ElicitationID: "e1"})
		})
		clientConn.send(`{"jsonrpc":"2.0","id":"login-1","method":"auth/login","params":{"methodId":"browser"}}`)
		request := clientConn.receive()
		if !strings.Contains(request, `"method":"elicitation/create"`) || !strings.Contains(request, `"requestId":"login-1"`) || strings.Contains(request, `"sessionId"`) {
			t.Fatalf("elicitation: %s", request)
		}
		id := request[strings.Index(request, `"id":`)+5 : strings.Index(request, `,"method"`)]
		clientConn.send(`{"jsonrpc":"2.0","id":` + id + `,"result":{"action":"accept"}}`)
		if got := clientConn.receive(); !strings.Contains(got, `"method":"elicitation/complete"`) {
			t.Fatalf("got %s, want elicitation/complete", got)
		}
		if got := clientConn.receive(); !strings.Contains(got, `"id":"login-1","result"`) {
			t.Fatalf("got %s, want the login response", got)
		}
		if response := <-results; response.Action != acp.ElicitationActionAccept {
			t.Fatalf("action %q", response.Action)
		}
	})
	t.Run("cancelled before the response", func(t *testing.T) {
		t.Parallel()
		errs := make(chan error, 1)
		sent := make(chan struct{})
		clientConn := newLoginElicitationClient(t, func(conn Conn, ctx context.Context) error {
			go func() {
				_, err := conn.CreateElicitation(ctx, formRequest())
				errs <- err
			}()
			// Answer the login while the elicitation is pending.
			<-sent
			return nil
		})
		clientConn.send(`{"jsonrpc":"2.0","id":7,"method":"auth/login","params":{"methodId":"browser"}}`)
		first := clientConn.receive()
		if !strings.Contains(first, `"method":"elicitation/create"`) || !strings.Contains(first, `"requestId":7`) {
			t.Fatalf("got %s", first)
		}
		close(sent)
		id := first[strings.Index(first, `"id":`)+5 : strings.Index(first, `,"method"`)]
		if got := clientConn.receive(); !strings.Contains(got, `"method":"$/cancel_request"`) || !strings.Contains(got, `"requestId":`+id) {
			t.Fatalf("got %s, want $/cancel_request for %s", got, id)
		}
		if got := clientConn.receive(); !strings.Contains(got, `"id":7,"result"`) {
			t.Fatalf("got %s, want the login response", got)
		}
		clientConn.send(`{"jsonrpc":"2.0","id":` + id + `,"result":{"action":"cancel"}}`)
		if err := <-errs; !errors.Is(err, context.Canceled) {
			t.Fatalf("the cancelled elicitation returned %v", err)
		}
	})
	t.Run("needs a request context", func(t *testing.T) {
		t.Parallel()
		clientConn := newLoginElicitationClient(t, func(conn Conn, _ context.Context) error {
			_, err := conn.CreateElicitation(context.Background(), formRequest())
			if err == nil {
				return errors.New("an elicitation without a request context was sent")
			}
			return nil
		})
		if got := clientConn.roundTrip(`{"jsonrpc":"2.0","id":8,"method":"auth/login","params":{"methodId":"browser"}}`); !strings.Contains(got, `"id":8,"result"`) {
			t.Fatalf("got %s", got)
		}
	})
}
