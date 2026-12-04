package client_test

import (
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/go-acp/acp"
	"github.com/go-acp/acp/client"
	"github.com/go-acp/acp/transport"
)

const testTimeout = 10 * time.Second

type rawAgent struct {
	t         *testing.T
	transport acp.Transport
}

type rawMessage struct {
	ID     jsontext.Value `json:"id"`
	Method string         `json:"method"`
	Params jsontext.Value `json:"params"`
}

func testContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
	t.Cleanup(cancel)
	return ctx
}

func newRawAgent(t *testing.T, options *client.Options) (client.Conn, *rawAgent) {
	t.Helper()
	clientTransport, agentTransport := transport.Pipe()
	conn := client.New(clientTransport, nil, options)
	t.Cleanup(func() {
		_ = conn.Close()
		_ = agentTransport.Close()
	})
	return conn, &rawAgent{t: t, transport: agentTransport}
}

func (a *rawAgent) receive() rawMessage {
	a.t.Helper()
	messages := make(chan jsontext.Value, 1)
	go func() {
		message, err := a.transport.ReadMessage()
		if err != nil {
			close(messages)
			return
		}
		messages <- message
	}()
	select {
	case message, ok := <-messages:
		if !ok {
			a.t.Fatal("no message")
		}
		var decoded rawMessage
		if err := json.Unmarshal(message, &decoded); err != nil {
			a.t.Fatalf("decode %s: %v", message, err)
		}
		return decoded
	case <-time.After(testTimeout):
		a.t.Fatal("timed out")
		return rawMessage{}
	}
}

func (a *rawAgent) send(format string, args ...any) {
	a.t.Helper()
	if err := a.transport.WriteMessage(jsontext.Value(fmt.Sprintf(format, args...))); err != nil {
		a.t.Fatal(err)
	}
}

func (a *rawAgent) initialize(conn client.Conn) {
	a.t.Helper()
	done := make(chan error, 1)
	go func() {
		_, err := conn.Initialize(testContext(a.t), &acp.InitializeRequest{Info: acp.Implementation{Name: "c", Version: "1"}})
		done <- err
	}()
	request := a.receive()
	a.send(`{"jsonrpc":"2.0","id":%s,"result":{"protocolVersion":2,"info":{"name":"a","version":"1"},"capabilities":{"session":{"delete":{}}}}}`, request.ID)
	if err := <-done; err != nil {
		a.t.Fatal(err)
	}
}

func TestPromptInvalidResult(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name     string
		observer client.Observer
	}{
		{"without observer", nil},
		{"with observer", newRecordingObserver()},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			conn, agent := newRawAgent(t, &client.Options{Observer: test.observer})
			agent.initialize(conn)
			done := make(chan error, 1)
			go func() {
				_, err := conn.Prompt(testContext(t), &acp.PromptRequest{SessionID: "s", IdempotencyKey: "key-1", Prompt: []acp.ContentBlock{acp.Text("hi")}})
				done <- err
			}()
			request := agent.receive()
			if request.Method != acp.MethodSessionPrompt {
				t.Fatalf("got %s, want session/prompt", request.Method)
			}
			agent.send(`{"jsonrpc":"2.0","id":%s,"result":{"messageId":7}}`, request.ID)
			err := <-done
			if !errors.Is(err, acp.ErrInvalidResponse) || !errors.Is(err, client.ErrPromptOutcomeUnknown) {
				t.Fatalf("got %v, want ErrInvalidResponse and ErrPromptOutcomeUnknown", err)
			}
			if !strings.Contains(err.Error(), "key-1") {
				t.Fatalf("got %v, want the idempotency key", err)
			}
		})
	}
}

func TestCallInvalidResponse(t *testing.T) {
	t.Parallel()
	calls := []struct {
		method string
		call   func(context.Context, client.Conn) error
	}{
		{acp.MethodSessionNew, func(ctx context.Context, conn client.Conn) error {
			_, err := conn.NewSession(ctx, &acp.NewSessionRequest{Cwd: "/w"})
			return err
		}},
		{acp.MethodSessionResume, func(ctx context.Context, conn client.Conn) error {
			_, err := conn.ResumeSession(ctx, &acp.ResumeSessionRequest{SessionID: "s", Cwd: "/w"})
			return err
		}},
		{acp.MethodSessionList, func(ctx context.Context, conn client.Conn) error {
			_, err := conn.ListSessions(ctx, &acp.ListSessionsRequest{})
			return err
		}},
		{acp.MethodSessionClose, func(ctx context.Context, conn client.Conn) error {
			_, err := conn.CloseSession(ctx, &acp.CloseSessionRequest{SessionID: "s"})
			return err
		}},
		{acp.MethodSessionDelete, func(ctx context.Context, conn client.Conn) error {
			_, err := conn.DeleteSession(ctx, &acp.DeleteSessionRequest{SessionID: "s"})
			return err
		}},
		{acp.MethodSessionSetConfigOption, func(ctx context.Context, conn client.Conn) error {
			_, err := conn.SetConfigOption(ctx, &acp.SetSessionConfigOptionRequest{Type: acp.SessionConfigValueTypeBoolean, SessionID: "s", ConfigID: "c", Value: jsontext.Value("true")})
			return err
		}},
		{"_x/call", func(ctx context.Context, conn client.Conn) error {
			var result struct {
				Count int `json:"count"`
			}
			return conn.CallExtension(ctx, "_x/call", map[string]any{}, &result)
		}},
	}
	responses := []struct {
		name     string
		response string
	}{
		{"bad result", `{"jsonrpc":"2.0","id":%s,"result":7}`},
		{"result and error", `{"jsonrpc":"2.0","id":%s,"result":{},"error":{"code":1,"message":"m"}}`},
	}
	for _, call := range calls {
		for _, response := range responses {
			t.Run(call.method+"/"+response.name, func(t *testing.T) {
				t.Parallel()
				observer := newRecordingObserver()
				conn, agent := newRawAgent(t, &client.Options{Observer: observer})
				agent.initialize(conn)
				done := make(chan error, 1)
				go func() { done <- call.call(testContext(t), conn) }()
				request := agent.receive()
				if request.Method != call.method {
					t.Fatalf("got %s, want %s", request.Method, call.method)
				}
				agent.send(response.response, request.ID)
				err := <-done
				if !errors.Is(err, acp.ErrInvalidResponse) {
					t.Fatalf("got %v, want ErrInvalidResponse", err)
				}
				results := observer.results()
				if len(results) != 2 || !errors.Is(results[1].err, acp.ErrInvalidResponse) {
					t.Fatalf("observed %+v, want ErrInvalidResponse", results)
				}
			})
		}
	}
}
