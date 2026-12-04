package agent

import (
	"context"
	"encoding/json/jsontext"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-acp/acp"
	"github.com/go-acp/acp/client"
	"github.com/go-acp/acp/transport"
)

type channelTransport struct {
	incoming  <-chan jsontext.Value
	outgoing  chan<- jsontext.Value
	closed    chan struct{}
	closeOnce *sync.Once

	readHook func(jsontext.Value) (jsontext.Value, error)
}

func newChannelTransports() (*channelTransport, *channelTransport) {
	toAgent := make(chan jsontext.Value)
	toClient := make(chan jsontext.Value)
	closed := make(chan struct{})
	closeOnce := new(sync.Once)
	clientConn := &channelTransport{incoming: toClient, outgoing: toAgent, closed: closed, closeOnce: closeOnce}
	agent := &channelTransport{incoming: toAgent, outgoing: toClient, closed: closed, closeOnce: closeOnce}
	return clientConn, agent
}

func (t *channelTransport) ReadMessage() (jsontext.Value, error) {
	select {
	case message := <-t.incoming:
		if t.readHook != nil {
			return t.readHook(message)
		}
		return message, nil
	case <-t.closed:
		return nil, io.EOF
	}
}

func (t *channelTransport) WriteMessage(message jsontext.Value) error {

	indented := jsontext.Value(append([]byte(nil), message...))
	if err := indented.Indent(); err != nil {
		return err
	}
	select {
	case t.outgoing <- indented:
		return nil
	case <-t.closed:
		return io.ErrClosedPipe
	}
}

func (t *channelTransport) Close() error {
	t.closeOnce.Do(func() { close(t.closed) })
	return nil
}

func TestMessageTransport(t *testing.T) {
	t.Parallel()
	clientTransport, agentTransport := newChannelTransports()
	var dropOnce sync.Once
	agentTransport.readHook = func(message jsontext.Value) (jsontext.Value, error) {
		dropped := false
		if strings.Contains(string(message), `"session/new"`) {
			dropOnce.Do(func() { dropped = true })
		}
		if dropped {
			return nil, fmt.Errorf("frame of %d bytes: %w", len(message), acp.ErrMessageTooLarge)
		}
		return message, nil
	}
	agent := newTestAgent()
	agent.conn = New(agentTransport, &Options{Info: acp.Implementation{Name: "a", Version: "1"}, StrictDecoding: true})
	served := make(chan error, 1)
	go func() { served <- serveHandler(agent.conn, agent) }()
	recorder := newRecorder()
	clientConn := client.New(clientTransport, recorder, &client.Options{StrictDecoding: true})
	t.Cleanup(func() {
		close(agent.unblock)
		_ = clientConn.Close()
		select {
		case err := <-served:
			if err != nil {
				t.Errorf("Serve: %v", err)
			}
		case <-time.After(testTimeout):
			t.Error("Serve did not return")
		}
	})
	ctx := testContext(t)
	if _, err := clientConn.Initialize(ctx, &acp.InitializeRequest{Info: acp.Implementation{Name: "c", Version: "1"}}); err != nil {
		t.Fatal(err)
	}

	shortCtx, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
	defer cancel()
	if _, err := clientConn.NewSession(shortCtx, &acp.NewSessionRequest{Cwd: "/w"}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("dropped session/new: got %v, want a deadline", err)
	}
	created, err := clientConn.NewSession(ctx, &acp.NewSessionRequest{Cwd: "/w"})
	if err != nil {
		t.Fatalf("the connection did not read on after a dropped message: %v", err)
	}
	response, err := clientConn.Prompt(ctx, textPrompt(created.SessionID, "hello"))
	if err != nil || response.MessageID == "" {
		t.Fatalf("prompt: %+v, %v", response, err)
	}
}

func TestStreamMaxMessageSize(t *testing.T) {
	t.Parallel()
	clientTransport, agentTransport := newPipeTransports()
	stream := transport.NewStream(agentTransport, &transport.StreamOptions{MaxMessageSize: 64})
	agent := newTestAgent()
	agent.conn = New(stream, &Options{Info: acp.Implementation{Name: "a", Version: "1"}})
	served := make(chan error, 1)
	go func() { served <- serveHandler(agent.conn, agent) }()
	t.Cleanup(func() {
		close(agent.unblock)
		_ = clientTransport.Close()
		if err := <-served; err != nil {
			t.Errorf("Serve: %v", err)
		}
	})
	long := `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":2,"padding":"` + strings.Repeat("x", 64) + `"}}`
	if _, err := io.WriteString(clientTransport, long+"\n"); err != nil {
		t.Fatal(err)
	}
	reply := make([]byte, 4096)
	n, err := clientTransport.Read(reply)
	if err != nil {
		t.Fatal(err)
	}
	if got := string(reply[:n]); !strings.Contains(got, `"code":-32600`) || !strings.HasSuffix(got, "\n") {
		t.Fatalf("got %q, want a -32600 line", got)
	}
}
