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

	"github.com/go-acp/acp"
	"github.com/go-acp/acp/client"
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

func TestMessageTransportTooLarge(t *testing.T) {
	t.Parallel()
	clientTransport, agentTransport := newChannelTransports()
	agentTransport.readHook = func(message jsontext.Value) (jsontext.Value, error) {
		if strings.Contains(string(message), `"session/new"`) {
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
	})
	ctx := testContext(t)
	if _, err := clientConn.Initialize(ctx, &acp.InitializeRequest{Info: acp.Implementation{Name: "c", Version: "1"}}); err != nil {
		t.Fatal(err)
	}
	err := within(t, func() error {
		_, err := clientConn.NewSession(context.Background(), &acp.NewSessionRequest{Cwd: "/w"})
		return err
	})
	if !errors.Is(err, acp.ErrClosed) {
		t.Fatalf("session/new: got %v, want ErrClosed", err)
	}
	err = within(t, func() error { return <-served })
	if !errors.Is(err, acp.ErrMessageTooLarge) || !strings.Contains(err.Error(), "frame of") {
		t.Fatalf("Serve: got %v, want the transport error", err)
	}
}
