package agent

import (
	"bufio"
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/go-acp/acp"
	"github.com/go-acp/acp/client"
	"github.com/go-acp/acp/transport"
)

const oversizedLimit = 4096

var oversizedPadding = strings.Repeat("x", 4*oversizedLimit)

type rawPeer struct {
	t     *testing.T
	end   *pipeTransport
	lines chan string
}

func newRawPeer(t *testing.T, end *pipeTransport) *rawPeer {
	t.Helper()
	peer := &rawPeer{t: t, end: end, lines: make(chan string, 16)}
	scanner := bufio.NewScanner(end)
	scanner.Buffer(nil, 1<<20)
	go func() {
		for scanner.Scan() {
			peer.lines <- scanner.Text()
		}
		close(peer.lines)
	}()
	t.Cleanup(func() { _ = end.Close() })
	return peer
}

func (p *rawPeer) send(line string) {
	p.t.Helper()
	if _, err := io.WriteString(p.end, line+"\n"); err != nil {
		p.t.Fatal(err)
	}
}

func (p *rawPeer) sendOversized(line string) {
	go func() { _, _ = io.WriteString(p.end, line+"\n") }()
}

func (p *rawPeer) receive() string {
	p.t.Helper()
	select {
	case line, ok := <-p.lines:
		if !ok {
			p.t.Fatal("the connection ended before a message")
		}
		return line
	case <-time.After(testTimeout):
		p.t.Fatal("timed out waiting for a message")
		return ""
	}
}

func (p *rawPeer) receiveID() string {
	p.t.Helper()
	var message struct {
		ID jsontext.Value `json:"id"`
	}
	line := p.receive()
	if err := json.Unmarshal([]byte(line), &message); err != nil {
		p.t.Fatalf("%s: %v", line, err)
	}
	return string(message.ID)
}

func (p *rawPeer) expectTooLarge() {
	p.t.Helper()
	if got := p.receive(); !strings.Contains(got, `"id":null`) || !strings.Contains(got, `"code":-32600`) {
		p.t.Fatalf("got %s, want -32600 with id null", got)
	}
	select {
	case line, ok := <-p.lines:
		if ok {
			p.t.Fatalf("got %s, want the end of the connection", line)
		}
	case <-time.After(testTimeout):
		p.t.Fatal("the connection did not end")
	}
}

func within(t *testing.T, fn func() error) error {
	t.Helper()
	result := make(chan error, 1)
	go func() { result <- fn() }()
	select {
	case err := <-result:
		return err
	case <-time.After(testTimeout):
		t.Fatal("the call did not return")
		return nil
	}
}

func newOversizedClient(t *testing.T, handler client.Handler) (client.Conn, *rawPeer) {
	t.Helper()
	clientTransport, agentTransport := newPipeTransports()
	stream := transport.NewStream(clientTransport, &transport.StreamOptions{MaxMessageSize: oversizedLimit})
	clientConn := client.New(stream, handler, nil)
	t.Cleanup(func() { _ = clientConn.Close() })
	return clientConn, newRawPeer(t, agentTransport)
}

func initializeRaw(t *testing.T, clientConn client.Conn, peer *rawPeer) {
	t.Helper()
	initialized := make(chan error, 1)
	go func() {
		_, err := clientConn.Initialize(context.Background(), &acp.InitializeRequest{Info: acp.Implementation{Name: "c", Version: "1"}})
		initialized <- err
	}()
	id := peer.receiveID()
	peer.send(`{"jsonrpc":"2.0","id":` + id + `,"result":{"protocolVersion":2,"info":{"name":"a","version":"1"},"capabilities":{"session":{}}}}`)
	if err := within(t, func() error { return <-initialized }); err != nil {
		t.Fatal(err)
	}
}

func expectWaitTooLarge(t *testing.T, wait func() error) {
	t.Helper()
	if err := within(t, wait); !errors.Is(err, acp.ErrMessageTooLarge) {
		t.Fatalf("got %v, want ErrMessageTooLarge", err)
	}
}

func TestClientOversizedInitializeResponse(t *testing.T) {
	t.Parallel()
	clientConn, peer := newOversizedClient(t, newRecorder())
	initialized := make(chan error, 1)
	go func() {
		_, err := clientConn.Initialize(context.Background(), &acp.InitializeRequest{Info: acp.Implementation{Name: "c", Version: "1"}})
		initialized <- err
	}()
	id := peer.receiveID()
	peer.sendOversized(`{"jsonrpc":"2.0","id":` + id + `,"result":{"protocolVersion":2,"info":{"name":"a","version":"1"},"_meta":{"pad":"` + oversizedPadding + `"}}}`)
	err := within(t, func() error { return <-initialized })
	if !errors.Is(err, acp.ErrClosed) || !errors.Is(err, acp.ErrMessageTooLarge) {
		t.Fatalf("got %v, want ErrClosed and ErrMessageTooLarge", err)
	}
	peer.expectTooLarge()
	expectWaitTooLarge(t, clientConn.Wait)
}

func TestClientOversizedPromptResponse(t *testing.T) {
	t.Parallel()
	clientConn, peer := newOversizedClient(t, newRecorder())
	initializeRaw(t, clientConn, peer)
	prompted := make(chan error, 1)
	go func() {
		_, err := clientConn.Prompt(context.Background(), textPrompt("s", "hello"))
		prompted <- err
	}()
	id := peer.receiveID()
	peer.sendOversized(`{"jsonrpc":"2.0","id":` + id + `,"result":{"messageId":"m","_meta":{"pad":"` + oversizedPadding + `"}}}`)
	err := within(t, func() error { return <-prompted })
	if !errors.Is(err, client.ErrPromptOutcomeUnknown) || !errors.Is(err, acp.ErrMessageTooLarge) {
		t.Fatalf("got %v, want ErrPromptOutcomeUnknown and ErrMessageTooLarge", err)
	}
	peer.expectTooLarge()
	expectWaitTooLarge(t, clientConn.Wait)
}

func TestClientOversizedAgentRequest(t *testing.T) {
	t.Parallel()
	clientConn, peer := newOversizedClient(t, newRecorder())
	initializeRaw(t, clientConn, peer)
	peer.sendOversized(`{"jsonrpc":"2.0","id":"p1","method":"session/request_permission","params":{"sessionId":"s","title":"` + oversizedPadding + `","subject":{"type":"command","command":"ls","cwd":"/w"},"options":[{"optionId":"allow","name":"Allow","kind":"allow_once"}]}}`)
	peer.expectTooLarge()
	expectWaitTooLarge(t, clientConn.Wait)
}

func TestClientOversizedNotification(t *testing.T) {
	t.Parallel()
	clientConn, peer := newOversizedClient(t, newRecorder())
	initializeRaw(t, clientConn, peer)
	peer.sendOversized(`{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"s","update":{"sessionUpdate":"agent_message_chunk","messageId":"m","content":{"type":"text","text":"` + oversizedPadding + `"}}}}`)
	peer.expectTooLarge()
	select {
	case <-clientConn.Done():
	case <-time.After(testTimeout):
		t.Fatal("the connection did not end")
	}
	expectWaitTooLarge(t, clientConn.Wait)
}

func TestClientInvalidJSONKeepsConnection(t *testing.T) {
	t.Parallel()
	clientConn, peer := newOversizedClient(t, newRecorder())
	peer.send("stray output from the Agent")
	if got := peer.receive(); got != `{"jsonrpc":"2.0","id":null,"error":{"code":-32700,"message":"Parse error"}}` {
		t.Fatalf("got %s, want -32700 with id null", got)
	}
	initializeRaw(t, clientConn, peer)
}

func newOversizedAgent(t *testing.T) (*rawPeer, chan error) {
	t.Helper()
	clientTransport, agentTransport := newPipeTransports()
	stream := transport.NewStream(agentTransport, &transport.StreamOptions{MaxMessageSize: oversizedLimit})
	agent := newTestAgent()
	agent.conn = New(stream, &Options{Info: acp.Implementation{Name: "a", Version: "1"}})
	served := make(chan error, 1)
	go func() { served <- serveHandler(agent.conn, agent) }()
	t.Cleanup(func() { close(agent.unblock) })
	return newRawPeer(t, clientTransport), served
}

func TestAgentOversizedClientRequest(t *testing.T) {
	t.Parallel()
	peer, served := newOversizedAgent(t)
	peer.sendOversized(`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":2,"_meta":{"pad":"` + oversizedPadding + `"}}}`)
	peer.expectTooLarge()
	expectWaitTooLarge(t, func() error { return <-served })
}

func TestAgentOversizedNotification(t *testing.T) {
	t.Parallel()
	peer, served := newOversizedAgent(t)
	peer.send(`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":2,"info":{"name":"c","version":"1"}}}`)
	if got := peer.receive(); !strings.Contains(got, `"protocolVersion":2`) {
		t.Fatalf("initialize: %s", got)
	}
	peer.sendOversized(`{"jsonrpc":"2.0","method":"session/cancel","params":{"sessionId":"` + oversizedPadding + `"}}`)
	peer.expectTooLarge()
	expectWaitTooLarge(t, func() error { return <-served })
}

func TestAgentInvalidJSONKeepsConnection(t *testing.T) {
	t.Parallel()
	peer, _ := newOversizedAgent(t)
	peer.send("stray output from the Client")
	if got := peer.receive(); got != `{"jsonrpc":"2.0","id":null,"error":{"code":-32700,"message":"Parse error"}}` {
		t.Fatalf("got %s, want -32700 with id null", got)
	}
	peer.send(`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":2,"info":{"name":"c","version":"1"}}}`)
	if got := peer.receive(); !strings.Contains(got, `"protocolVersion":2`) {
		t.Fatalf("initialize: %s", got)
	}
}

func TestAgentOversizedPermissionResponse(t *testing.T) {
	t.Parallel()
	clientTransport, agentTransport := newPipeTransports()
	agent := newTestAgent()
	agent.conn = New(transport.NewStream(agentTransport, &transport.StreamOptions{MaxMessageSize: oversizedLimit}), &Options{Info: acp.Implementation{Name: "a", Version: "1"}})
	served := make(chan error, 1)
	go func() { served <- serveHandler(agent.conn, agent) }()
	recorder := newRecorder()
	recorder.permissions = func(context.Context, *acp.RequestPermissionRequest) (*acp.RequestPermissionResponse, error) {
		return &acp.RequestPermissionResponse{
			Outcome: &acp.SelectedPermissionOutcome{OptionID: "allow"},
			Meta:    acp.Meta{"pad": jsontext.Value(`"` + oversizedPadding + `"`)},
		}, nil
	}
	clientConn := client.New(transport.NewStream(clientTransport, nil), recorder, nil)
	t.Cleanup(func() {
		close(agent.unblock)
		_ = clientConn.Close()
	})
	ctx := testContext(t)
	if _, err := clientConn.Initialize(ctx, &acp.InitializeRequest{Info: acp.Implementation{Name: "c", Version: "1"}}); err != nil {
		t.Fatal(err)
	}
	created, err := clientConn.NewSession(ctx, &acp.NewSessionRequest{Cwd: "/w"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := clientConn.Prompt(ctx, textPrompt(created.SessionID, "permission")); err != nil {
		t.Fatal(err)
	}
	expectWaitTooLarge(t, func() error { return <-served })
	select {
	case <-clientConn.Done():
	case <-time.After(testTimeout):
		t.Fatal("the Client connection did not end")
	}
}
