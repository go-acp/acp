package jsonrpc

import (
	"bufio"
	"context"
	"encoding/json/jsontext"
	"errors"
	"fmt"
	"io"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

const testTimeout = 10 * time.Second

type pipeEnd struct {
	io.Reader
	io.Writer
	closers []io.Closer
}

func (p *pipeEnd) Close() error {
	var errs []error
	for _, closer := range p.closers {
		errs = append(errs, closer.Close())
	}
	return errors.Join(errs...)
}

func newLimitedStream(stream io.ReadWriteCloser, limit int) *Stream {
	framed := NewStream(stream)
	framed.MaxMessageSize = limit
	return framed
}

func newPipes() (*pipeEnd, *pipeEnd) {
	aToBReader, aToBWriter := io.Pipe()
	bToAReader, bToAWriter := io.Pipe()
	a := &pipeEnd{Reader: bToAReader, Writer: aToBWriter, closers: []io.Closer{bToAReader, aToBWriter}}
	b := &pipeEnd{Reader: aToBReader, Writer: bToAWriter, closers: []io.Closer{aToBReader, bToAWriter}}
	return a, b
}

func newConn(t *testing.T, end *pipeEnd, handler Handler) *Conn {
	t.Helper()
	conn := New(NewStream(end), Options{Handler: handler})
	conn.Start()
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

type funcHandler struct {
	conn         func() *Conn
	notification func(ctx context.Context, request *Request)
	admit        func(ctx context.Context, request *Request)
	request      func(ctx context.Context, request *Request) (jsontext.Value, *Error)
}

func (h *funcHandler) Notification(ctx context.Context, request *Request) {
	if h.notification != nil {
		h.notification(ctx, request)
	}
}

func (h *funcHandler) Request(ctx context.Context, request *Request, reply Reply) {
	if h.admit != nil {
		h.admit(ctx, request)
	}
	if h.request == nil {
		_ = reply(nil, &Error{Code: CodeMethodNotFound, Message: "Method not found"})
		return
	}
	h.conn().Go(func() {
		result, rpcError := h.request(WithoutOrdered(ctx), request)
		_ = reply(result, rpcError)
	})
}

func echoHandler(conn func() *Conn) *funcHandler {
	return &funcHandler{
		conn: conn,
		request: func(_ context.Context, request *Request) (jsontext.Value, *Error) {
			return request.Params, nil
		},
	}
}

func withTimeout(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
	t.Cleanup(cancel)
	return ctx
}

func TestConcurrentCallsBothDirections(t *testing.T) {
	t.Parallel()
	endA, endB := newPipes()
	var connA, connB *Conn
	connA = newConn(t, endA, echoHandler(func() *Conn { return connA }))
	connB = newConn(t, endB, echoHandler(func() *Conn { return connB }))
	ctx := withTimeout(t)
	var group sync.WaitGroup
	for index := range 100 {
		for _, conn := range []*Conn{connA, connB} {
			group.Go(func() {
				want := fmt.Sprintf(`{"n":%d}`, index)
				result, err := conn.CallRaw(ctx, "echo", jsontext.Value(want))
				if err != nil {
					t.Error(err)
					return
				}
				if string(result) != want {
					t.Errorf("got %s, want %s", result, want)
				}
			})
		}
	}
	group.Wait()
}

func TestReentrantCall(t *testing.T) {
	t.Parallel()
	endA, endB := newPipes()
	var connA, connB *Conn
	connA = newConn(t, endA, echoHandler(func() *Conn { return connA }))
	connB = newConn(t, endB, &funcHandler{
		conn: func() *Conn { return connB },
		request: func(ctx context.Context, request *Request) (jsontext.Value, *Error) {

			result, err := connB.CallRaw(ctx, "echo", jsontext.Value(`{"inner":true}`))
			if err != nil {
				return nil, &Error{Code: CodeInternalError, Message: err.Error()}
			}
			return result, nil
		},
	})
	result, err := connA.CallRaw(withTimeout(t), "outer", jsontext.Value(`{}`))
	if err != nil {
		t.Fatal(err)
	}
	if string(result) != `{"inner":true}` {
		t.Fatalf("got %s", result)
	}
}

func TestResponseWaitsForEarlierNotifications(t *testing.T) {
	t.Parallel()
	endA, endB := newPipes()
	var handled atomic.Int64
	var connA, connB *Conn
	connA = newConn(t, endA, &funcHandler{
		conn: func() *Conn { return connA },
		notification: func(context.Context, *Request) {
			runtime.Gosched()
			handled.Add(1)
		},
	})
	connB = newConn(t, endB, &funcHandler{
		conn: func() *Conn { return connB },
		request: func(ctx context.Context, _ *Request) (jsontext.Value, *Error) {
			for range 200 {
				if err := connB.Notify(ctx, "update", jsontext.Value(`{}`)); err != nil {
					return nil, &Error{Code: CodeInternalError, Message: err.Error()}
				}
			}
			return jsontext.Value(`{}`), nil
		},
	})
	if _, err := connA.CallRaw(withTimeout(t), "resume", jsontext.Value(`{}`)); err != nil {
		t.Fatal(err)
	}
	if got := handled.Load(); got != 200 {
		t.Fatalf("call returned after %d of 200 notifications", got)
	}
}

func TestReceiveOrder(t *testing.T) {
	t.Parallel()
	endA, endB := newPipes()
	var mutex sync.Mutex
	var order []string
	record := func(name string) {
		mutex.Lock()
		order = append(order, name)
		mutex.Unlock()
	}
	var connB *Conn
	connB = newConn(t, endB, &funcHandler{
		conn:         func() *Conn { return connB },
		notification: func(_ context.Context, request *Request) { record(request.Method) },
		admit:        func(_ context.Context, request *Request) { record(request.Method) },
		request: func(context.Context, *Request) (jsontext.Value, *Error) {
			return jsontext.Value(`{}`), nil
		},
	})
	connA := newConn(t, endA, nil)
	ctx := withTimeout(t)
	var want []string
	var calls []*Call
	for index := range 50 {
		name := fmt.Sprintf("m%d", index)
		want = append(want, name)
		if index%3 == 0 {
			if err := connA.Notify(ctx, name, nil); err != nil {
				t.Fatal(err)
			}
			continue
		}
		call, err := connA.Request(ctx, name, nil)
		if err != nil {
			t.Fatal(err)
		}
		calls = append(calls, call)
	}
	for _, call := range calls {
		if _, err := call.Await(ctx); err != nil {
			t.Fatal(err)
		}
	}
	mutex.Lock()
	defer mutex.Unlock()
	if strings.Join(order, ",") != strings.Join(want, ",") {
		t.Fatalf("order\ngot:  %v\nwant: %v", order, want)
	}
}

func TestCancelOutgoingCall(t *testing.T) {
	t.Parallel()
	endA, endB := newPipes()
	sawCancel := make(chan struct{})
	var connB *Conn
	connB = newConn(t, endB, &funcHandler{
		conn: func() *Conn { return connB },
		request: func(ctx context.Context, _ *Request) (jsontext.Value, *Error) {
			<-ctx.Done()
			close(sawCancel)
			return nil, &Error{Code: CodeRequestCancelled, Message: "Request cancelled"}
		},
	})
	connA := newConn(t, endA, nil)
	ctx, cancel := context.WithCancel(withTimeout(t))
	call, err := connA.Request(ctx, "slow", nil)
	if err != nil {
		t.Fatal(err)
	}
	cancel()
	if _, err := call.Await(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v, want context.Canceled", err)
	}
	call.Cancel()
	select {
	case <-sawCancel:
	case <-time.After(testTimeout):
		t.Fatal("the handler context was not cancelled")
	}

	_, err = call.Await(withTimeout(t))
	var rpcError *Error
	if !errors.As(err, &rpcError) || rpcError.Code != CodeRequestCancelled {
		t.Fatalf("got %v, want -32800", err)
	}
}

func TestCancelOutgoingCallSendsOneCancel(t *testing.T) {
	t.Parallel()
	endA, endB := newPipes()
	connA := newConn(t, endA, nil)
	lines := make(chan string, 16)
	go func() {
		scanner := bufio.NewScanner(endB)
		for scanner.Scan() {
			lines <- scanner.Text()
		}
		close(lines)
	}()
	ctx, cancel := context.WithCancel(withTimeout(t))
	call, err := connA.Request(ctx, "slow", nil)
	if err != nil {
		t.Fatal(err)
	}
	if request := <-lines; !strings.Contains(request, `"method":"slow"`) {
		t.Fatalf("got %s", request)
	}
	call.Cancel()
	cancel()
	if _, err := call.Await(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v, want context.Canceled", err)
	}
	call.Cancel()
	if _, err := connA.Request(withTimeout(t), "after", nil); err != nil {
		t.Fatal(err)
	}
	cancels := 0
	for line := range lines {
		if strings.Contains(line, `"method":"after"`) {
			break
		}
		if strings.Contains(line, `"method":"$/cancel_request"`) {
			cancels++
		}
	}
	if cancels != 1 {
		t.Fatalf("sent %d $/cancel_request messages, want 1", cancels)
	}
}

func TestHandlerWaitingOnPeerReturnsAtEOF(t *testing.T) {
	t.Parallel()
	endA, endB := newPipes()
	handlerErr := make(chan error, 1)
	inHandler := make(chan struct{})
	var connA *Conn
	connA = newConn(t, endA, &funcHandler{
		conn: func() *Conn { return connA },
		request: func(context.Context, *Request) (jsontext.Value, *Error) {
			close(inHandler)

			_, err := connA.CallRaw(context.Background(), "permission", nil)
			handlerErr <- err
			return nil, nil
		},
	})
	connB := New(NewStream(endB), Options{Handler: &replyCapture{replies: make(chan Reply, 1)}})
	connB.Start()
	if _, err := connB.Request(withTimeout(t), "prompt", nil); err != nil {
		t.Fatal(err)
	}
	<-inHandler
	if err := connB.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-handlerErr:
		if !errors.Is(err, ErrClosed) {
			t.Fatalf("got %v, want ErrClosed", err)
		}
	case <-time.After(testTimeout):
		t.Fatal("the handler is still waiting for the peer")
	}
	done := make(chan error, 1)
	go func() { done <- connA.Wait() }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Wait: %v", err)
		}
	case <-time.After(testTimeout):
		t.Fatal("Wait did not return")
	}
}

func TestBlockingCallFromNotificationHandler(t *testing.T) {
	t.Parallel()
	endA, endB := newPipes()
	result := make(chan error, 1)
	var connA *Conn
	connA = newConn(t, endA, &funcHandler{
		conn: func() *Conn { return connA },
		notification: func(ctx context.Context, _ *Request) {
			_, err := connA.CallRaw(ctx, "echo", nil)
			result <- err
		},
	})
	connB := newConn(t, endB, nil)
	if err := connB.Notify(withTimeout(t), "update", nil); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-result:
		if !errors.Is(err, ErrBlockingCall) {
			t.Fatalf("got %v, want ErrBlockingCall", err)
		}
	case <-time.After(testTimeout):
		t.Fatal("deadlock")
	}
}

func TestPendingCallsFailWhenPeerCloses(t *testing.T) {
	t.Parallel()
	endA, endB := newPipes()
	connA := newConn(t, endA, nil)
	connB := New(NewStream(endB), Options{Handler: &replyCapture{replies: make(chan Reply, 1)}})
	connB.Start()
	call, err := connA.Request(withTimeout(t), "never", nil)
	if err != nil {
		t.Fatal(err)
	}
	_ = connB.Close()
	if _, err := call.Await(withTimeout(t)); !errors.Is(err, ErrClosed) {
		t.Fatalf("got %v, want ErrClosed", err)
	}

	after, err := connA.Request(withTimeout(t), "after", nil)
	if err == nil {
		_, err = after.Await(withTimeout(t))
	}
	if !errors.Is(err, ErrClosed) {
		t.Fatalf("request after close: got %v, want ErrClosed", err)
	}
}

func TestNotificationsBeforeEOFAreHandled(t *testing.T) {
	t.Parallel()
	endA, endB := newPipes()
	var handled atomic.Int64
	var connA *Conn
	connA = newConn(t, endA, &funcHandler{
		conn:         func() *Conn { return connA },
		notification: func(context.Context, *Request) { handled.Add(1) },
	})
	go func() {

		for range 50 {
			_, _ = io.WriteString(endB, `{"jsonrpc":"2.0","method":"update","params":{}}`+"\n")
		}
		_ = endB.Close()
	}()
	if err := connA.Wait(); err != nil {
		t.Fatal(err)
	}
	if got := handled.Load(); got != 50 {
		t.Fatalf("handled %d of 50 notifications", got)
	}
}

type rawPeer struct {
	t       *testing.T
	end     *pipeEnd
	scanner *bufio.Scanner
}

func newRawPeer(t *testing.T, handler Handler) (*rawPeer, *Conn) {
	t.Helper()
	endA, endB := newPipes()
	conn := newConn(t, endA, handler)
	scanner := bufio.NewScanner(endB)
	scanner.Buffer(nil, 1<<20)
	t.Cleanup(func() { _ = endB.Close() })
	return &rawPeer{t: t, end: endB, scanner: scanner}, conn
}

func (p *rawPeer) send(line string) {
	p.t.Helper()
	if _, err := io.WriteString(p.end, line); err != nil {
		p.t.Fatal(err)
	}
}

func (p *rawPeer) receive() string {
	p.t.Helper()
	lines := make(chan string, 1)
	go func() {
		if p.scanner.Scan() {
			lines <- p.scanner.Text()
			return
		}
		close(lines)
	}()
	select {
	case line, ok := <-lines:
		if !ok {
			p.t.Fatalf("no message: %v", p.scanner.Err())
		}
		return line
	case <-time.After(testTimeout):
		p.t.Fatal("timed out waiting for a message")
		return ""
	}
}

func TestInvalidMessages(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name  string
		input string
		want  string
	}{
		{name: "parse error", input: "{nope\n", want: `{"jsonrpc":"2.0","id":null,"error":{"code":-32700,"message":"Parse error"}}`},
		{name: "invalid UTF-8", input: "{\"jsonrpc\":\"2.0\",\"method\":\"\xff\"}\n", want: `{"jsonrpc":"2.0","id":null,"error":{"code":-32700,"message":"Parse error"}}`},
		{name: "batch", input: `[{"jsonrpc":"2.0","id":1,"method":"a"}]` + "\n", want: `{"jsonrpc":"2.0","id":null,"error":{"code":-32600,"message":"Invalid request: batches are not supported"}}`},
		{name: "null id", input: `{"jsonrpc":"2.0","id":null,"method":"a"}` + "\n", want: `{"jsonrpc":"2.0","id":null,"error":{"code":-32600,"message":"Invalid request: id must be a string or an integer"}}`},
		{name: "fractional id", input: `{"jsonrpc":"2.0","id":1.5,"method":"a"}` + "\n", want: `{"jsonrpc":"2.0","id":null,"error":{"code":-32600,"message":"Invalid request: id must be a string or an integer"}}`},
		{name: "wrong version", input: `{"jsonrpc":"1.0","id":7,"method":"a"}` + "\n", want: `{"jsonrpc":"2.0","id":7,"error":{"code":-32600,"message":"Invalid request: jsonrpc must be \"2.0\""}}`},
		{name: "unknown method", input: `{"jsonrpc":"2.0","id":"x","method":"nope"}` + "\n", want: `{"jsonrpc":"2.0","id":"x","error":{"code":-32601,"message":"Method not found: nope"}}`},
		{name: "CRLF and blank lines", input: "\n\r\n" + `{"jsonrpc":"2.0","id":3,"method":"nope"}` + "\r\n", want: `{"jsonrpc":"2.0","id":3,"error":{"code":-32601,"message":"Method not found: nope"}}`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			peer, _ := newRawPeer(t, nil)
			peer.send(test.input)
			if got := peer.receive(); got != test.want {
				t.Fatalf("\ngot:  %s\nwant: %s", got, test.want)
			}

			peer.send(`{"jsonrpc":"2.0","id":99,"method":"after"}` + "\n")
			if got := peer.receive(); !strings.Contains(got, `"id":99`) {
				t.Fatalf("no answer after the invalid message: %s", got)
			}
		})
	}
}

func newLimitedPeer(t *testing.T, limit int) (*rawPeer, *Conn) {
	t.Helper()
	endA, endB := newPipes()
	conn := New(newLimitedStream(endA, limit), Options{})
	conn.Start()
	t.Cleanup(func() { _ = conn.Close() })
	t.Cleanup(func() { _ = endB.Close() })
	return &rawPeer{t: t, end: endB, scanner: bufio.NewScanner(endB)}, conn
}

func (p *rawPeer) sendOversized(line string) {
	go func() { _, _ = io.WriteString(p.end, line) }()
}

func (p *rawPeer) expectEnd() {
	p.t.Helper()
	ended := make(chan string, 1)
	go func() {
		if p.scanner.Scan() {
			ended <- p.scanner.Text()
			return
		}
		close(ended)
	}()
	select {
	case line, ok := <-ended:
		if ok {
			p.t.Fatalf("got %s, want the end of the connection", line)
		}
	case <-time.After(testTimeout):
		p.t.Fatal("the connection did not end")
	}
}

func waitConn(t *testing.T, conn *Conn) error {
	t.Helper()
	result := make(chan error, 1)
	go func() { result <- conn.Wait() }()
	select {
	case err := <-result:
		return err
	case <-time.After(testTimeout):
		t.Fatal("Wait did not return")
		return nil
	}
}

func TestOversizedMessageEndsConnection(t *testing.T) {
	t.Parallel()
	peer, conn := newLimitedPeer(t, 64)
	peer.sendOversized(`{"jsonrpc":"2.0","id":1,"method":"` + strings.Repeat("x", 200) + `"}` + "\n")
	if got := peer.receive(); got != `{"jsonrpc":"2.0","id":null,"error":{"code":-32600,"message":"Invalid request: message too large"}}` {
		t.Fatalf("got %s", got)
	}
	peer.expectEnd()
	if err := waitConn(t, conn); !errors.Is(err, ErrMessageTooLarge) {
		t.Fatalf("Wait: got %v, want ErrMessageTooLarge", err)
	}
}

func TestOversizedResponseFailsPendingCall(t *testing.T) {
	t.Parallel()
	peer, conn := newLimitedPeer(t, 64)
	call, err := conn.Request(context.Background(), "m", nil)
	if err != nil {
		t.Fatal(err)
	}
	if got := peer.receive(); !strings.Contains(got, `"id":1`) {
		t.Fatalf("request: %s", got)
	}
	peer.sendOversized(`{"jsonrpc":"2.0","id":1,"result":{"p":"` + strings.Repeat("x", 200) + `"}}` + "\n")
	if got := peer.receive(); !strings.Contains(got, `"id":null`) || !strings.Contains(got, `"code":-32600`) {
		t.Fatalf("got %s, want -32600 with id null", got)
	}
	select {
	case <-call.Done():
	case <-time.After(testTimeout):
		t.Fatal("the call is still pending")
	}
	if _, err := call.Await(context.Background()); !errors.Is(err, ErrClosed) || !errors.Is(err, ErrMessageTooLarge) {
		t.Fatalf("got %v, want ErrClosed and ErrMessageTooLarge", err)
	}
	peer.expectEnd()
}

func TestOversizedLineWithoutEnd(t *testing.T) {
	t.Parallel()
	peer, conn := newLimitedPeer(t, 64)
	peer.sendOversized(strings.Repeat("x", 1<<16))
	if got := peer.receive(); !strings.Contains(got, `"code":-32600`) {
		t.Fatalf("got %s", got)
	}
	if err := waitConn(t, conn); !errors.Is(err, ErrMessageTooLarge) {
		t.Fatalf("Wait: got %v, want ErrMessageTooLarge", err)
	}
}

type tooLargeTransport struct {
	written chan jsontext.Value
	closed  chan struct{}
	once    sync.Once
}

func (t *tooLargeTransport) ReadMessage() (jsontext.Value, error) {
	return nil, fmt.Errorf("frame: %w", ErrMessageTooLarge)
}

func (t *tooLargeTransport) WriteMessage(message jsontext.Value) error {
	t.written <- message
	return nil
}

func (t *tooLargeTransport) Close() error {
	t.once.Do(func() { close(t.closed) })
	return nil
}

func TestTransportMessageTooLarge(t *testing.T) {
	t.Parallel()
	transport := &tooLargeTransport{written: make(chan jsontext.Value, 1), closed: make(chan struct{})}
	conn := New(transport, Options{})
	conn.Start()
	err := waitConn(t, conn)
	if !errors.Is(err, ErrMessageTooLarge) || !strings.Contains(err.Error(), "frame") {
		t.Fatalf("Wait: got %v, want the transport error", err)
	}
	select {
	case message := <-transport.written:
		if !strings.Contains(string(message), `"code":-32600`) {
			t.Fatalf("got %s, want -32600", message)
		}
	default:
		t.Fatal("no -32600 diagnostic")
	}
	select {
	case <-transport.closed:
	default:
		t.Fatal("the transport is open")
	}
}

func TestStreamStopsAtLimit(t *testing.T) {
	t.Parallel()
	reader, writer := io.Pipe()
	t.Cleanup(func() { _ = writer.Close() })
	stream := newLimitedStream(&pipeEnd{Reader: reader, Writer: io.Discard, closers: []io.Closer{reader}}, 64)
	go func() { _, _ = io.WriteString(writer, strings.Repeat("x", 1<<16)) }()
	for range 2 {
		result := make(chan error, 1)
		go func() {
			_, err := stream.ReadMessage()
			result <- err
		}()
		select {
		case err := <-result:
			if !errors.Is(err, ErrMessageTooLarge) {
				t.Fatalf("got %v, want ErrMessageTooLarge", err)
			}
		case <-time.After(testTimeout):
			t.Fatal("the stream read past the limit")
		}
	}
}

func TestRequestIDs(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	var conn *Conn
	peer, connection := newRawPeer(t, &funcHandler{
		conn: func() *Conn { return conn },
		request: func(_ context.Context, request *Request) (jsontext.Value, *Error) {
			<-release
			return jsontext.Value(`{"method":"` + request.Method + `"}`), nil
		},
	})
	conn = connection

	peer.send(`{"jsonrpc":"2.0","id":1,"method":"number"}` + "\n")
	peer.send(`{"jsonrpc":"2.0","id":"1","method":"string"}` + "\n")

	peer.send(`{"jsonrpc":"2.0","id":1,"method":"duplicate"}` + "\n")
	if got := peer.receive(); got != `{"jsonrpc":"2.0","id":1,"error":{"code":-32600,"message":"Invalid request: request ID already in use"}}` {
		t.Fatalf("got %s", got)
	}
	close(release)
	got := map[string]bool{peer.receive(): true, peer.receive(): true}
	for _, want := range []string{
		`{"jsonrpc":"2.0","id":1,"result":{"method":"number"}}`,
		`{"jsonrpc":"2.0","id":"1","result":{"method":"string"}}`,
	} {
		if !got[want] {
			t.Errorf("missing %s in %v", want, got)
		}
	}
}

func TestCancelRequestFromPeer(t *testing.T) {
	t.Parallel()
	var conn *Conn
	peer, connection := newRawPeer(t, &funcHandler{
		conn: func() *Conn { return conn },
		request: func(ctx context.Context, _ *Request) (jsontext.Value, *Error) {
			<-ctx.Done()
			return nil, &Error{Code: CodeRequestCancelled, Message: "Request cancelled"}
		},
	})
	conn = connection

	peer.send(`{"jsonrpc":"2.0","method":"$/cancel_request","params":{"requestId":42}}` + "\n")
	peer.send(`{"jsonrpc":"2.0","id":"r1","method":"slow"}` + "\n")
	peer.send(`{"jsonrpc":"2.0","method":"$/cancel_request","params":{"requestId":"r1"}}` + "\n")
	if got := peer.receive(); got != `{"jsonrpc":"2.0","id":"r1","error":{"code":-32800,"message":"Request cancelled"}}` {
		t.Fatalf("got %s", got)
	}

	peer.send(`{"jsonrpc":"2.0","method":"$/cancel_request","params":{"requestId":"r1"}}` + "\n")
	peer.send(`{"jsonrpc":"2.0","id":5,"method":"slow"}` + "\n")
	peer.send(`{"jsonrpc":"2.0","method":"$/cancel_request","params":{"requestId":5}}` + "\n")
	if got := peer.receive(); !strings.Contains(got, `"id":5`) {
		t.Fatalf("got %s, want the answer to request 5", got)
	}
}

func TestReplyOnlyOnce(t *testing.T) {
	t.Parallel()
	replies := make(chan Reply, 1)
	handler := &replyCapture{replies: replies}
	endA, endB := newPipes()
	conn := New(NewStream(endA), Options{Handler: handler})
	conn.Start()
	t.Cleanup(func() { _ = conn.Close() })
	raw := &rawPeer{t: t, end: endB, scanner: bufio.NewScanner(endB)}
	t.Cleanup(func() { _ = endB.Close() })
	raw.send(`{"jsonrpc":"2.0","id":1,"method":"m"}` + "\n")
	reply := <-replies
	if err := reply(jsontext.Value(`{}`), nil); err != nil {
		t.Fatal(err)
	}
	if err := reply(jsontext.Value(`{}`), nil); err == nil {
		t.Fatal("second reply succeeded")
	}
	if got := raw.receive(); got != `{"jsonrpc":"2.0","id":1,"result":{}}` {
		t.Fatalf("got %s", got)
	}
}

type replyCapture struct {
	replies chan Reply
}

func (*replyCapture) Notification(context.Context, *Request) {}

func (h *replyCapture) Request(_ context.Context, _ *Request, reply Reply) {
	h.replies <- reply
}

func TestConcurrentWritesAreFramed(t *testing.T) {
	t.Parallel()
	endA, endB := newPipes()
	conn := newConn(t, endA, nil)
	t.Cleanup(func() { _ = endB.Close() })
	payload := strings.Repeat("y", 64<<10)
	const senders, perSender = 8, 20
	go func() {
		var group sync.WaitGroup
		for sender := range senders {
			group.Go(func() {
				for index := range perSender {
					text := fmt.Sprintf(`{"sender":%d,"index":%d,"payload":%q}`, sender, index, payload)
					if err := conn.Notify(context.Background(), "big", jsontext.Value(text)); err != nil {
						t.Error(err)
						return
					}
				}
			})
		}
		group.Wait()
	}()
	scanner := bufio.NewScanner(endB)
	scanner.Buffer(nil, 1<<20)
	for range senders * perSender {
		if !scanner.Scan() {
			t.Fatalf("scan: %v", scanner.Err())
		}
		if !jsontext.Value(scanner.Bytes()).IsValid() {
			t.Fatalf("invalid line of %d bytes", len(scanner.Bytes()))
		}
	}
}

type blockingTransport struct {
	writeStarted chan struct{}
	closed       chan struct{}
	once         sync.Once
}

func (b *blockingTransport) Read([]byte) (int, error) {
	<-b.closed
	return 0, io.EOF
}

func (b *blockingTransport) Write([]byte) (int, error) {
	select {
	case b.writeStarted <- struct{}{}:
	default:
	}
	<-b.closed
	return 0, io.ErrClosedPipe
}

func (b *blockingTransport) Close() error {
	b.once.Do(func() { close(b.closed) })
	return nil
}

func TestCloseWithBlockedWrite(t *testing.T) {
	t.Parallel()
	transport := &blockingTransport{writeStarted: make(chan struct{}, 1), closed: make(chan struct{})}
	conn := New(NewStream(transport), Options{})
	conn.Start()
	go func() { _ = conn.Notify(context.Background(), "big", jsontext.Value(`{"x":1}`)) }()
	<-transport.writeStarted
	closed := make(chan error, 1)
	go func() { closed <- conn.Close() }()
	select {
	case err := <-closed:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(testTimeout):
		t.Fatal("Close blocked on a write")
	}
}

func TestErrorResponseWithNullIDIsNotAnswered(t *testing.T) {
	t.Parallel()
	peer, _ := newRawPeer(t, nil)
	peer.send(`{"jsonrpc":"2.0","id":null,"error":{"code":-32700,"message":"Parse error"}}` + "\n")
	peer.send(`{"jsonrpc":"2.0","id":7,"result":{}}` + "\n")
	peer.send(`{"jsonrpc":"2.0","id":8,"method":"next"}` + "\n")
	if got := peer.receive(); !strings.Contains(got, `"id":8`) {
		t.Fatalf("the first message is %s, want the answer to request 8", got)
	}
}

func TestAwaitReportsWriteFailure(t *testing.T) {
	t.Parallel()
	endA, endB := newPipes()
	conn := newConn(t, endA, nil)

	_ = endB.closers[0].Close()
	call, err := conn.Request(withTimeout(t), "m", nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := call.Await(withTimeout(t)); !errors.Is(err, ErrClosed) {
		t.Fatalf("got %v, want ErrClosed", err)
	}
}

func TestConcurrentAwaitSeesWriteFailure(t *testing.T) {
	t.Parallel()
	endA, endB := newPipes()
	conn := newConn(t, endA, nil)
	_ = endB.closers[0].Close()
	call, err := conn.Request(withTimeout(t), "m", nil)
	if err != nil {
		t.Fatal(err)
	}
	results := make(chan error, 2)
	for range 2 {
		go func() {
			_, err := call.Await(withTimeout(t))
			results <- err
		}()
	}
	for range 2 {
		if err := <-results; !errors.Is(err, ErrClosed) {
			t.Fatalf("got %v, want ErrClosed", err)
		}
	}
}

type observedOutcomes struct {
	outcomes chan error
}

func newObservedOutcomes() *observedOutcomes {
	return &observedOutcomes{outcomes: make(chan error, 4)}
}

func (o *observedOutcomes) onResponse(_ jsontext.Value, err error) {
	o.outcomes <- err
}

func (o *observedOutcomes) next(t *testing.T) error {
	t.Helper()
	select {
	case err := <-o.outcomes:
		return err
	case <-time.After(testTimeout):
		t.Fatal("onResponse did not run")
		return nil
	}
}

func (o *observedOutcomes) none(t *testing.T) {
	t.Helper()
	select {
	case err := <-o.outcomes:
		t.Fatalf("onResponse ran again with %v", err)
	default:
	}
}

func TestObservedCallSeesLateResponse(t *testing.T) {
	t.Parallel()
	peer, conn := newRawPeer(t, nil)
	observed := newObservedOutcomes()
	call, err := conn.RequestObserved(withTimeout(t), "m", nil, observed.onResponse)
	if err != nil {
		t.Fatal(err)
	}
	peer.receive()
	ctx, cancel := context.WithCancel(withTimeout(t))
	cancel()
	if _, err := call.Await(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v, want context.Canceled", err)
	}
	call.Abandon()
	peer.send(`{"jsonrpc":"2.0","id":1,"result":{}}` + "\n")
	if err := observed.next(t); err != nil {
		t.Fatalf("got %v, want the late result", err)
	}
	observed.none(t)
}

func TestObservedCallSeesEndOfInput(t *testing.T) {
	t.Parallel()
	peer, conn := newRawPeer(t, nil)
	observed := newObservedOutcomes()
	call, err := conn.RequestObserved(withTimeout(t), "m", nil, observed.onResponse)
	if err != nil {
		t.Fatal(err)
	}
	peer.receive()
	call.Abandon()
	_ = peer.end.Close()
	if err := observed.next(t); !errors.Is(err, ErrClosed) {
		t.Fatalf("got %v, want ErrClosed", err)
	}
	observed.none(t)
}

func TestObservedCallSeesWriteFailure(t *testing.T) {
	t.Parallel()
	endA, endB := newPipes()
	conn := newConn(t, endA, nil)
	_ = endB.closers[0].Close()
	observed := newObservedOutcomes()
	call, err := conn.RequestObserved(withTimeout(t), "m", nil, observed.onResponse)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := call.Await(withTimeout(t)); !errors.Is(err, ErrClosed) {
		t.Fatalf("got %v, want ErrClosed", err)
	}
	if err := observed.next(t); !errors.Is(err, ErrClosed) {
		t.Fatalf("got %v, want ErrClosed", err)
	}
	_ = endB.Close()
	_ = conn.Wait()
	observed.none(t)
}

func TestObservedCallSeesWriteFailureWithoutWaiter(t *testing.T) {
	t.Parallel()
	endA, endB := newPipes()
	conn := newConn(t, endA, nil)
	_ = endB.closers[0].Close()
	observed := newObservedOutcomes()
	if _, err := conn.RequestObserved(withTimeout(t), "m", nil, observed.onResponse); err != nil {
		t.Fatal(err)
	}
	if err := observed.next(t); !errors.Is(err, ErrClosed) {
		t.Fatalf("got %v, want ErrClosed", err)
	}
	observed.none(t)
}

type failingTransport struct {
	readErr  error
	closeErr error
}

func (f *failingTransport) Read([]byte) (int, error)     { return 0, f.readErr }
func (*failingTransport) Write(data []byte) (int, error) { return len(data), nil }
func (f *failingTransport) Close() error                 { return f.closeErr }

func TestWaitReturnsReadAndCloseErrors(t *testing.T) {
	t.Parallel()
	readErr, closeErr := errors.New("read failed"), errors.New("close failed")
	conn := New(NewStream(&failingTransport{readErr: readErr, closeErr: closeErr}), Options{})
	conn.Start()
	err := conn.Wait()
	if !errors.Is(err, readErr) || !errors.Is(err, closeErr) {
		t.Fatalf("Wait: got %v, want both the read error and the close error", err)
	}
}

func TestWaitReturnsCloseErrorAfterEndOfInput(t *testing.T) {
	t.Parallel()
	closeErr := errors.New("close failed")
	conn := New(NewStream(&failingTransport{readErr: io.EOF, closeErr: closeErr}), Options{})
	conn.Start()
	if err := conn.Wait(); err != closeErr {
		t.Fatalf("Wait: got %v, want %v", err, closeErr)
	}
}
