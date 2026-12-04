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

// testTimeout bounds waits that should finish at once. It is a failure
// guard, not a synchronization method.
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

// newPipes returns two connected bidirectional pipe ends.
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

// funcHandler adapts functions to Handler. Request runs its function in a
// goroutine started with Conn.Go and replies with its result.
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
			// The handler of A's request calls A and waits for the answer.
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

// TestResponseWaitsForEarlierNotifications checks the barrier: a call
// returns only after the notifications received before its response were
// handled.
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

// TestReceiveOrder checks that requests are admitted and notifications are
// handled in receive order.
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
	// The peer still answers, and Await returns its response.
	_, err = call.Await(withTimeout(t))
	var rpcError *Error
	if !errors.As(err, &rpcError) || rpcError.Code != CodeRequestCancelled {
		t.Fatalf("got %v, want -32800", err)
	}
}

// TestHandlerWaitingOnPeerReturnsAtEOF is a regression test for a deadlock
// in other Go SDKs: a handler that waits for the peer must return when the
// peer goes away.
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
			// Wait with a context that is never cancelled.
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
	// A request after the peer closed fails: at once, or when it is awaited,
	// depending on whether the end of input was already seen.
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
		// Write the messages and close at once, like a peer that exits.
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

// rawPeer is the other end of a connection, driven with raw lines.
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
			// The connection stays open after an invalid message.
			peer.send(`{"jsonrpc":"2.0","id":99,"method":"after"}` + "\n")
			if got := peer.receive(); !strings.Contains(got, `"id":99`) {
				t.Fatalf("no answer after the invalid message: %s", got)
			}
		})
	}
}

func TestOversizedMessage(t *testing.T) {
	t.Parallel()
	endA, endB := newPipes()
	conn := New(newLimitedStream(endA, 64), Options{})
	conn.Start()
	t.Cleanup(func() { _ = conn.Close() })
	t.Cleanup(func() { _ = endB.Close() })
	peer := &rawPeer{t: t, end: endB, scanner: bufio.NewScanner(endB)}
	peer.send(`{"jsonrpc":"2.0","id":1,"method":"` + strings.Repeat("x", 200) + `"}` + "\n")
	if got := peer.receive(); !strings.Contains(got, `"code":-32600`) || !strings.Contains(got, `"id":null`) {
		t.Fatalf("got %s", got)
	}
	peer.send(`{"jsonrpc":"2.0","id":2,"method":"small"}` + "\n")
	if got := peer.receive(); !strings.Contains(got, `"id":2`) {
		t.Fatalf("got %s", got)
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
	// 1 and "1" are different IDs; both are in flight at the same time.
	peer.send(`{"jsonrpc":"2.0","id":1,"method":"number"}` + "\n")
	peer.send(`{"jsonrpc":"2.0","id":"1","method":"string"}` + "\n")
	// A second request with an ID in flight is rejected.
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
	// Unknown IDs are ignored: no response.
	peer.send(`{"jsonrpc":"2.0","method":"$/cancel_request","params":{"requestId":42}}` + "\n")
	peer.send(`{"jsonrpc":"2.0","id":"r1","method":"slow"}` + "\n")
	peer.send(`{"jsonrpc":"2.0","method":"$/cancel_request","params":{"requestId":"r1"}}` + "\n")
	if got := peer.receive(); got != `{"jsonrpc":"2.0","id":"r1","error":{"code":-32800,"message":"Request cancelled"}}` {
		t.Fatalf("got %s", got)
	}
	// A cancel for the answered request is ignored too.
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

// TestConcurrentWritesAreFramed sends large notifications from many
// goroutines and checks that every line is one valid message.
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

// blockingTransport blocks every Write until it is closed, like a pipe
// whose reader stopped reading. Reads block until it is closed too.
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

// TestCloseWithBlockedWrite is a regression test: Close must not wait for a
// write that blocks because the peer does not read.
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

// TestErrorResponseWithNullIDIsNotAnswered is a regression test: an error
// response with id null must not get a response, or two peers answer each
// other forever.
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
	// Close the peer's reading side: writes fail.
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

// observedOutcomes records the outcomes that an onResponse function sees.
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

// TestObservedCallSeesLateResponse: onResponse of an abandoned call sees
// the response that arrives after the caller stopped waiting.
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

// TestObservedCallSeesEndOfInput: onResponse of an abandoned call sees the
// end of the connection when no response arrives.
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

// TestObservedCallSeesWriteFailure: onResponse sees a failed write once.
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

// TestObservedCallSeesWriteFailureWithoutWaiter: onResponse sees a failed
// write when nobody waits for the call and input is still open.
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
