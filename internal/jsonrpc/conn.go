package jsonrpc

import (
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"
)

// Options configures a Conn.
type Options struct {
	// Handler handles incoming requests and notifications. It is required.
	Handler Handler
	// Logger receives protocol problems that have no other place to go,
	// such as responses with an unknown ID. Nil discards them.
	Logger *slog.Logger
	// DrainTimeout bounds how long Wait waits for queued messages to be
	// written. Zero means DefaultDrainTimeout.
	DrainTimeout time.Duration
}

// DefaultDrainTimeout is the default Options.DrainTimeout.
const DefaultDrainTimeout = 5 * time.Second

// Conn is one JSON-RPC connection. Create it with New and start it with
// Start.
type Conn struct {
	handler      Handler
	logger       *slog.Logger
	transport    Transport
	drainTimeout time.Duration

	writer *writer

	// ordered carries messages from the read goroutine to the ordered
	// goroutine. It is unbuffered: the read goroutine waits while a handler
	// runs, which gives backpressure to the peer.
	ordered chan orderedItem

	nextID atomic.Int64

	mutex   sync.Mutex
	pending map[ID]*Call
	// abandoned are calls whose caller stopped waiting. The peer still
	// answers them, and that answer is dropped without a warning.
	abandoned map[ID]struct{}
	incoming  map[ID]*incomingRequest
	inputEnd  bool  // the read goroutine stopped
	closing   bool  // Close was called
	readErr   error // why the read goroutine stopped; nil for EOF or Close

	// connCtx is cancelled when the input ends or Close is called. Every
	// incoming request context derives from it.
	connCtx    context.Context
	connCancel context.CancelFunc

	inputDone chan struct{} // closed when the ordered goroutine handled the end of input
	handlers  sync.WaitGroup
	loops     sync.WaitGroup
	// failures are the goroutines that complete calls whose write failed.
	failures  sync.WaitGroup
	closeOnce sync.Once
	closeErr  error
}

type orderedKind uint8

const (
	orderedRequest orderedKind = iota + 1
	orderedNotification
	orderedResponse
	orderedEnd
)

type orderedItem struct {
	kind     orderedKind
	request  *Request
	incoming *incomingRequest
	call     *Call
	result   jsontext.Value
	rpcError *Error
	// err is a local failure of call, such as a failed write.
	err error
}

type incomingRequest struct {
	id       ID
	ctx      context.Context
	cancel   context.CancelFunc
	answered atomic.Bool
	// scoped are the calls made for this request with RequestFor. The
	// reply cancels the pending ones before it is written. Guarded by the
	// Conn's mutex.
	scoped map[*Call]struct{}
}

// New creates a connection over transport. Call Start to start it. Close
// and Wait close the transport.
func New(transport Transport, options Options) *Conn {
	if options.Handler == nil {
		options.Handler = noHandler{}
	}
	logger := options.Logger
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	if options.DrainTimeout <= 0 {
		options.DrainTimeout = DefaultDrainTimeout
	}
	connCtx, connCancel := context.WithCancel(context.Background())
	conn := &Conn{
		handler:      options.Handler,
		logger:       logger,
		transport:    transport,
		drainTimeout: options.DrainTimeout,
		writer:       newWriter(transport),
		ordered:      make(chan orderedItem),
		pending:      map[ID]*Call{},
		abandoned:    map[ID]struct{}{},
		incoming:     map[ID]*incomingRequest{},
		connCtx:      connCtx,
		connCancel:   connCancel,
		inputDone:    make(chan struct{}),
	}
	return conn
}

// Start starts the connection's goroutines. Call it once, after the
// handler can use the connection.
func (c *Conn) Start() {
	c.loops.Go(c.readLoop)
	c.loops.Go(c.orderedLoop)
	c.loops.Go(c.writer.run)
}

// Go runs fn in a goroutine that Wait and Close wait for.
func (c *Conn) Go(fn func()) {
	c.handlers.Go(fn)
}

// InputDone returns a channel that is closed when the input has ended and
// every message received before the end was handled.
func (c *Conn) InputDone() <-chan struct{} {
	return c.inputDone
}

// Context returns a context that is cancelled when the input ends or the
// connection is closed.
func (c *Conn) Context() context.Context {
	return c.connCtx
}

// Wait waits until the input ends, then until the goroutines started with
// Go return and the queued messages are written (for at most the drain
// timeout), and then closes the connection and waits for its goroutines.
// It returns the read error, or nil when the input ended cleanly or Close
// was called. Do not call it from a handler.
func (c *Conn) Wait() error {
	<-c.inputDone
	c.handlers.Wait()
	c.writer.drain(c.drainTimeout)
	closeErr := c.shutdown()
	c.loops.Wait()
	// Calls whose write failed are completed before Wait returns.
	c.failures.Wait()
	c.mutex.Lock()
	readErr := c.readErr
	c.mutex.Unlock()
	if readErr != nil {
		return readErr
	}
	return closeErr
}

// Close closes the connection at once: queued messages that are not yet
// written are dropped, pending calls fail with ErrClosed, and incoming
// requests are cancelled. Close does not wait for handlers, so a handler
// can call it. Use Wait to wait for the connection's goroutines.
func (c *Conn) Close() error {
	c.mutex.Lock()
	c.closing = true
	c.mutex.Unlock()
	return c.shutdown()
}

// shutdown cancels the connection, stops the writer and closes the
// transport, once. Closing the transport interrupts a Write that blocks on
// a peer that does not read, and the read goroutine.
func (c *Conn) shutdown() error {
	c.closeOnce.Do(func() {
		c.connCancel()
		c.writer.requestStop()
		c.closeErr = c.transport.Close()
	})
	c.writer.join(c.drainTimeout)
	return c.closeErr
}

// Call is an outgoing request that waits for its response.
type Call struct {
	conn    *Conn
	id      ID
	method  string
	ordered bool
	done    chan struct{}
	result  jsontext.Value
	err     error

	// writeDone is closed when the request was written or failed to be
	// written; writeErr is set before it closes on failure.
	writeDone chan struct{}
	writeErr  error
	// onResponse, when set, runs on the ordered goroutine with the outcome,
	// before Await returns it.
	onResponse func(result jsontext.Value, err error)
}

// complete records the outcome of the call and wakes its waiters. It runs
// on the ordered goroutine.
func (call *Call) complete(result jsontext.Value, err error) {
	call.result, call.err = result, err
	if call.onResponse != nil {
		call.onResponse(result, err)
	}
	close(call.done)
}

// ID returns the request ID.
func (call *Call) ID() ID {
	return call.id
}

// Request queues a request and returns at once; the message is written in
// queue order. params must be a JSON object, or nil or null to leave
// params out.
// Once Request returns a Call, the request may reach the peer, so the
// caller handles its outcome with Await, Cancel and Abandon.
func (c *Conn) Request(ctx context.Context, method string, params jsontext.Value) (*Call, error) {
	return c.RequestObserved(ctx, method, params, nil)
}

// RequestObserved is Request with a function that runs on the ordered
// goroutine with the outcome, in receive order with the notifications. It
// must not block.
func (c *Conn) RequestObserved(ctx context.Context, method string, params jsontext.Value, onResponse func(jsontext.Value, error)) (*Call, error) {
	return c.request(ctx, method, params, onResponse, nil)
}

// RequestFor is Request for a call that belongs to the incoming request of
// ctx, a context that the handler of that request received or derived
// from it. The reply to the incoming request first sends $/cancel_request
// for each of these calls that is still pending, so the peer sees the
// cancellations before the reply. It fails with ErrNoIncomingRequest when
// ctx has no incoming request, and with ErrRequestAnswered when that
// request is already answered.
func (c *Conn) RequestFor(ctx context.Context, method string, params jsontext.Value) (*Call, error) {
	incoming, ok := ctx.Value(incomingKey{}).(*incomingRequest)
	if !ok || incoming == nil {
		return nil, ErrNoIncomingRequest
	}
	return c.request(ctx, method, params, nil, incoming)
}

func (c *Conn) request(ctx context.Context, method string, params jsontext.Value, onResponse func(jsontext.Value, error), scope *incomingRequest) (*Call, error) {
	call := &Call{
		onResponse: onResponse,
		conn:       c,
		id:         NumberID(c.nextID.Add(1)),
		method:     method,
		ordered:    isOrdered(ctx),
		done:       make(chan struct{}),
		writeDone:  make(chan struct{}),
	}
	message, err := encodeRequest(call.id, method, params)
	if err != nil {
		return nil, err
	}
	c.mutex.Lock()
	defer c.mutex.Unlock()
	if c.inputEnd || c.closing {
		return nil, ErrClosed
	}
	if scope != nil && scope.answered.Load() {
		return nil, ErrRequestAnswered
	}
	if !c.writer.enqueue(message, call.recordWrite) {
		return nil, ErrClosed
	}
	c.pending[call.id] = call
	if scope != nil {
		if scope.scoped == nil {
			scope.scoped = map[*Call]struct{}{}
		}
		scope.scoped[call] = struct{}{}
	}
	return call, nil
}

// Await waits for the response. A JSON-RPC error response is returned as
// an *Error. When ctx is done first, Await returns ctx.Err() and the call
// stays pending: use Cancel to tell the peer. When the request cannot be
// written, Await returns an error that matches ErrClosed.
func (call *Call) Await(ctx context.Context) (jsontext.Value, error) {
	if call.ordered || isOrdered(ctx) {
		select {
		case <-call.done:
		default:
			return nil, ErrBlockingCall
		}
	}
	writeDone := call.writeDone
	for {
		select {
		case <-call.done:
			return call.result, call.err
		case <-writeDone:
			if call.writeErr != nil {
				// recordWrite completes the call through the ordered
				// goroutine.
				return nil, call.writeErr
			}
			// Written: wait for the response only. Every waiter sees the
			// closed channel, so none misses a write failure.
			writeDone = nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

// recordWrite is called by the writer with the result of the write. A
// failed write completes the call, also when nobody waits for it.
func (call *Call) recordWrite(err error) {
	if err != nil {
		call.writeErr = fmt.Errorf("jsonrpc: write: %w", errors.Join(ErrClosed, err))
		call.conn.failures.Go(func() { call.conn.failWrite(call) })
	}
	close(call.writeDone)
}

// Done returns a channel that is closed when the response arrives or the
// connection ends.
func (call *Call) Done() <-chan struct{} {
	return call.done
}

// Cancel sends $/cancel_request for the call without waiting. The call
// stays pending until the peer answers; the peer must still answer.
func (call *Call) Cancel() {
	select {
	case <-call.done:
		return
	default:
	}
	message, err := encodeCancel(call.id)
	if err != nil {
		return
	}
	call.conn.writer.enqueue(message, nil)
}

// Abandon removes the call from the pending calls. A response that arrives
// later is ignored. A call with an onResponse function stays pending, so
// that the function sees the late response or the end of the connection.
func (call *Call) Abandon() {
	if call.onResponse != nil {
		return
	}
	conn := call.conn
	conn.mutex.Lock()
	defer conn.mutex.Unlock()
	if _, pending := conn.pending[call.id]; pending {
		delete(conn.pending, call.id)
		conn.abandoned[call.id] = struct{}{}
	}
}

// CallRaw sends a request and waits for its response. When ctx is done
// first, it sends $/cancel_request, abandons the call, and returns
// ctx.Err().
func (c *Conn) CallRaw(ctx context.Context, method string, params jsontext.Value) (jsontext.Value, error) {
	if isOrdered(ctx) {
		return nil, ErrBlockingCall
	}
	call, err := c.Request(ctx, method, params)
	if err != nil {
		return nil, err
	}
	result, err := call.Await(ctx)
	if err != nil && ctx.Err() != nil && errors.Is(err, ctx.Err()) {
		call.Cancel()
		call.Abandon()
	}
	return result, err
}

// Notify sends a notification. It waits until the message is written,
// unless ctx belongs to an ordered handler, where it only queues it.
func (c *Conn) Notify(ctx context.Context, method string, params jsontext.Value) error {
	message, err := encodeNotification(method, params)
	if err != nil {
		return err
	}
	return c.send(ctx, message)
}

// NotifyQueued queues a notification and returns at once. The returned
// function waits until the message is written. Messages are written in
// the order they are queued, so a caller can order a notification before
// a reply by queueing both under one lock.
func (c *Conn) NotifyQueued(method string, params jsontext.Value) (func(context.Context) error, error) {
	message, err := encodeNotification(method, params)
	if err != nil {
		return nil, err
	}
	c.mutex.Lock()
	closing := c.closing
	c.mutex.Unlock()
	written := make(chan error, 1)
	if closing || !c.writer.enqueue(message, func(err error) { written <- err }) {
		return nil, ErrClosed
	}
	return func(ctx context.Context) error {
		if isOrdered(ctx) {
			return nil
		}
		select {
		case err := <-written:
			if err != nil {
				return fmt.Errorf("jsonrpc: write: %w", errors.Join(ErrClosed, err))
			}
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}, nil
}

// send writes a message. From an ordered handler it only queues it: the
// read goroutine is waiting for that handler, so waiting for the peer to
// read could deadlock both sides.
func (c *Conn) send(ctx context.Context, message []byte) error {
	c.mutex.Lock()
	closing := c.closing
	c.mutex.Unlock()
	if closing {
		return ErrClosed
	}
	if isOrdered(ctx) {
		c.writer.enqueue(message, nil)
		return nil
	}
	written := make(chan error, 1)
	if !c.writer.enqueue(message, func(err error) { written <- err }) {
		return ErrClosed
	}
	select {
	case err := <-written:
		if err != nil {
			// A connection that cannot be written is unusable.
			return fmt.Errorf("jsonrpc: write: %w", errors.Join(ErrClosed, err))
		}
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// failWrite completes a call whose request was not written. The goroutine
// that removes a call from the pending calls completes it, so it completes
// once. The completion goes through the ordered goroutine, in order with
// the other outcomes, or runs here when that goroutine has ended.
func (c *Conn) failWrite(call *Call) {
	c.mutex.Lock()
	_, pending := c.pending[call.id]
	delete(c.pending, call.id)
	c.mutex.Unlock()
	if !pending {
		return
	}
	select {
	case c.ordered <- orderedItem{kind: orderedResponse, call: call, err: call.writeErr}:
	case <-c.inputDone:
		call.complete(nil, call.writeErr)
	}
}

func (c *Conn) readLoop() {
	defer c.endInput()
	for {
		message, err := c.transport.ReadMessage()
		if errors.Is(err, ErrMessageTooLarge) {
			c.logger.Warn("jsonrpc: dropped a message over the size limit")
			c.replyError(ID{}, CodeInvalidRequest, "Invalid request: message too large")
			continue
		}
		if len(message) > 0 {
			c.handleLine(message)
		}
		if err != nil {
			if !errors.Is(err, io.EOF) {
				c.mutex.Lock()
				if !c.closing {
					c.readErr = fmt.Errorf("jsonrpc: read: %w", err)
				}
				c.mutex.Unlock()
			}
			return
		}
	}
}

func (c *Conn) handleLine(line []byte) {
	message, problem := parseMessage(line)
	if problem != nil {
		c.logger.Warn("jsonrpc: invalid message", slog.String("id", problem.id.String()), slog.String("error", problem.message))
		if !problem.isResponse {
			c.replyError(problem.id, problem.code, problem.message)
			return
		}
		// A response is never answered: two peers would answer each
		// other's error responses forever. When its ID is usable, the
		// call fails, so that the caller does not wait forever.
		if problem.id.IsValid() {
			c.completeCall(problem.id, nil, &Error{Code: CodeInternalError, Message: problem.message, invalidResponse: true})
		}
		return
	}
	switch {
	case message.method == MethodCancelRequest && !message.id.IsValid():
		c.cancelIncoming(message.params)
	case message.method != "" && message.id.IsValid():
		c.admit(&Request{ID: message.id, Method: message.method, Params: message.params})
	case message.method != "":
		c.ordered <- orderedItem{kind: orderedNotification, request: &Request{Method: message.method, Params: message.params}}
	default:
		c.completeCall(message.id, message.result, message.rpcError)
	}
}

// completeCall passes the outcome of the pending call with the given ID to
// the ordered goroutine. A response for an unknown or abandoned call is
// dropped.
func (c *Conn) completeCall(id ID, result jsontext.Value, rpcError *Error) {
	c.mutex.Lock()
	call := c.pending[id]
	delete(c.pending, id)
	_, abandoned := c.abandoned[id]
	delete(c.abandoned, id)
	c.mutex.Unlock()
	if call == nil && abandoned {
		c.logger.Debug("jsonrpc: dropped the response to an abandoned request", slog.String("id", id.String()))
		return
	}
	if call == nil {
		c.logger.Warn("jsonrpc: response for an unknown request", slog.String("id", id.String()))
		return
	}
	c.ordered <- orderedItem{kind: orderedResponse, call: call, result: result, rpcError: rpcError}
}

// admit registers an incoming request so that $/cancel_request can find it
// before the ordered goroutine reaches it.
func (c *Conn) admit(request *Request) {
	ctx, cancel := context.WithCancel(c.connCtx)
	incoming := &incomingRequest{id: request.ID, cancel: cancel}
	incoming.ctx = context.WithValue(withOrdered(ctx), incomingKey{}, incoming)
	c.mutex.Lock()
	if _, duplicate := c.incoming[request.ID]; duplicate {
		c.mutex.Unlock()
		cancel()
		c.logger.Warn("jsonrpc: request ID already in use", slog.String("id", request.ID.String()))
		c.replyError(request.ID, CodeInvalidRequest, "Invalid request: request ID already in use")
		return
	}
	c.incoming[request.ID] = incoming
	c.mutex.Unlock()
	c.ordered <- orderedItem{kind: orderedRequest, request: request, incoming: incoming}
}

func (c *Conn) cancelIncoming(params jsontext.Value) {
	var cancelParams struct {
		RequestID jsontext.Value `json:"requestId"`
	}
	if err := json.Unmarshal(params, &cancelParams); err != nil {
		c.logger.Warn("jsonrpc: malformed $/cancel_request", slog.String("error", err.Error()))
		return
	}
	id, ok := parseID(cancelParams.RequestID)
	if !ok {
		c.logger.Warn("jsonrpc: malformed $/cancel_request ID")
		return
	}
	c.mutex.Lock()
	incoming := c.incoming[id]
	c.mutex.Unlock()
	// An unknown or answered ID is ignored, as the spec requires.
	if incoming != nil {
		incoming.cancel()
	}
}

// endInput runs when the read goroutine stops. The ordered goroutine
// handles every message received before the end, then the end itself.
func (c *Conn) endInput() {
	c.mutex.Lock()
	c.inputEnd = true
	c.mutex.Unlock()
	c.ordered <- orderedItem{kind: orderedEnd}
}

func (c *Conn) orderedLoop() {
	for item := range c.ordered {
		switch item.kind {
		case orderedNotification:
			if c.isClosing() {
				continue
			}
			ctx, cancel := context.WithCancel(withOrdered(context.WithoutCancel(c.connCtx)))
			c.handler.Notification(ctx, item.request)
			cancel()
		case orderedRequest:
			reply := c.replyFunc(item.request.ID, item.incoming)
			// A request received before the end of input is still handled:
			// the peer may read the answer after it closed its output. After
			// Close, nobody reads it.
			if c.isClosing() {
				continue
			}
			c.handler.Request(item.incoming.ctx, item.request, reply)
		case orderedResponse:
			if item.err != nil {
				item.call.complete(nil, item.err)
			} else if item.rpcError != nil {
				item.call.complete(nil, item.rpcError)
			} else {
				item.call.complete(item.result, nil)
			}
		case orderedEnd:
			// Cancel incoming requests now, so that a handler that waits for
			// the peer returns, and fail the calls that wait for a response.
			c.connCancel()
			c.failPending()
			close(c.inputDone)
			return
		}
	}
}

func (c *Conn) isClosing() bool {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	return c.closing
}

func (c *Conn) failPending() {
	c.mutex.Lock()
	pending := c.pending
	c.pending = map[ID]*Call{}
	c.mutex.Unlock()
	for _, call := range pending {
		call.complete(nil, ErrClosed)
	}
}

func (c *Conn) replyFunc(id ID, incoming *incomingRequest) Reply {
	return func(result jsontext.Value, rpcError *Error) error {
		if !incoming.answered.CompareAndSwap(false, true) {
			return fmt.Errorf("jsonrpc: request %s already answered", id)
		}
		message, err := encodeResponse(id, result, rpcError)
		if err != nil {
			message, _ = encodeResponse(id, nil, &Error{Code: CodeInternalError, Message: "Internal error: " + err.Error()})
		}
		c.mutex.Lock()
		delete(c.incoming, id)
		// The calls made for this request are cancelled before the reply
		// is queued, so the peer sees the cancellations first.
		for call := range incoming.scoped {
			call.Cancel()
		}
		incoming.scoped = nil
		c.mutex.Unlock()
		incoming.cancel()
		if !c.writer.enqueue(message, nil) {
			return ErrClosed
		}
		return nil
	}
}

func (c *Conn) replyError(id ID, code int64, message string) {
	encoded, err := encodeResponse(id, nil, &Error{Code: code, Message: message})
	if err != nil {
		return
	}
	c.writer.enqueue(encoded, nil)
}

type noHandler struct{}

func (noHandler) Notification(context.Context, *Request) {}

func (noHandler) Request(_ context.Context, request *Request, reply Reply) {
	_ = reply(nil, &Error{Code: CodeMethodNotFound, Message: "Method not found: " + request.Method})
}
