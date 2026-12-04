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

type Options struct {
	Handler Handler

	Logger *slog.Logger

	DrainTimeout time.Duration

	Disconnected func(err error)
}

const DefaultDrainTimeout = 5 * time.Second

type Conn struct {
	handler      Handler
	logger       *slog.Logger
	transport    Transport
	drainTimeout time.Duration
	disconnected func(err error)

	writer *writer

	ordered chan orderedItem

	nextID atomic.Int64

	mutex   sync.Mutex
	pending map[ID]*Call

	abandoned map[ID]struct{}
	incoming  map[ID]*incomingRequest
	inputEnd  bool
	closing   bool
	readErr   error

	connCtx    context.Context
	connCancel context.CancelFunc

	inputDone chan struct{}
	handlers  sync.WaitGroup
	loops     sync.WaitGroup

	failures  sync.WaitGroup
	closeOnce sync.Once
	closeErr  error
}

type orderedKind uint8

const (
	orderedRequest orderedKind = iota + 1
	orderedNotification
	orderedResponse
	orderedWriteFailure
	orderedEnd
)

type orderedItem struct {
	kind     orderedKind
	request  *Request
	incoming *incomingRequest
	call     *Call
	result   jsontext.Value
	rpcError *Error

	err error
}

type incomingRequest struct {
	id       ID
	ctx      context.Context
	cancel   context.CancelFunc
	answered atomic.Bool

	scoped map[*Call]struct{}
}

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
		disconnected: options.Disconnected,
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

func (c *Conn) Start() {
	c.loops.Go(c.readLoop)
	c.loops.Go(c.orderedLoop)
	c.loops.Go(c.writer.run)
}

func (c *Conn) Go(fn func()) {
	c.handlers.Go(fn)
}

func (c *Conn) InputDone() <-chan struct{} {
	return c.inputDone
}

func (c *Conn) Context() context.Context {
	return c.connCtx
}

func (c *Conn) Wait() error {
	<-c.inputDone
	c.handlers.Wait()
	c.writer.drain(c.drainTimeout)
	closeErr := c.shutdown()
	c.loops.Wait()

	c.failures.Wait()
	c.mutex.Lock()
	readErr := c.readErr
	c.mutex.Unlock()
	if readErr != nil && closeErr != nil {
		return errors.Join(readErr, closeErr)
	}
	if readErr != nil {
		return readErr
	}
	return closeErr
}

func (c *Conn) Close() error {
	c.mutex.Lock()
	c.closing = true
	c.mutex.Unlock()
	return c.shutdown()
}

func (c *Conn) shutdown() error {
	c.closeOnce.Do(func() {
		c.connCancel()
		c.writer.requestStop()
		c.closeErr = c.transport.Close()
	})
	c.writer.join(c.drainTimeout)
	return c.closeErr
}

type Call struct {
	conn    *Conn
	id      ID
	method  string
	ordered bool
	done    chan struct{}
	result  jsontext.Value
	err     error

	writeDone chan struct{}
	writeErr  error

	cancelSent atomic.Bool

	onResponse func(result jsontext.Value, err error)
}

func (call *Call) complete(result jsontext.Value, err error) {
	call.result, call.err = result, err
	if call.onResponse != nil {
		call.onResponse(result, err)
	}
	close(call.done)
}

func (call *Call) ID() ID {
	return call.id
}

func (c *Conn) Request(ctx context.Context, method string, params jsontext.Value) (*Call, error) {
	return c.RequestObserved(ctx, method, params, nil)
}

func (c *Conn) RequestObserved(ctx context.Context, method string, params jsontext.Value, onResponse func(jsontext.Value, error)) (*Call, error) {
	return c.request(ctx, method, params, onResponse, nil)
}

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
			if call.writeErr != nil && call.onResponse == nil {

				return nil, call.writeErr
			}

			writeDone = nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

func (call *Call) recordWrite(err error) {
	if err != nil {
		call.writeErr = fmt.Errorf("jsonrpc: write: %w", errors.Join(ErrClosed, err))
		call.conn.failures.Go(func() { call.conn.failWrite(call) })
	}
	close(call.writeDone)
}

func (call *Call) Done() <-chan struct{} {
	return call.done
}

func (call *Call) Cancel() {
	select {
	case <-call.done:
		return
	default:
	}
	if call.cancelSent.Swap(true) {
		return
	}
	message, err := encodeCancel(call.id)
	if err != nil {
		return
	}
	call.conn.writer.enqueue(message, nil)
}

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

func (c *Conn) Notify(ctx context.Context, method string, params jsontext.Value) error {
	message, err := encodeNotification(method, params)
	if err != nil {
		return err
	}
	return c.send(ctx, message)
}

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

			return fmt.Errorf("jsonrpc: write: %w", errors.Join(ErrClosed, err))
		}
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (c *Conn) failWrite(call *Call) {
	select {
	case c.ordered <- orderedItem{kind: orderedWriteFailure, call: call, err: call.writeErr}:
	case <-c.inputDone:
	}
}

func (c *Conn) takePending(id ID) bool {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	_, pending := c.pending[id]
	delete(c.pending, id)
	return pending
}

func (c *Conn) readLoop() {
	defer c.endInput()
	for {
		message, err := c.transport.ReadMessage()
		if errors.Is(err, ErrMessageTooLarge) {
			c.logger.Warn("jsonrpc: closing the connection after a message over the size limit")
			c.recordReadErr(err)
			c.replyErrorWithin(ID{}, CodeInvalidRequest, "Invalid request: message too large", c.drainTimeout)
			_ = c.shutdown()
			return
		}
		if len(message) > 0 {
			c.handleLine(message)
		}
		if err != nil {
			if !errors.Is(err, io.EOF) {
				c.recordReadErr(err)
			}
			return
		}
	}
}

func (c *Conn) recordReadErr(err error) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	if !c.closing {
		c.readErr = fmt.Errorf("jsonrpc: read: %w", err)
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

	if incoming != nil {
		incoming.cancel()
	}
}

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

			if c.isClosing() {
				continue
			}
			c.handler.Request(item.incoming.ctx, item.request, reply)
		case orderedResponse:
			if item.rpcError != nil {
				item.call.complete(nil, item.rpcError)
			} else {
				item.call.complete(item.result, nil)
			}
		case orderedWriteFailure:
			if c.takePending(item.call.id) {
				item.call.complete(nil, item.err)
			}
		case orderedEnd:

			c.connCancel()
			c.failPending()
			if c.disconnected != nil {
				c.disconnected(c.disconnectReason())
			}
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
	err := ErrClosed
	if c.readErr != nil {
		err = fmt.Errorf("%w: %w", ErrClosed, c.readErr)
	}
	c.mutex.Unlock()
	for _, call := range pending {
		call.complete(nil, pendingError(call, err))
	}
}

func pendingError(call *Call, closed error) error {
	select {
	case <-call.writeDone:
		if call.writeErr != nil {
			return call.writeErr
		}
	default:
	}
	return closed
}

func (c *Conn) disconnectReason() error {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	switch {
	case c.closing:
		return nil
	case c.readErr != nil:
		return c.readErr
	}
	return io.EOF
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

func (c *Conn) replyErrorWithin(id ID, code int64, message string, timeout time.Duration) {
	encoded, err := encodeResponse(id, nil, &Error{Code: code, Message: message})
	if err != nil {
		return
	}
	written := make(chan struct{})
	if !c.writer.enqueue(encoded, func(error) { close(written) }) {
		return
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-written:
	case <-timer.C:
	}
}

type noHandler struct{}

func (noHandler) Notification(context.Context, *Request) {}

func (noHandler) Request(_ context.Context, request *Request, reply Reply) {
	_ = reply(nil, &Error{Code: CodeMethodNotFound, Message: "Method not found: " + request.Method})
}
