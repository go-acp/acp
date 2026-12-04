// Package jsonrpc is a bidirectional JSON-RPC 2.0 connection over
// newline-delimited JSON, with the ordering rules that ACP needs.
//
// # Ordering
//
// One read goroutine reads messages and numbers them. Every request,
// notification and response then passes, in receive order, through one
// ordered goroutine:
//
//   - A notification runs its handler to completion.
//   - A request runs the Request handler, which must return quickly. The
//     handler answers later, from any goroutine, with the Reply function.
//     Work that takes time runs in a goroutine started with [Conn.Go].
//   - A response completes its pending call. So a call returns only after
//     every notification received before its response was handled.
//
// Handlers that run on the ordered goroutine must not wait for a response
// from the peer: that response is behind them in the queue. A call whose
// context comes from such a handler fails with [ErrBlockingCall].
//
// $/cancel_request is handled on the read goroutine, so it cancels the
// context of a request at once, even while the ordered goroutine is busy.
//
// # Writing
//
// One writer goroutine writes every message, one Write call per message.
// Replies and protocol errors are queued without waiting, so the read and
// ordered goroutines never wait for the peer to read. Calls and
// notifications wait until their message is written, which gives
// backpressure to their callers.
package jsonrpc

import (
	"context"
	"encoding/json/jsontext"
	"errors"
	"fmt"
	"strconv"
)

// Error codes that the runtime uses.
const (
	CodeParseError       = -32700
	CodeInvalidRequest   = -32600
	CodeMethodNotFound   = -32601
	CodeInvalidParams    = -32602
	CodeInternalError    = -32603
	CodeRequestCancelled = -32800
)

// MethodCancelRequest is the protocol-level request cancellation
// notification.
const MethodCancelRequest = "$/cancel_request"

var (
	// ErrClosed is returned for calls on a connection that has ended.
	ErrClosed = errors.New("acp: the connection is closed")
	// ErrBlockingCall is returned for a call made with the context of a
	// handler that runs on the ordered goroutine. Waiting for the response
	// there would deadlock the connection.
	ErrBlockingCall = errors.New("acp: a handler that runs in receive order must not wait for a response; start a goroutine")
	// ErrInvalidResponse matches the error of a call whose response was not
	// a valid JSON-RPC response. The peer answered, but the outcome is not
	// known.
	ErrInvalidResponse = errors.New("jsonrpc: invalid response")
	// ErrNoIncomingRequest is returned by RequestFor for a context that
	// does not belong to the handler of an incoming request.
	ErrNoIncomingRequest = errors.New("jsonrpc: the context has no incoming request")
	// ErrRequestAnswered is returned by RequestFor when the incoming
	// request is already answered.
	ErrRequestAnswered = errors.New("jsonrpc: the incoming request is already answered")
)

// ID is a JSON-RPC request ID: an integer or a string. The zero value is
// not a valid ID.
type ID struct {
	number int64
	text   string
	kind   idKind
}

type idKind uint8

const (
	idNone idKind = iota
	idNumber
	idString
)

// NumberID returns an integer ID.
func NumberID(number int64) ID {
	return ID{number: number, kind: idNumber}
}

// StringID returns a string ID.
func StringID(text string) ID {
	return ID{text: text, kind: idString}
}

// IsValid reports whether the ID is not the zero value.
func (id ID) IsValid() bool {
	return id.kind != idNone
}

// Number returns the integer form and true when the ID is an integer.
func (id ID) Number() (int64, bool) {
	return id.number, id.kind == idNumber
}

// Text returns the string form and true when the ID is a string.
func (id ID) Text() (string, bool) {
	return id.text, id.kind == idString
}

// String returns the ID as JSON text.
func (id ID) String() string {
	switch id.kind {
	case idNumber:
		return strconv.FormatInt(id.number, 10)
	case idString:
		return strconv.Quote(id.text)
	}
	return "null"
}

func (id ID) token() jsontext.Token {
	switch id.kind {
	case idNumber:
		return jsontext.Int(id.number)
	case idString:
		return jsontext.String(id.text)
	}
	return jsontext.Null
}

// Error is a JSON-RPC error object.
type Error struct {
	Code    int64          `json:"code"`
	Message string         `json:"message"`
	Data    jsontext.Value `json:"data,omitzero"`
	// invalidResponse marks the error that the runtime makes for an invalid
	// response, which the peer did not send.
	invalidResponse bool
}

// Error implements the error interface.
func (e *Error) Error() string {
	return fmt.Sprintf("jsonrpc error %d: %s", e.Code, e.Message)
}

// Unwrap returns [ErrInvalidResponse] for the error of an invalid
// response, and nil for an error that the peer sent.
func (e *Error) Unwrap() error {
	if e.invalidResponse {
		return ErrInvalidResponse
	}
	return nil
}

// Request is an incoming request or notification.
type Request struct {
	// ID is the request ID. It is not valid for a notification.
	ID     ID
	Method string
	// Params is the raw params member, or nil when it is absent.
	Params jsontext.Value
}

// IsNotification reports whether the message has no ID.
func (r *Request) IsNotification() bool {
	return !r.ID.IsValid()
}

// Reply answers a request. Exactly one of result and rpcError is used: a
// non-nil rpcError sends an error response. A nil result sends null. Only
// the first call has an effect; later calls return an error.
type Reply func(result jsontext.Value, rpcError *Error) error

// Handler handles incoming messages. Its methods run on the ordered
// goroutine, one at a time, in receive order. They must not block for
// long, and must not wait for a response from the peer.
type Handler interface {
	// Notification handles a notification. $/cancel_request is handled by
	// the connection and is not passed on.
	Notification(ctx context.Context, request *Request)
	// Request admits a request. It must answer by calling reply exactly
	// once, now or later, from any goroutine. ctx is cancelled when the
	// peer cancels the request with $/cancel_request, when the request is
	// answered, or when the connection ends.
	Request(ctx context.Context, request *Request, reply Reply)
}

type orderedKey struct{}

type incomingKey struct{}

// IncomingID returns the ID of the incoming request that ctx belongs to:
// the handler of that request received ctx or derived it from one it
// received.
func IncomingID(ctx context.Context) (ID, bool) {
	incoming, ok := ctx.Value(incomingKey{}).(*incomingRequest)
	if !ok || incoming == nil {
		return ID{}, false
	}
	return incoming.id, true
}

// IsOrdered reports whether ctx belongs to a handler that runs on the
// ordered goroutine, where waiting for a response deadlocks.
func IsOrdered(ctx context.Context) bool {
	return isOrdered(ctx)
}

// isOrdered reports whether ctx belongs to a handler on the ordered
// goroutine.
func isOrdered(ctx context.Context) bool {
	marked, _ := ctx.Value(orderedKey{}).(bool)
	return marked
}

// withOrdered marks ctx as belonging to the ordered goroutine.
func withOrdered(ctx context.Context) context.Context {
	return context.WithValue(ctx, orderedKey{}, true)
}

// WithoutOrdered returns a context with the same values that is not marked
// as belonging to the ordered goroutine. Use it to make a call from a
// goroutine started by an ordered handler.
func WithoutOrdered(ctx context.Context) context.Context {
	return context.WithValue(ctx, orderedKey{}, false)
}
