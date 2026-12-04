package jsonrpc

import (
	"context"
	"encoding/json/jsontext"
	"errors"
	"fmt"
	"strconv"
)

const (
	CodeParseError       = -32700
	CodeInvalidRequest   = -32600
	CodeMethodNotFound   = -32601
	CodeInvalidParams    = -32602
	CodeInternalError    = -32603
	CodeRequestCancelled = -32800
)

const MethodCancelRequest = "$/cancel_request"

var (
	ErrClosed = errors.New("acp: the connection is closed")

	ErrBlockingCall = errors.New("acp: a handler that runs in receive order must not wait for a response; start a goroutine")

	ErrInvalidResponse = errors.New("acp: the response is invalid")

	ErrNoIncomingRequest = errors.New("jsonrpc: the context has no incoming request")

	ErrRequestAnswered = errors.New("jsonrpc: the incoming request is already answered")
)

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

func NumberID(number int64) ID {
	return ID{number: number, kind: idNumber}
}

func StringID(text string) ID {
	return ID{text: text, kind: idString}
}

func (id ID) IsValid() bool {
	return id.kind != idNone
}

func (id ID) Number() (int64, bool) {
	return id.number, id.kind == idNumber
}

func (id ID) Text() (string, bool) {
	return id.text, id.kind == idString
}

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

type Error struct {
	Code    int64          `json:"code"`
	Message string         `json:"message"`
	Data    jsontext.Value `json:"data,omitzero"`

	invalidResponse bool
}

func (e *Error) Error() string {
	return fmt.Sprintf("jsonrpc error %d: %s", e.Code, e.Message)
}

func (e *Error) Unwrap() error {
	if e.invalidResponse {
		return ErrInvalidResponse
	}
	return nil
}

type Request struct {
	ID     ID
	Method string

	Params jsontext.Value
}

func (r *Request) IsNotification() bool {
	return !r.ID.IsValid()
}

type Reply func(result jsontext.Value, rpcError *Error) error

type Handler interface {
	Notification(ctx context.Context, request *Request)

	Request(ctx context.Context, request *Request, reply Reply)
}

type orderedKey struct{}

type incomingKey struct{}

func IncomingID(ctx context.Context) (ID, bool) {
	incoming, ok := ctx.Value(incomingKey{}).(*incomingRequest)
	if !ok || incoming == nil {
		return ID{}, false
	}
	return incoming.id, true
}

func IsOrdered(ctx context.Context) bool {
	return isOrdered(ctx)
}

func isOrdered(ctx context.Context) bool {
	marked, _ := ctx.Value(orderedKey{}).(bool)
	return marked
}

func withOrdered(ctx context.Context) context.Context {
	return context.WithValue(ctx, orderedKey{}, true)
}

func WithoutOrdered(ctx context.Context) context.Context {
	return context.WithValue(ctx, orderedKey{}, false)
}
