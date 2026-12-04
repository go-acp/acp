package acp

import (
	"encoding/json/v2"
	"errors"
	"fmt"

	"github.com/go-acp/acp/internal/jsonrpc"
)

var (
	// ErrClosed is returned for calls on a connection that has ended.
	ErrClosed = jsonrpc.ErrClosed
	// ErrBlockingCall is returned for a call that waits for a response from
	// a handler that runs in receive order, such as
	// client.Handler.SessionUpdate. The response would be queued behind
	// the handler, so waiting for it would deadlock the connection. Start a
	// goroutine with its own context to make the call.
	ErrBlockingCall = jsonrpc.ErrBlockingCall
	// ErrNotInitialized is returned for a call before initialize completed.
	ErrNotInitialized = errors.New("acp: the connection is not initialized")
	// ErrNotSupported is returned for a call that the peer did not
	// advertise in its capabilities.
	ErrNotSupported = errors.New("acp: the peer did not advertise this capability")
)

// NewError returns an *Error with the given code and message.
func NewError(code ErrorCode, message string) *Error {
	return &Error{Code: code, Message: message}
}

// InvalidParamsError returns a -32602 error.
func InvalidParamsError(format string, args ...any) *Error {
	return &Error{Code: ErrorCodeInvalidParams, Message: "Invalid params: " + fmt.Sprintf(format, args...)}
}

// SessionNotFoundError returns the -32002 error for an unknown or inactive
// session, with data.sessionId set as the spec requires.
func SessionNotFoundError(sessionID SessionID) *Error {
	data, err := json.Marshal(&SessionNotFoundErrorData{SessionID: sessionID})
	if err != nil {
		data = nil
	}
	return &Error{Code: ErrorCodeResourceNotFound, Message: "Resource not found: session " + string(sessionID), Data: data}
}
