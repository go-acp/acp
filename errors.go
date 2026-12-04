package acp

import (
	"encoding/json/v2"
	"errors"
	"fmt"

	"github.com/go-acp/acp/internal/jsonrpc"
)

var (
	ErrClosed = jsonrpc.ErrClosed

	ErrBlockingCall = jsonrpc.ErrBlockingCall

	ErrInvalidResponse = jsonrpc.ErrInvalidResponse

	ErrNotInitialized = errors.New("acp: the connection is not initialized")

	ErrNotSupported = errors.New("acp: the peer did not advertise this capability")
)

func NewError(code ErrorCode, message string) *Error {
	return &Error{Code: code, Message: message}
}

func InvalidParamsError(format string, args ...any) *Error {
	return &Error{Code: ErrorCodeInvalidParams, Message: "Invalid params: " + fmt.Sprintf(format, args...)}
}

func SessionNotFoundError(sessionID SessionID) *Error {
	data, err := json.Marshal(&SessionNotFoundErrorData{SessionID: sessionID})
	if err != nil {
		data = nil
	}
	return &Error{Code: ErrorCodeResourceNotFound, Message: "Resource not found: session " + string(sessionID), Data: data}
}
