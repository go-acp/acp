package acprpc

import (
	"bytes"
	"errors"
	"fmt"
	"log/slog"
	"testing"

	"github.com/go-acp/acp"
	"github.com/go-acp/acp/internal/jsonrpc"
)

// An error code outside the int32 range does not alias a known code.
func TestFromRPCErrorCodeOutOfRange(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name        string
		code        int64
		wantCode    acp.ErrorCode
		wantMessage string
	}{
		{name: "known code", code: -32002, wantCode: acp.ErrorCodeResourceNotFound, wantMessage: "m"},
		{name: "custom code", code: 42, wantCode: 42, wantMessage: "m"},
		{name: "above int32", code: 1<<32 - 32002, wantCode: acp.ErrorCodeInternalError, wantMessage: "error code 4294935294 is out of range: m"},
		{name: "below int32", code: -1<<32 - 32002, wantCode: acp.ErrorCodeInternalError, wantMessage: "error code -4294999298 is out of range: m"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			err := FromRPCError(&jsonrpc.Error{Code: test.code, Message: "m"})
			acpError, ok := errors.AsType[*acp.Error](err)
			if !ok {
				t.Fatalf("got %v, want an *Error", err)
			}
			if acpError.Code != test.wantCode || acpError.Message != test.wantMessage {
				t.Fatalf("got %d %q, want %d %q", acpError.Code, acpError.Message, test.wantCode, test.wantMessage)
			}
		})
	}
}

// Regression (API review 2026-12-02). Before the fix: a handler that
// returns a bare ErrorCode, as the PromptCall.Reject doc suggested, sends
// -32603, not the code.
func TestToRPCErrorKeepsBareErrorCode(t *testing.T) {
	t.Parallel()
	tests := []struct {
		err     error
		code    int64
		message string
	}{
		{acp.ErrorCodeRequestCancelled, -32800, "Request cancelled"},
		{fmt.Errorf("withdrawn: %w", acp.ErrorCodeInvalidParams), -32602, "Invalid params"},
		{acp.ErrorCode(-32099), -32099, "Error"},
		{acp.InvalidParamsError("bad"), -32602, "Invalid params: bad"},
		{errors.New("secret path"), -32603, "Internal error"},
	}
	for _, test := range tests {
		got := ToRPCError(test.err)
		if got.Code != test.code || got.Message != test.message {
			t.Errorf("%v: got %d %q, want %d %q", test.err, got.Code, got.Message, test.code, test.message)
		}
		// Only an error that becomes -32603 is logged.
		var logs bytes.Buffer
		LogHandlerError(slog.New(slog.NewTextHandler(&logs, nil)), test.err)
		if logged := logs.Len() > 0; logged != (test.code == -32603) {
			t.Errorf("%v: logged %q", test.err, logs.String())
		}
	}
}

// Regression (spec review 2026-12-02). Before the fix: FromRPCError
// converted the int64 code with ErrorCode(code), which truncates to int32:
// code 4294934694 (2^32-32602) became -32602.
func TestFromRPCErrorDoesNotTruncate(t *testing.T) {
	t.Parallel()
	err := FromRPCError(&jsonrpc.Error{Code: 1<<32 - 32602, Message: "m"})
	if errors.Is(err, acp.ErrorCodeInvalidParams) {
		t.Errorf("code %d became %v", int64(1<<32-32602), err)
	}
}
