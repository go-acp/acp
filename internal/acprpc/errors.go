package acprpc

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"

	"github.com/go-acp/acp"
	"github.com/go-acp/acp/internal/jsonrpc"
)

var ErrRequestCancelled = &acp.Error{Code: acp.ErrorCodeRequestCancelled, Message: "Request cancelled"}

func ToRPCError(err error) *jsonrpc.Error {
	if acpError, ok := errors.AsType[*acp.Error](err); ok {
		return &jsonrpc.Error{Code: int64(acpError.Code), Message: acpError.Message, Data: acpError.Data}
	}
	if code, ok := errors.AsType[acp.ErrorCode](err); ok {
		return &jsonrpc.Error{Code: int64(code), Message: standardMessage(code)}
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return &jsonrpc.Error{Code: int64(acp.ErrorCodeRequestCancelled), Message: "Request cancelled"}
	}
	return &jsonrpc.Error{Code: int64(acp.ErrorCodeInternalError), Message: "Internal error"}
}

func FromRPCError(err error) error {
	rpcError, ok := errors.AsType[*jsonrpc.Error](err)
	if !ok {
		return err
	}
	if errors.Is(rpcError, jsonrpc.ErrInvalidResponse) {
		return fmt.Errorf("%w: %s", acp.ErrInvalidResponse, rpcError.Message)
	}
	if rpcError.Code < math.MinInt32 || rpcError.Code > math.MaxInt32 {
		return &acp.Error{
			Code:    acp.ErrorCodeInternalError,
			Message: fmt.Sprintf("error code %d is out of range: %s", rpcError.Code, rpcError.Message),
			Data:    rpcError.Data,
		}
	}
	return &acp.Error{Code: acp.ErrorCode(rpcError.Code), Message: rpcError.Message, Data: rpcError.Data}
}

func LogHandlerError(logger *slog.Logger, err error) {
	if err == nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return
	}
	if _, ok := errors.AsType[*acp.Error](err); ok {
		return
	}
	if _, ok := errors.AsType[acp.ErrorCode](err); ok {
		return
	}
	logger.Warn("acp: handler failed; the peer gets -32603", slog.String("error", err.Error()))
}

func standardMessage(c acp.ErrorCode) string {
	switch c {
	case acp.ErrorCodeParseError:
		return "Parse error"
	case acp.ErrorCodeInvalidRequest:
		return "Invalid request"
	case acp.ErrorCodeMethodNotFound:
		return "Method not found"
	case acp.ErrorCodeInvalidParams:
		return "Invalid params"
	case acp.ErrorCodeInternalError:
		return "Internal error"
	case acp.ErrorCodeRequestCancelled:
		return "Request cancelled"
	case acp.ErrorCodeAuthenticationRequired:
		return "Authentication required"
	case acp.ErrorCodeResourceNotFound:
		return "Resource not found"
	case acp.ErrorCodeUnsupportedProtocolVersion:
		return "Unsupported protocol version"
	}
	return "Error"
}
