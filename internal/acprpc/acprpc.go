// Package acprpc has the parts of an ACP connection that the client and
// agent packages share: encoding and calls over internal/jsonrpc, the
// conversion between protocol errors and JSON-RPC errors, and the request
// checks that both sides make.
package acprpc

import (
	"context"
	"encoding/json/jsontext"
	"fmt"
	"log/slog"

	"github.com/go-acp/acp"
	"github.com/go-acp/acp/internal/jsonrpc"
)

// Endpoint has the encoding and calling helpers of one side of a
// connection. The client and agent connections embed it.
type Endpoint struct {
	RPC    *jsonrpc.Conn
	Strict bool
	Logger *slog.Logger
}

// Decode decodes a protocol value. Absent params decode as an empty
// object, so that a type with no required members accepts them.
func (e *Endpoint) Decode(data jsontext.Value, value any) error {
	if data == nil {
		data = jsontext.Value("{}")
	}
	return Unmarshal(data, value, e.Strict)
}

// Call sends a request and decodes its result into result.
func (e *Endpoint) Call(ctx context.Context, method string, params, result any) error {
	encoded, err := EncodeValue(params)
	if err != nil {
		return fmt.Errorf("acp: %s: encode params: %w", method, err)
	}
	raw, err := e.RPC.CallRaw(ctx, method, encoded)
	if err != nil {
		return FromRPCError(err)
	}
	if err := e.Decode(raw, result); err != nil {
		return fmt.Errorf("acp: %s: decode result: %w", method, err)
	}
	return nil
}

// Notify sends a notification.
func (e *Endpoint) Notify(ctx context.Context, method string, params any) error {
	encoded, err := EncodeValue(params)
	if err != nil {
		return fmt.Errorf("acp: %s: encode params: %w", method, err)
	}
	return e.RPC.Notify(ctx, method, encoded)
}

// EncodeValue encodes a protocol value with the union marshalers.
func EncodeValue(value any) (jsontext.Value, error) {
	data, err := acp.Marshal(value)
	if err != nil {
		return nil, err
	}
	return data, nil
}

// Unmarshal decodes a protocol value, strictly or leniently.
func Unmarshal(data []byte, value any, strict bool) error {
	if strict {
		return acp.UnmarshalStrict(data, value)
	}
	return acp.Unmarshal(data, value)
}

// ReplyWith answers a request with a handler's result or error.
func ReplyWith(reply jsonrpc.Reply, result any, err error) error {
	if err != nil {
		return reply(nil, ToRPCError(err))
	}
	encoded, err := EncodeValue(result)
	if err != nil {
		return reply(nil, ToRPCError(fmt.Errorf("encode result: %w", err)))
	}
	if string(encoded) == "null" {
		encoded = jsontext.Value("{}")
	}
	return reply(encoded, nil)
}

// InvalidParams answers a request whose params do not decode.
func InvalidParams(reply jsonrpc.Reply, err error) {
	_ = reply(nil, ToRPCError(acp.InvalidParamsError("%v", err)))
}

// MethodNotFound answers a request for a method that has no handler.
func MethodNotFound(reply jsonrpc.Reply, method string) {
	_ = reply(nil, &jsonrpc.Error{Code: int64(acp.ErrorCodeMethodNotFound), Message: "Method not found: " + method})
}

// IsExtensionMethod reports whether method is a custom method: its name
// begins with "_".
func IsExtensionMethod(method string) bool {
	return len(method) > 1 && method[0] == '_'
}
