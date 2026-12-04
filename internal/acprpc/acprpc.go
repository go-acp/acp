package acprpc

import (
	"context"
	"encoding/json/jsontext"
	"fmt"
	"log/slog"

	"github.com/go-acp/acp"
	"github.com/go-acp/acp/internal/jsonrpc"
)

type Endpoint struct {
	RPC    *jsonrpc.Conn
	Strict bool
	Logger *slog.Logger
}

func (e *Endpoint) Decode(data jsontext.Value, value any) error {
	if data == nil {
		data = jsontext.Value("{}")
	}
	return Unmarshal(data, value, e.Strict)
}

func (e *Endpoint) Call(ctx context.Context, method string, params, result any) error {
	encoded, err := EncodeValue(params)
	if err != nil {
		return fmt.Errorf("acp: %s: encode params: %w", method, err)
	}
	raw, err := e.RPC.CallRaw(ctx, method, encoded)
	if err != nil {
		return FromRPCError(err)
	}
	return e.DecodeResult(method, raw, result)
}

func (e *Endpoint) DecodeResult(method string, raw jsontext.Value, result any) error {
	if err := e.Decode(raw, result); err != nil {
		return fmt.Errorf("%w: %s: decode result: %w", acp.ErrInvalidResponse, method, err)
	}
	return nil
}

func (e *Endpoint) Notify(ctx context.Context, method string, params any) error {
	encoded, err := EncodeValue(params)
	if err != nil {
		return fmt.Errorf("acp: %s: encode params: %w", method, err)
	}
	return e.RPC.Notify(ctx, method, encoded)
}

func EncodeValue(value any) (jsontext.Value, error) {
	data, err := acp.Marshal(value)
	if err != nil {
		return nil, err
	}
	return data, nil
}

func Unmarshal(data []byte, value any, strict bool) error {
	if strict {
		return acp.UnmarshalStrict(data, value)
	}
	return acp.Unmarshal(data, value)
}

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

func InvalidParams(reply jsonrpc.Reply, err error) {
	_ = reply(nil, ToRPCError(acp.InvalidParamsError("%v", err)))
}

func MethodNotFound(reply jsonrpc.Reply, method string) {
	_ = reply(nil, &jsonrpc.Error{Code: int64(acp.ErrorCodeMethodNotFound), Message: "Method not found: " + method})
}

func IsExtensionMethod(method string) bool {
	return len(method) > 1 && method[0] == '_'
}
