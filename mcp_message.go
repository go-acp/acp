package acp

import (
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
)

// MessageMCPResponse is the result of an `mcp/message` request. It
// carries exactly one inner MCP outcome: a result, which can be the JSON
// null, or an MCP error. Outer ACP errors are for binding and runtime
// failures, and are JSON-RPC errors of the `mcp/message` request itself.
//
// Unstable: this type is only in the unstable schema
// (schema.unstable.json). It can change or go away with any schema update.
type MessageMCPResponse struct {
	// Result is the inner MCP result as raw JSON. An empty Result is
	// absent; jsontext.Value("null") is a null result. Set exactly one of
	// Result and Error.
	Result jsontext.Value
	// Error is the inner MCP error.
	Error *MCPError
	// Meta is ACP metadata of the response, not the inner MCP message's
	// `_meta`.
	Meta Meta
}

type messageMCPResponseWire struct {
	Result jsontext.Value `json:"result,omitzero"`
	Error  *MCPError      `json:"error,omitzero"`
	Meta   Meta           `json:"_meta,omitzero"`
}

// MarshalJSONTo implements [json.MarshalerTo]. It fails unless exactly one
// of Result and Error is set.
func (r *MessageMCPResponse) MarshalJSONTo(enc *jsontext.Encoder) error {
	if r == nil {
		return errors.New("acp: MessageMCPResponse: nil value")
	}
	if (len(r.Result) == 0) == (r.Error == nil) {
		return errors.New("acp: MessageMCPResponse: set exactly one of Result and Error")
	}
	if len(r.Result) > 0 && !r.Result.IsValid() {
		return errors.New("acp: MessageMCPResponse: Result is not valid JSON")
	}
	return marshalObject(enc, &messageMCPResponseWire{Result: r.Result, Error: r.Error, Meta: r.Meta})
}

// UnmarshalJSONFrom implements [json.UnmarshalerFrom]. The object must have
// a `result` member, which can be null, or an `error` member that is an
// object. The schema accepts an object with both; the spec says that a
// sender includes exactly one, and the decoder rejects both. Unknown
// members are ignored.
func (r *MessageMCPResponse) UnmarshalJSONFrom(dec *jsontext.Decoder) error {
	opts, strict := unmarshalOptions(dec.Options())
	raw, err := dec.ReadValue()
	if err != nil {
		return err
	}
	if raw.Kind() != '{' {
		return fmt.Errorf("acp: MessageMCPResponse: want a JSON object, got %s", raw.Kind())
	}
	var result, errorValue, metaValue jsontext.Value
	err = eachMember(raw, func(name string, value jsontext.Value) error {
		switch name {
		case "result":
			result = value.Clone()
		case "error":
			if value.Kind() != 'n' {
				errorValue = value.Clone()
			}
		case "_meta":
			metaValue = value.Clone()
		}
		return nil
	})
	if err != nil {
		return fmt.Errorf("acp: MessageMCPResponse: %w", err)
	}
	decoded := MessageMCPResponse{Result: result}
	switch {
	case result == nil && errorValue == nil:
		return errors.New("acp: MessageMCPResponse: missing result or error")
	case result != nil && errorValue != nil:
		return errors.New("acp: MessageMCPResponse: has both result and error")
	case errorValue != nil:
		decoded.Error = new(MCPError)
		if err := json.Unmarshal(errorValue, decoded.Error, opts); err != nil {
			return fmt.Errorf("acp: MessageMCPResponse: error: %w", err)
		}
	}
	if metaValue != nil {
		// As for the generated types, a _meta that does not decode is left
		// out, unless decoding is strict.
		if err := json.Unmarshal(metaValue, &decoded.Meta, opts); err != nil {
			if strict {
				return fmt.Errorf("acp: MessageMCPResponse: _meta: %w", err)
			}
			decoded.Meta = nil
		}
	}
	*r = decoded
	return nil
}
