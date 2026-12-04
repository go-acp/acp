package acp

import (
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
)

type MessageMCPResponse struct {
	Result jsontext.Value

	Error *MCPError

	Meta Meta
}

type messageMCPResponseWire struct {
	Result jsontext.Value `json:"result,omitzero"`
	Error  *MCPError      `json:"error,omitzero"`
	Meta   Meta           `json:"_meta,omitzero"`
}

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
