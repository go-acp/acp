package jsonrpc

import (
	"bytes"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"fmt"
	"strconv"
)

// message is a parsed incoming message.
type message struct {
	id       ID
	method   string
	params   jsontext.Value
	result   jsontext.Value
	rpcError *Error
}

// problem is an invalid incoming message and the error response it gets.
type problem struct {
	id      ID
	code    int64
	message string
	// isResponse is set for an invalid response, which is never answered.
	// When id is valid, the pending call with that ID fails.
	isResponse bool
}

// envelope holds the top-level members of a message. An absent member is
// nil.
type envelope struct {
	jsonrpc  jsontext.Value
	id       jsontext.Value
	method   jsontext.Value
	params   jsontext.Value
	result   jsontext.Value
	rpcError jsontext.Value
	// duplicate is the first top-level member name that occurs more than
	// once, or empty.
	duplicate string
}

// readEnvelope reads the top-level members of a JSON object. Unknown
// members are ignored. For a duplicate name, the first value is kept.
// Nested values can have duplicate names: the decoder of the params or the
// result decides about them.
func readEnvelope(line []byte) (*envelope, error) {
	decoder := jsontext.NewDecoder(bytes.NewReader(line), jsontext.AllowDuplicateNames(true))
	if _, err := decoder.ReadToken(); err != nil {
		return nil, err
	}
	members := new(envelope)
	seen := map[string]bool{}
	for decoder.PeekKind() != '}' {
		nameToken, err := decoder.ReadToken()
		if err != nil {
			return nil, err
		}
		name := nameToken.String()
		value, err := decoder.ReadValue()
		if err != nil {
			return nil, err
		}
		if seen[name] {
			if members.duplicate == "" {
				members.duplicate = name
			}
			continue
		}
		seen[name] = true
		// The decoder reuses its buffer, so keep a copy.
		value = bytes.Clone(value)
		switch name {
		case "jsonrpc":
			members.jsonrpc = value
		case "id":
			members.id = value
		case "method":
			members.method = value
		case "params":
			members.params = value
		case "result":
			members.result = value
		case "error":
			members.rpcError = value
		}
	}
	return members, nil
}

// parseMessage parses one line. It returns a problem for a line that is not
// a valid JSON-RPC 2.0 message for ACP.
func parseMessage(line []byte) (*message, *problem) {
	value := jsontext.Value(line)
	// RFC 8259 allows duplicate names. Accept them here, so that the ID of
	// such a message can be determined and echoed.
	if !value.IsValid(jsontext.AllowDuplicateNames(true)) {
		return nil, &problem{code: CodeParseError, message: "Parse error"}
	}
	switch value.Kind() {
	case '[':
		return nil, &problem{code: CodeInvalidRequest, message: "Invalid request: batches are not supported"}
	case '{':
	default:
		return nil, &problem{code: CodeInvalidRequest, message: "Invalid request: not an object"}
	}
	wire, err := readEnvelope(line)
	if err != nil {
		return nil, &problem{code: CodeInvalidRequest, message: "Invalid request: " + err.Error()}
	}
	// Parse the ID first, so that every later problem can echo it. A
	// duplicate id member makes the ID unknown.
	var id ID
	idOK := false
	if wire.duplicate != "id" {
		id, idOK = parseID(wire.id)
	}
	isRequest := wire.method != nil
	if wire.duplicate != "" {
		// A duplicate top-level member makes the message ambiguous.
		return nil, &problem{
			id:         id,
			code:       CodeInvalidRequest,
			message:    fmt.Sprintf("Invalid message: duplicate member %q", wire.duplicate),
			isResponse: !isRequest,
		}
	}
	if isRequest {
		return parseRequest(wire, id, idOK)
	}
	return parseResponse(wire, id, idOK)
}

func parseRequest(wire *envelope, id ID, idOK bool) (*message, *problem) {
	// A request with an ID that is null, or not a string or an integer,
	// is invalid. It is not a notification.
	if wire.id != nil && !idOK {
		return nil, &problem{code: CodeInvalidRequest, message: "Invalid request: id must be a string or an integer"}
	}
	var method string
	if wire.method.Kind() != '"' || json.Unmarshal(wire.method, &method) != nil {
		return nil, &problem{id: id, code: CodeInvalidRequest, message: "Invalid request: method is not a string"}
	}
	if !isVersion2(wire.jsonrpc) {
		return nil, &problem{id: id, code: CodeInvalidRequest, message: `Invalid request: jsonrpc must be "2.0"`}
	}
	if wire.params != nil && wire.params.Kind() != '{' && wire.params.Kind() != '[' {
		return nil, &problem{id: id, code: CodeInvalidRequest, message: "Invalid request: params must be an object or an array"}
	}
	return &message{id: id, method: method, params: wire.params}, nil
}

func parseResponse(wire *envelope, id ID, idOK bool) (*message, *problem) {
	if !idOK {
		// A response without a usable ID, such as an error for a message
		// the peer could not parse. There is no request to complete.
		return nil, &problem{code: CodeInvalidRequest, message: "Invalid response: no usable id", isResponse: true}
	}
	// Some JSON-RPC implementations send "error": null next to a result.
	// The meaning is clear, so it is a success.
	responseError := wire.rpcError
	if responseError != nil && responseError.Kind() == 'n' && wire.result != nil {
		responseError = nil
	}
	switch {
	case wire.result != nil && responseError == nil:
		return &message{id: id, result: wire.result}, nil
	case responseError != nil && wire.result == nil:
		rpcError := new(Error)
		if err := json.Unmarshal(responseError, rpcError); err != nil {
			rpcError = &Error{Code: CodeInternalError, Message: "malformed error object: " + err.Error(), Data: responseError}
		}
		return &message{id: id, rpcError: rpcError}, nil
	}
	return nil, &problem{id: id, code: CodeInvalidRequest, message: "Invalid response: want exactly one of result and error", isResponse: true}
}

func isVersion2(value jsontext.Value) bool {
	var version string
	return value != nil && json.Unmarshal(value, &version) == nil && version == "2.0"
}

// parseID parses a request ID: a string or an integer.
func parseID(value jsontext.Value) (ID, bool) {
	switch value.Kind() {
	case '"':
		var text string
		if json.Unmarshal(value, &text) != nil {
			return ID{}, false
		}
		return StringID(text), true
	case '0':
		number, err := strconv.ParseInt(string(value), 10, 64)
		if err != nil {
			return ID{}, false
		}
		return NumberID(number), true
	}
	return ID{}, false
}

func encodeRequest(id ID, method string, params jsontext.Value) ([]byte, error) {
	return encode(func(encoder *jsontext.Encoder) error {
		if err := writeMember(encoder, "id", id.token()); err != nil {
			return err
		}
		if err := writeMember(encoder, "method", jsontext.String(method)); err != nil {
			return err
		}
		return writeParams(encoder, params)
	})
}

func encodeNotification(method string, params jsontext.Value) ([]byte, error) {
	return encode(func(encoder *jsontext.Encoder) error {
		if err := writeMember(encoder, "method", jsontext.String(method)); err != nil {
			return err
		}
		return writeParams(encoder, params)
	})
}

func encodeCancel(id ID) ([]byte, error) {
	params, err := encodeObject(func(encoder *jsontext.Encoder) error {
		return writeMember(encoder, "requestId", id.token())
	})
	if err != nil {
		return nil, err
	}
	return encodeNotification(MethodCancelRequest, params)
}

// encodeResponse encodes a response. An invalid id is written as null,
// which the spec allows only when the request ID could not be determined.
func encodeResponse(id ID, result jsontext.Value, rpcError *Error) ([]byte, error) {
	return encode(func(encoder *jsontext.Encoder) error {
		if err := writeMember(encoder, "id", id.token()); err != nil {
			return err
		}
		if rpcError != nil {
			if err := encoder.WriteToken(jsontext.String("error")); err != nil {
				return err
			}
			return json.MarshalEncode(encoder, rpcError)
		}
		if err := encoder.WriteToken(jsontext.String("result")); err != nil {
			return err
		}
		if result == nil {
			return encoder.WriteToken(jsontext.Null)
		}
		return encoder.WriteValue(result)
	})
}

func writeMember(encoder *jsontext.Encoder, name string, value jsontext.Token) error {
	if err := encoder.WriteToken(jsontext.String(name)); err != nil {
		return err
	}
	return encoder.WriteToken(value)
}

// writeParams writes the params member. Nil or null params leave it out:
// JSON-RPC does not allow null params.
func writeParams(encoder *jsontext.Encoder, params jsontext.Value) error {
	if params == nil || string(bytes.TrimSpace(params)) == "null" {
		return nil
	}
	if params.Kind() != '{' {
		return fmt.Errorf("jsonrpc: params must be a JSON object, got %s", params.Kind())
	}
	if err := encoder.WriteToken(jsontext.String("params")); err != nil {
		return err
	}
	return encoder.WriteValue(params)
}

// encode writes one message: a JSON object with "jsonrpc": "2.0" first,
// in compact form.
func encode(members func(*jsontext.Encoder) error) ([]byte, error) {
	data, err := encodeObject(func(encoder *jsontext.Encoder) error {
		if err := writeMember(encoder, "jsonrpc", jsontext.String("2.0")); err != nil {
			return err
		}
		return members(encoder)
	})
	if err != nil {
		return nil, err
	}
	return data, nil
}

func encodeObject(members func(*jsontext.Encoder) error) ([]byte, error) {
	var buffer bytes.Buffer
	encoder := jsontext.NewEncoder(&buffer, jsontext.Multiline(false))
	if err := encoder.WriteToken(jsontext.BeginObject); err != nil {
		return nil, err
	}
	if err := members(encoder); err != nil {
		return nil, err
	}
	if err := encoder.WriteToken(jsontext.EndObject); err != nil {
		return nil, err
	}
	return bytes.TrimSuffix(buffer.Bytes(), []byte("\n")), nil
}
