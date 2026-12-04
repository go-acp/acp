package acp

import (
	"encoding/json/jsontext"
	"strings"
	"testing"
)

// The tests in this file check the codec rules that the generator emits
// from the schema: oneOf groups, fallback variant envelopes, null items and
// minItems, in strict and lenient decoding.

func TestCodecOneOfNullCountsAsAbsent(t *testing.T) {
	t.Parallel()
	const form = `"mode":"form","message":"m","requestedSchema":{"type":"object","properties":{}}`
	for _, input := range []string{
		`{` + form + `,"sessionId":"s","toolCallId":null}`,
		`{` + form + `,"requestId":1,"toolCallId":null}`,
	} {
		for _, decode := range []func(string, any) error{decodeStrict, decodeLenient} {
			if err := decode(input, new(CreateElicitationRequest)); err != nil {
				t.Errorf("rejected %s: %v", input, err)
			}
		}
	}
}

// A lenient member that breaks a oneOf rule is left out in lenient
// decoding, and the rule is checked again.
func TestCodecOneOfLenientRepair(t *testing.T) {
	t.Parallel()
	input := `{"mode":"url","message":"m","elicitationId":"e","url":"https://example.com","requestId":1,"toolCallId":5}`
	if err := decodeStrict(input, new(CreateElicitationRequest)); err == nil {
		t.Error("strict: accepted a request scope with a toolCallId")
	}
	var request CreateElicitationRequest
	if err := decodeLenient(input, &request); err != nil {
		t.Fatalf("lenient: %v", err)
	}
	if request.ToolCallID != "" || request.RequestID.IsZero() {
		t.Errorf("lenient: got toolCallId %q and requestId %v", request.ToolCallID, request.RequestID)
	}
}

func TestCodecOtherVariantEnvelope(t *testing.T) {
	t.Parallel()
	var method AuthMethod = &OtherAuthMethod{Type: customTag}
	if encoded, err := Marshal(method); err == nil {
		t.Errorf("encoded an auth method without methodId and name: %s", encoded)
	}
	method = &OtherAuthMethod{Type: customTag, Raw: jsontext.Value(`{"type":"` + customTag + `","methodId":5,"name":"n"}`)}
	if encoded, err := Marshal(method); err == nil {
		t.Errorf("encoded an auth method with a number methodId: %s", encoded)
	}
	raw := `{"type":"` + customTag + `","methodId":"m","name":"n","extra":true}`
	method = &OtherAuthMethod{Type: customTag, Raw: jsontext.Value(raw)}
	encoded, err := Marshal(method)
	if err != nil {
		t.Fatal(err)
	}
	if string(encoded) != raw {
		t.Errorf("got %s, want %s", encoded, raw)
	}
	var decoded AuthMethod
	if err := decodeStrict(raw, &decoded); err != nil {
		t.Fatal(err)
	}
	if other, ok := decoded.(*OtherAuthMethod); !ok || other.Type != customTag {
		t.Errorf("decoded %#v", decoded)
	}
	// A flattened struct checks its fallback variant too.
	if err := decodeStrict(`{"type":"_x","sessionId":"s","configId":"c"}`, new(SetSessionConfigOptionRequest)); err == nil {
		t.Error("accepted a custom set_config_option request without a value")
	}
	if encoded, err := Marshal(&SetSessionConfigOptionRequest{Type: "_x", SessionID: "s", ConfigID: "c"}); err == nil {
		t.Errorf("encoded a custom set_config_option request without a value: %s", encoded)
	}
}

func TestCodecNullItemsLenient(t *testing.T) {
	t.Parallel()
	input := `{"protocolVersion":2,"info":{"name":"a","version":"1"},"authMethods":[null,{"type":"agent","methodId":"m","name":"n"}]}`
	if err := decodeStrict(input, new(InitializeResponse)); err == nil {
		t.Error("strict: accepted a null auth method")
	}
	var response InitializeResponse
	if err := decodeLenient(input, &response); err != nil {
		t.Fatal(err)
	}
	if len(response.AuthMethods) != 1 {
		t.Errorf("lenient: got %d auth methods, want the null item skipped", len(response.AuthMethods))
	}
	// A nullable field still decodes null as absent.
	var result ToolCallUpdate
	if err := decodeStrict(`{"toolCallId":"c","content":null}`, &result); err != nil {
		t.Errorf("rejected a null patch field: %v", err)
	}
}

func TestCodecMinItemsAfterSkip(t *testing.T) {
	t.Parallel()
	// All changes are invalid, so lenient decoding leaves none, and the
	// diff is still rejected.
	if err := decodeLenient(`{"changes":[5]}`, new(Diff)); err == nil {
		t.Error("lenient: accepted a diff with no valid change")
	}
	if encoded, err := Marshal(SessionConfigSelectOptions{}); err == nil {
		t.Errorf("encoded empty select options: %s", encoded)
	}
}

func TestCodecResourceContentsPrefersText(t *testing.T) {
	t.Parallel()
	var contents ResourceContents
	if err := decodeStrict(`{"uri":"file:///a","text":"x","blob":"aGk="}`, &contents); err != nil {
		t.Fatal(err)
	}
	if _, ok := contents.(*TextResourceContents); !ok {
		t.Errorf("got %T, want *TextResourceContents", contents)
	}
}

func TestCodecErrorDataRoundTrip(t *testing.T) {
	t.Parallel()
	data := `{"requested":3,"supported":[2]}`
	encoded, err := Marshal(&Error{Code: ErrorCodeUnsupportedProtocolVersion, Message: "m", Data: jsontext.Value(data)})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(encoded), data) {
		t.Errorf("got %s", encoded)
	}
	if encoded, err := Marshal(&Error{Code: ErrorCodeUnsupportedProtocolVersion, Message: "m", Data: jsontext.Value(`{"requested":3}`)}); err == nil {
		t.Errorf("encoded -32022 with incomplete data: %s", encoded)
	}
	if _, err := Marshal(&Error{Code: ErrorCodeInternalError, Message: "m", Data: jsontext.Value(`5`)}); err != nil {
		t.Errorf("rejected data of another code: %v", err)
	}
}
