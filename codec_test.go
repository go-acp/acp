package acp

import (
	"bytes"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func decodeStrict(data string, target any) error {
	return json.Unmarshal([]byte(data), target, decodeOptions(true))
}

func decodeLenient(data string, target any) error {
	return json.Unmarshal([]byte(data), target, decodeOptions(false))
}

func encode(t *testing.T, value any) string {
	t.Helper()
	encoded, err := json.Marshal(value, marshalOptions(json.JoinOptions()))
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	return string(encoded)
}

func TestPatchStates(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name      string
		input     string
		wantSet   bool
		wantNull  bool
		wantTitle string
	}{
		{name: "absent", input: `{"toolCallId":"c1"}`},
		{name: "null", input: `{"toolCallId":"c1","title":null}`, wantNull: true},
		{name: "value", input: `{"toolCallId":"c1","title":"Read"}`, wantSet: true, wantTitle: "Read"},
		{name: "empty string is a value", input: `{"toolCallId":"c1","title":""}`, wantSet: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			var update ToolCallUpdate
			if err := decodeStrict(test.input, &update); err != nil {
				t.Fatal(err)
			}
			title, set := update.Title.Get()
			if set != test.wantSet || update.Title.IsNull() != test.wantNull || title != test.wantTitle {
				t.Fatalf("got set=%v null=%v title=%q", set, update.Title.IsNull(), title)
			}
			assertSameJSONExact(t, test.input, encode(t, &update))
		})
	}
}

func TestPatchConstructors(t *testing.T) {
	t.Parallel()
	update := ToolCallUpdate{
		ToolCallID: "c1",
		Title:      PatchNull[string](),
		Status:     PatchValue(ToolCallStatusCompleted),
		Content:    PatchValue([]ToolCallContent{}),
		Meta:       PatchValue(Meta{"com.example/progress": jsontext.Value("null")}),
	}
	got := encode(t, &update)
	want := `{"toolCallId":"c1","title":null,"status":"completed","content":[],"_meta":{"com.example/progress":null}}`
	assertSameJSONExact(t, want, got)
}

func TestUnknownVariantsArePreserved(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name     string
		input    string
		wantType string
	}{
		{name: "custom", input: `{"sessionUpdate":"_com.example/ping","n":1,"nested":{"a":[1,2]}}`, wantType: "_com.example/ping"},
		{name: "future", input: `{"sessionUpdate":"future_thing","x":null}`, wantType: "future_thing"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			var update SessionUpdate
			if err := decodeStrict(test.input, &update); err != nil {
				t.Fatal(err)
			}
			other, ok := update.(*OtherSessionUpdate)
			if !ok {
				t.Fatalf("got %T, want *OtherSessionUpdate", update)
			}
			if other.Type != test.wantType {
				t.Fatalf("Type = %q", other.Type)
			}
			if got := encode(t, &update); got != test.input {
				t.Fatalf("not byte exact\nwant: %s\ngot:  %s", test.input, got)
			}
		})
	}
}

func TestNestedUnion(t *testing.T) {
	t.Parallel()
	t.Run("state update in session update", func(t *testing.T) {
		t.Parallel()
		input := `{"sessionUpdate":"state_update","state":"idle","stopReason":"error","error":{"code":-32000,"message":"Authentication required"}}`
		var update SessionUpdate
		if err := decodeStrict(input, &update); err != nil {
			t.Fatal(err)
		}
		idle, ok := update.(*IdleStateUpdate)
		if !ok {
			t.Fatalf("got %T", update)
		}
		if idle.StopReason != StopReasonError || idle.Error == nil || idle.Error.Code != ErrorCodeAuthenticationRequired {
			t.Fatalf("got %+v", idle)
		}
		assertSameJSONExact(t, input, encode(t, &update))
	})
	t.Run("unknown state is a session update", func(t *testing.T) {
		t.Parallel()
		input := `{"sessionUpdate":"state_update","state":"_com.example/paused"}`
		var update SessionUpdate
		if err := decodeStrict(input, &update); err != nil {
			t.Fatal(err)
		}
		if _, ok := update.(*OtherStateUpdate); !ok {
			t.Fatalf("got %T, want *OtherStateUpdate", update)
		}
		assertSameJSONExact(t, input, encode(t, &update))
	})
	t.Run("state inside subagent update has no sessionUpdate member", func(t *testing.T) {
		t.Parallel()
		update := &SubagentUpdate{SessionID: "child", State: PatchValue[StateUpdate](&RunningStateUpdate{})}
		var outer SessionUpdate = update
		want := `{"sessionUpdate":"subagent_update","sessionId":"child","state":{"state":"running"}}`
		assertSameJSONExact(t, want, encode(t, &outer))
	})
	t.Run("variant type used as a plain field has no discriminator", func(t *testing.T) {
		t.Parallel()
		subject := &ToolCallPermissionSubject{ToolCall: ToolCallUpdate{ToolCallID: "c1"}}
		var outer RequestPermissionSubject = subject
		want := `{"type":"tool_call","toolCall":{"toolCallId":"c1"}}`
		assertSameJSONExact(t, want, encode(t, &outer))
	})
}

func TestSharedVariantTypes(t *testing.T) {
	t.Parallel()
	for _, tag := range []string{"user_message_chunk", "agent_message_chunk", "agent_thought_chunk"} {
		input := `{"sessionUpdate":"` + tag + `","messageId":"m1","content":{"type":"text","text":"hi"}}`
		var update SessionUpdate
		if err := decodeStrict(input, &update); err != nil {
			t.Fatal(err)
		}
		assertSameJSONExact(t, input, encode(t, &update))
	}
}

func TestMalformedKnownVariantIsAnError(t *testing.T) {
	t.Parallel()
	// A known discriminator with a malformed payload must not fall through
	// to the unknown variant.
	inputs := []string{
		`{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"x"}}`,
		`{"sessionUpdate":"plan_removed"}`,
		`{"sessionUpdate":"state_update"}`,
		`{"sessionUpdate":5}`,
		`{"messageId":"m1"}`,
		`[]`,
	}
	for _, input := range inputs {
		for _, decode := range []func(string, any) error{decodeStrict, decodeLenient} {
			var update SessionUpdate
			if err := decode(input, &update); err == nil {
				t.Errorf("%s: decoded as %T, want an error", input, update)
			}
		}
	}
}

func TestLenientDecoding(t *testing.T) {
	t.Parallel()
	t.Run("malformed optional field", func(t *testing.T) {
		t.Parallel()
		input := `{"toolCallId":"c1","title":5,"status":"completed"}`
		var strict ToolCallUpdate
		if err := decodeStrict(input, &strict); err == nil {
			t.Fatal("strict decoding accepted a malformed title")
		}
		var lenient ToolCallUpdate
		if err := decodeLenient(input, &lenient); err != nil {
			t.Fatal(err)
		}
		if !lenient.Title.IsZero() {
			t.Fatalf("title = %+v, want absent", lenient.Title)
		}
		if status, _ := lenient.Status.Get(); status != ToolCallStatusCompleted {
			t.Fatalf("status = %q", status)
		}
	})
	t.Run("invalid array items", func(t *testing.T) {
		t.Parallel()
		input := `{"messageId":"m1","content":[{"type":"text","text":"a"},{"type":"text"},{"type":"text","text":"b"}]}`
		var strict AgentMessage
		if err := decodeStrict(input, &strict); err == nil {
			t.Fatal("strict decoding accepted an invalid item")
		}
		var lenient AgentMessage
		if err := decodeLenient(input, &lenient); err != nil {
			t.Fatal(err)
		}
		content, _ := lenient.Content.Get()
		if len(content) != 2 {
			t.Fatalf("got %d items, want 2", len(content))
		}
	})
	t.Run("default is lenient", func(t *testing.T) {
		t.Parallel()
		var update ToolCallUpdate
		if err := json.Unmarshal([]byte(`{"toolCallId":"c1","kind":{}}`), &update); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("required members stay strict", func(t *testing.T) {
		t.Parallel()
		var update ToolCallUpdate
		if err := decodeLenient(`{"toolCallId":5}`, &update); err == nil {
			t.Fatal("lenient decoding accepted a malformed required member")
		}
	})
}

func TestRequiredMembers(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name  string
		input string
	}{
		{name: "missing", input: `{"prompt":[]}`},
		{name: "null", input: `{"sessionId":null,"prompt":[]}`},
		{name: "wrong case", input: `{"SessionId":"s1","prompt":[]}`},
		{name: "duplicate", input: `{"sessionId":"s1","sessionId":"s2","prompt":[]}`},
		{name: "not an object", input: `"s1"`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			var request PromptRequest
			if err := decodeLenient(test.input, &request); err == nil {
				t.Fatalf("accepted %s", test.input)
			}
		})
	}
	t.Run("required by discriminator", func(t *testing.T) {
		t.Parallel()
		var change DiffChange
		if err := decodeStrict(`{"operation":"move","path":"/b"}`, &change); err == nil {
			t.Fatal("accepted a move without oldPath")
		}
		if err := decodeStrict(`{"operation":"move","path":"/b","oldPath":"/a"}`, &change); err != nil {
			t.Fatal(err)
		}
		if err := decodeStrict(`{"operation":"_com.example/copy"}`, &change); err != nil {
			t.Fatalf("unknown operation: %v", err)
		}
	})
}

func TestUnknownMembersAreIgnored(t *testing.T) {
	t.Parallel()
	var request NewSessionRequest
	input := `{"cwd":"/w","future":{"x":1},"capabilities":{"nested":true}}`
	if err := decodeStrict(input, &request); err != nil {
		t.Fatal(err)
	}
	if request.Cwd != "/w" {
		t.Fatalf("cwd = %q", request.Cwd)
	}
}

func TestClosedTypes(t *testing.T) {
	t.Parallel()
	var schemaType ElicitationSchemaType
	if err := decodeLenient(`"array"`, &schemaType); err == nil {
		t.Error("closed enum accepted an unknown value")
	}
	var contents ResourceContents
	if err := decodeLenient(`{"uri":"file:///a"}`, &contents); err == nil {
		t.Error("ResourceContents accepted an object without text or blob")
	}
	if err := decodeLenient(`{"uri":"file:///a","text":"x"}`, &contents); err != nil {
		t.Fatal(err)
	}
	if _, ok := contents.(*TextResourceContents); !ok {
		t.Errorf("got %T", contents)
	}
}

func TestOpenEnums(t *testing.T) {
	t.Parallel()
	var kind ToolKind
	if err := decodeStrict(`"_com.example/deploy"`, &kind); err != nil {
		t.Fatal(err)
	}
	if kind.Known() || kind != "_com.example/deploy" {
		t.Fatalf("kind = %q known=%v", kind, kind.Known())
	}
	if !ToolKindExecute.Known() {
		t.Fatal("execute is not known")
	}
}

func TestRequestID(t *testing.T) {
	t.Parallel()
	var number, text RequestID
	if err := decodeStrict(`1`, &number); err != nil {
		t.Fatal(err)
	}
	if err := decodeStrict(`"1"`, &text); err != nil {
		t.Fatal(err)
	}
	if number == text {
		t.Fatal(`1 and "1" must be different IDs`)
	}
	if got := encode(t, number); got != `1` {
		t.Fatalf("number encodes as %s", got)
	}
	if got := encode(t, text); got != `"1"` {
		t.Fatalf("text encodes as %s", got)
	}
	for _, input := range []string{`null`, `1.5`, `true`, `{}`} {
		var id RequestID
		if err := decodeStrict(input, &id); err == nil {
			t.Errorf("accepted request ID %s", input)
		}
	}
}

func TestErrorData(t *testing.T) {
	t.Parallel()
	var withoutData Error
	if err := decodeStrict(`{"code":-32022,"message":"Unsupported protocol version"}`, &withoutData); err == nil {
		t.Fatal("accepted -32022 without data")
	}
	var versionError Error
	if err := decodeStrict(`{"code":-32022,"message":"Unsupported protocol version","data":{"requested":1,"supported":[2]}}`, &versionError); err != nil {
		t.Fatal(err)
	}
	data, err := versionError.UnsupportedProtocolVersion()
	if err != nil {
		t.Fatal(err)
	}
	if data.Requested != 1 || len(data.Supported) != 1 || data.Supported[0] != 2 {
		t.Fatalf("got %+v", data)
	}
	if _, ok := errors.AsType[*Error](error(&versionError)); !ok {
		t.Fatal("Error does not implement error")
	}
}

func TestSessionConfigSelectOptions(t *testing.T) {
	t.Parallel()
	for _, input := range []string{
		`[{"value":"a","name":"A"}]`,
		`[{"groupId":"g","name":"G","options":[{"value":"a","name":"A"}]}]`,
	} {
		var options SessionConfigSelectOptions
		if err := decodeStrict(input, &options); err != nil {
			t.Fatal(err)
		}
		assertSameJSONExact(t, input, encode(t, options))
	}
}

// TestGeneratedCodeIsCurrent fails when the generated files differ from
// what the generator produces for the pinned schema.
func TestGeneratedCodeIsCurrent(t *testing.T) {
	t.Parallel()
	if testing.Short() {
		t.Skip("runs the generator")
	}
	outputDir := t.TempDir()
	command := exec.Command("go", "run", "./internal/cmd/acpgen", "-schema", "schema", "-out", outputDir)
	command.Stderr = os.Stderr
	if err := command.Run(); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"protocol.gen.go", "methods.gen.go"} {
		want, err := os.ReadFile(filepath.Join(outputDir, name))
		if err != nil {
			t.Fatal(err)
		}
		got, err := os.ReadFile(name)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(want, got) {
			t.Errorf("%s is not current; run go generate ./...", name)
		}
	}
}

func assertSameJSONExact(t *testing.T, want, got string) {
	t.Helper()
	var wantValue, gotValue any
	if err := json.Unmarshal([]byte(want), &wantValue); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal([]byte(got), &gotValue); err != nil {
		t.Fatal(err)
	}
	wantText, _ := json.Marshal(wantValue, json.Deterministic(true))
	gotText, _ := json.Marshal(gotValue, json.Deterministic(true))
	if !bytes.Equal(wantText, gotText) {
		t.Fatalf("JSON differs\nwant: %s\ngot:  %s", strings.TrimSpace(want), strings.TrimSpace(got))
	}
}

// FuzzSessionUpdate checks that decoding never panics, and that a value
// that decodes encodes to JSON that decodes to the same value.
func FuzzSessionUpdate(f *testing.F) {
	for _, example := range loadSpecExamplesForFuzz(f) {
		f.Add([]byte(example))
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		for _, strict := range []bool{true, false} {
			var update SessionUpdate
			if err := json.Unmarshal(data, &update, decodeOptions(strict)); err != nil {
				continue
			}
			encoded, err := json.Marshal(&update, marshalOptions(json.Deterministic(true)))
			if err != nil {
				t.Fatalf("encode after decode: %v", err)
			}
			var again SessionUpdate
			if err := json.Unmarshal(encoded, &again, decodeOptions(strict)); err != nil {
				t.Fatalf("decode after encode: %v\ninput: %s\nencoded: %s", err, data, encoded)
			}
			reencoded, err := json.Marshal(&again, marshalOptions(json.Deterministic(true)))
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(encoded, reencoded) {
				t.Fatalf("encoding is not stable\nfirst:  %s\nsecond: %s", encoded, reencoded)
			}
		}
	})
}

func loadSpecExamplesForFuzz(f *testing.F) []string {
	f.Helper()
	data, err := os.ReadFile("testdata/spec_examples.json")
	if err != nil {
		f.Fatal(err)
	}
	var examples []specExample
	if err := json.Unmarshal(data, &examples); err != nil {
		f.Fatal(err)
	}
	var updates []string
	for _, example := range examples {
		if example.Kind == "update" {
			updates = append(updates, string(example.Message))
		}
	}
	return updates
}

func TestMarshalUsesStaticType(t *testing.T) {
	t.Parallel()
	var update SessionUpdate = &AgentMessageChunk{MessageID: "m", Content: Text("hi")}
	data, err := Marshal(update)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(data), `"sessionUpdate":"agent_message_chunk"`) {
		t.Fatalf("no discriminator: %s", data)
	}
	var back SessionUpdate
	if err := Unmarshal(data, &back); err != nil {
		t.Fatal(err)
	}
	if _, ok := back.(*AgentMessageChunk); !ok {
		t.Fatalf("got %T", back)
	}
}

func TestEncodeRejectsMissingRequiredMembers(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name  string
		value func() ([]byte, error)
	}{
		{"nil union member", func() ([]byte, error) { return Marshal(&AgentMessageChunk{MessageID: "m"}) }},
		{"nil union member inside a union", func() ([]byte, error) {
			var update SessionUpdate = &AgentMessageChunk{MessageID: "m"}
			return Marshal(update)
		}},
		{"typed nil variant inside a union", func() ([]byte, error) {
			var update SessionUpdate = (*AgentMessageChunk)(nil)
			return Marshal(update)
		}},
		{"typed nil variant inside a list", func() ([]byte, error) {
			return Marshal(&PromptRequest{SessionID: "s", Prompt: []ContentBlock{(*TextContent)(nil)}})
		}},
		{"typed nil unknown variant", func() ([]byte, error) {
			var update SessionUpdate = (*OtherSessionUpdate)(nil)
			return Marshal(update)
		}},
		{"typed nil manual union variant", func() ([]byte, error) {
			var items MultiSelectItems = (*TitledMultiSelectItems)(nil)
			return Marshal(&items)
		}},
		{"member required by the discriminator", func() ([]byte, error) {
			return Marshal(&CreateElicitationRequest{Mode: ElicitationModeURL, Message: "m", URL: "https://example.com"})
		}},
	}
	for _, test := range tests {
		if data, err := test.value(); err == nil {
			t.Errorf("%s: encoded %s, want an error", test.name, data)
		}
	}
}

// TestEncodeNilPointerMember: a nil pointer member without omitzero is
// still written as null, not rejected as a typed nil variant.
func TestEncodeNilPointerMember(t *testing.T) {
	t.Parallel()
	type holder struct {
		Chunk *AgentMessageChunk `json:"chunk"`
	}
	data, err := Marshal(&holder{})
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != `{"chunk":null}` {
		t.Fatalf("got %s", data)
	}
}
