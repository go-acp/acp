package acp

import (
	"encoding/json/jsontext"
	"go/ast"
	"go/parser"
	"go/token"
	"reflect"
	"strconv"
	"strings"
	"testing"
)

// goDocs are the doc comments of the declarations of the package files
// that have protocol types.
type goDocs struct {
	types  map[string]string
	fields map[string]map[string]string // type name, JSON name: doc
}

func loadGoDocs(t *testing.T) goDocs {
	t.Helper()
	docs := goDocs{types: map[string]string{}, fields: map[string]map[string]string{}}
	fileSet := token.NewFileSet()
	for _, path := range []string{"protocol.gen.go", "types_manual.go", "mcp_message.go"} {
		file, err := parser.ParseFile(fileSet, path, nil, parser.ParseComments)
		if err != nil {
			t.Fatal(err)
		}
		for _, declaration := range file.Decls {
			general, ok := declaration.(*ast.GenDecl)
			if !ok || general.Tok != token.TYPE {
				continue
			}
			for _, spec := range general.Specs {
				typeSpec := spec.(*ast.TypeSpec)
				doc := typeSpec.Doc
				if doc == nil {
					doc = general.Doc
				}
				docs.types[typeSpec.Name.Name] = doc.Text()
				structType, ok := typeSpec.Type.(*ast.StructType)
				if !ok {
					continue
				}
				fields := map[string]string{}
				for _, structField := range structType.Fields.List {
					if structField.Tag == nil {
						continue
					}
					tag, err := strconv.Unquote(structField.Tag.Value)
					if err != nil {
						t.Fatal(err)
					}
					name, _, _ := strings.Cut(reflect.StructTag(tag).Get("json"), ",")
					fields[strings.Trim(name, "'")] = structField.Doc.Text()
				}
				docs.fields[typeSpec.Name.Name] = fields
			}
		}
	}
	return docs
}

// TestUnstableMarkers checks the "Unstable:" paragraphs: the Go type of a
// $def that only schema.unstable.json has, and the field of a property that
// only it has, have one. The types and fields of schema.json do not.
func TestUnstableMarkers(t *testing.T) {
	t.Parallel()
	stable := loadSchemaRoot(t, "schema/schema.json")
	stableDefs := schemaObject(stable["$defs"])
	docs := loadGoDocs(t)
	unstableTypes := map[string]bool{}
	for _, binding := range codegenBindings(t) {
		if binding.flattened {
			continue
		}
		name := binding.goType.Name()
		doc, ok := docs.types[name]
		if !ok {
			continue // a type of another package, such as jsontext.Value
		}
		stableDef, isStable := stableDefs[binding.def]
		if hasMarker := strings.Contains(doc, "Unstable:"); hasMarker == isStable {
			t.Errorf("$defs.%s (%s): Unstable paragraph %v, stable def %v", binding.def, name, hasMarker, isStable)
		}
		if !isStable {
			unstableTypes[name] = true
			continue
		}
		stableProperties := schemaObject(schemaObject(stableDef)["properties"])
		for property := range schemaObject(loadCodegenSchema(t).defs[binding.def]["properties"]) {
			fieldDoc, ok := docs.fields[name][property]
			if !ok {
				continue // a const discriminator; TestSchemaStructFields checks the fields
			}
			_, isStableProperty := stableProperties[property]
			if hasMarker := strings.Contains(fieldDoc, "Unstable:"); hasMarker == isStableProperty {
				t.Errorf("$defs.%s.properties.%s: Unstable paragraph %v, stable property %v", binding.def, property, hasMarker, isStableProperty)
			}
		}
	}
	// A sample of each kind, so that a broken walk cannot pass silently.
	for _, name := range []string{"ForkSessionRequest", "CursorUpdate", "CursorUserMessageAnchor", "SkillReference", "MessageMCPResponse", "MCPError"} {
		if !unstableTypes[name] {
			t.Errorf("%s is not among the unstable types", name)
		}
	}
	if !strings.Contains(docs.fields["IdleStateUpdate"]["usage"], "Unstable:") {
		t.Error("IdleStateUpdate.usage has no Unstable paragraph")
	}
	if !strings.Contains(docs.types["SessionUpdate"], `[CursorUpdate] (sessionUpdate "cursor_update", unstable)`) {
		t.Error("the SessionUpdate doc does not mark the cursor_update variant")
	}
}

// TestUnstableVariantsDecode checks that the unstable union variants
// decode to their Go types, and that the stable variants and the fallback
// for custom values keep working.
func TestUnstableVariantsDecode(t *testing.T) {
	t.Parallel()
	var update SessionUpdate
	if err := UnmarshalStrict([]byte(`{"sessionUpdate":"cursor_update","cursorId":"c1","anchor":{"type":"user_message","messageId":"m1","position":"after"}}`), &update); err != nil {
		t.Fatal(err)
	}
	cursor, ok := update.(*CursorUpdate)
	if !ok {
		t.Fatalf("got %T, want *CursorUpdate", update)
	}
	// cursor_update is an upsert, so its optional fields are patches.
	value, _ := cursor.Anchor.Get()
	if anchor, ok := value.(*CursorUserMessageAnchor); !ok || anchor.MessageID != "m1" || anchor.Position != CursorAnchorPositionAfter {
		t.Fatalf("anchor %#v", value)
	}
	if err := UnmarshalStrict([]byte(`{"sessionUpdate":"_com.example/x","a":1}`), &update); err != nil {
		t.Fatal(err)
	}
	if _, ok := update.(*OtherSessionUpdate); !ok {
		t.Fatalf("got %T, want *OtherSessionUpdate", update)
	}
	var block ContentBlock
	if err := UnmarshalStrict([]byte(`{"type":"skill","name":"review"}`), &block); err != nil {
		t.Fatal(err)
	}
	if skill, ok := block.(*SkillReference); !ok || skill.Name != "review" {
		t.Fatalf("got %#v, want a SkillReference", block)
	}
	// A known type with a malformed payload is an error, not Other.
	if err := UnmarshalStrict([]byte(`{"type":"skill"}`), &block); err == nil {
		t.Fatal("accepted a skill block without a name")
	}
}

// TestCodegenMemberDependency checks the if/then of
// $defs.MessageMcpRequest: a toolCallId requires a sessionId, on decode
// (strict and lenient) and on encode.
func TestCodegenMemberDependency(t *testing.T) {
	t.Parallel()
	for _, decode := range []func([]byte, any) error{Unmarshal, UnmarshalStrict} {
		var request MessageMCPRequest
		if err := decode([]byte(`{"serverId":"s","requestId":"r","method":"tools/call","toolCallId":"c"}`), &request); err == nil {
			t.Error("accepted toolCallId without sessionId")
		}
		if err := decode([]byte(`{"serverId":"s","requestId":"r","method":"tools/call","toolCallId":"c","sessionId":null}`), &request); err == nil {
			t.Error("accepted toolCallId with a null sessionId")
		}
		if err := decode([]byte(`{"serverId":"s","requestId":"r","method":"tools/call","toolCallId":"c","sessionId":"x"}`), &request); err != nil {
			t.Errorf("rejected toolCallId with sessionId: %v", err)
		}
		if err := decode([]byte(`{"serverId":"s","requestId":"r","method":"tools/call","sessionId":"x"}`), &request); err != nil {
			t.Errorf("rejected sessionId without toolCallId: %v", err)
		}
	}
	if _, err := Marshal(&MessageMCPRequest{ServerID: "s", RequestID: "r", Method: "tools/call", ToolCallID: "c"}); err == nil {
		t.Error("encoded toolCallId without sessionId")
	}
}

// TestMessageMCPResponse checks the hand-written type of the untagged
// $defs.MessageMcpResponse: exactly one of a result (which can be null)
// and an error object.
func TestMessageMCPResponse(t *testing.T) {
	t.Parallel()
	tests := []struct {
		input  string
		result string
		code   int32
		ok     bool
	}{
		{input: `{"result":null}`, result: `null`, ok: true},
		{input: `{"result":{"tools":[]},"_meta":{"k":1}}`, result: `{"tools":[]}`, ok: true},
		{input: `{"result":1,"error":null,"other":true}`, result: `1`, ok: true},
		{input: `{"error":{"code":-32601,"message":"m","data":null,"extra":1}}`, code: -32601, ok: true},
		{input: `{}`},
		{input: `{"error":null}`},
		{input: `{"error":{"message":"m"}}`},
		{input: `{"result":1,"error":{"code":1,"message":"m"}}`},
		{input: `[]`},
	}
	for _, test := range tests {
		var response MessageMCPResponse
		err := UnmarshalStrict([]byte(test.input), &response)
		if (err == nil) != test.ok {
			t.Errorf("%s: err %v, want ok=%v", test.input, err, test.ok)
			continue
		}
		if !test.ok {
			continue
		}
		if string(response.Result) != test.result {
			t.Errorf("%s: Result %s, want %s", test.input, response.Result, test.result)
		}
		if test.code != 0 && (response.Error == nil || response.Error.Code != test.code || string(response.Error.Data) != "null") {
			t.Errorf("%s: Error %#v", test.input, response.Error)
		}
		encoded, err := Marshal(&response)
		if err != nil {
			t.Errorf("%s: encode: %v", test.input, err)
			continue
		}
		var again MessageMCPResponse
		if err := UnmarshalStrict(encoded, &again); err != nil || string(again.Result) != string(response.Result) {
			t.Errorf("%s: round trip %s: %v", test.input, encoded, err)
		}
	}
	for _, response := range []*MessageMCPResponse{
		{},
		{Result: jsontext.Value("null"), Error: &MCPError{Code: 1, Message: "m"}},
		{Result: jsontext.Value("{")},
	} {
		if _, err := Marshal(response); err == nil {
			t.Errorf("encoded %#v", response)
		}
	}
	// A _meta that does not decode is left out unless decoding is strict.
	var lenient MessageMCPResponse
	if err := Unmarshal([]byte(`{"result":1,"_meta":5}`), &lenient); err != nil || lenient.Meta != nil {
		t.Errorf("lenient _meta: %v, %v", lenient.Meta, err)
	}
	if err := UnmarshalStrict([]byte(`{"result":1,"_meta":5}`), &lenient); err == nil {
		t.Error("strict decoding accepted an invalid _meta")
	}
	// The result type of the mcp/message request is MessageMCPResponse.
	info, ok := methodTable[methodKey{name: MethodMCPMessage, direction: directionAgentToClient}]
	if !ok {
		t.Fatal("no mcp/message request in methodTable")
	}
	if _, ok := info.newResult().(*MessageMCPResponse); !ok {
		t.Fatalf("mcp/message result type %T", info.newResult())
	}
}
