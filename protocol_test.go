package acp

import (
	"crypto/sha256"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

type specExample struct {
	Page    string         `json:"page"`
	Index   int            `json:"index"`
	Method  string         `json:"method"`
	Kind    string         `json:"kind"`
	Message jsontext.Value `json:"message"`
}

type specEnvelope struct {
	Params jsontext.Value `json:"params"`
	Result jsontext.Value `json:"result"`
	Error  jsontext.Value `json:"error"`
}

func loadSpecExamples(t *testing.T) []specExample {
	t.Helper()
	data, err := os.ReadFile("testdata/spec_examples.json")
	if err != nil {
		t.Fatal(err)
	}
	var examples []specExample
	if err := json.Unmarshal(data, &examples); err != nil {
		t.Fatal(err)
	}
	return examples
}

// v1Examples are examples on the migration page that show ACP v1 messages,
// which v2 types do not decode.
var v1Examples = map[string]bool{
	"migration.mdx#0": true, // v1 initialize request
	"migration.mdx#2": true, // v1 initialize response
	"migration.mdx#8": true, // v1 session/prompt response with stopReason
}

// TestSpecExamples decodes every JSON-RPC example of the v2 spec pages into
// its generated type with strict decoding, encodes it again, and checks
// that the JSON is the same.
func TestSpecExamples(t *testing.T) {
	t.Parallel()
	examples := loadSpecExamples(t)
	checked := 0
	for _, example := range examples {
		name := fmt.Sprintf("%s#%d_%s_%s", example.Page, example.Index, example.Kind, example.Method)
		payload, target, ok := exampleTarget(t, example)
		if !ok || v1Examples[fmt.Sprintf("%s#%d", example.Page, example.Index)] {
			continue
		}
		checked++
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			if err := json.Unmarshal(payload, target, decodeOptions(true)); err != nil {
				t.Fatalf("decode: %v\n%s", err, payload)
			}
			encoded, err := json.Marshal(target, marshalOptions(json.JoinOptions()))
			if err != nil {
				t.Fatalf("encode: %v", err)
			}
			assertSameJSON(t, payload, encoded)
		})
	}
	if checked < 90 {
		t.Fatalf("checked only %d examples", checked)
	}
}

// exampleTarget returns the payload of an example and a new value of its
// generated type.
func exampleTarget(t *testing.T, example specExample) (jsontext.Value, any, bool) {
	t.Helper()
	if example.Kind == "update" {
		var update SessionUpdate
		return example.Message, &update, true
	}
	info, ok := methodByName(example.Method, example.Kind == "notification")
	if !ok {
		return nil, nil, false
	}
	var message specEnvelope
	if err := json.Unmarshal(example.Message, &message); err != nil {
		t.Fatal(err)
	}
	switch example.Kind {
	case "request", "notification":
		return message.Params, info.newParams(), true
	case "result":
		if info.newResult == nil {
			return nil, nil, false
		}
		return message.Result, info.newResult(), true
	case "error":
		return message.Error, new(Error), true
	}
	return nil, nil, false
}

// assertSameJSON checks that got has the same JSON value as want. A member
// that is null in want may be absent in got: for optional fields, ACP says
// that omitting a field and sending null are equivalent.
func assertSameJSON(t *testing.T, want, got []byte) {
	t.Helper()
	var wantValue, gotValue any
	if err := json.Unmarshal(want, &wantValue); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(got, &gotValue); err != nil {
		t.Fatal(err)
	}
	if path, ok := sameJSON(wantValue, gotValue, "$"); !ok {
		t.Errorf("JSON differs at %s\nwant: %s\ngot:  %s", path, compact(want), compact(got))
	}
}

func sameJSON(want, got any, path string) (string, bool) {
	wantObject, wantIsObject := want.(map[string]any)
	gotObject, gotIsObject := got.(map[string]any)
	if wantIsObject && gotIsObject {
		for name, wantMember := range wantObject {
			gotMember, present := gotObject[name]
			if !present {
				if wantMember == nil {
					continue
				}
				return path + "." + name, false
			}
			if failedPath, ok := sameJSON(wantMember, gotMember, path+"."+name); !ok {
				return failedPath, false
			}
		}
		for name := range gotObject {
			if _, present := wantObject[name]; !present {
				return path + "." + name, false
			}
		}
		return "", true
	}
	wantArray, wantIsArray := want.([]any)
	gotArray, gotIsArray := got.([]any)
	if wantIsArray && gotIsArray {
		if len(wantArray) != len(gotArray) {
			return path, false
		}
		for index := range wantArray {
			if failedPath, ok := sameJSON(wantArray[index], gotArray[index], fmt.Sprintf("%s[%d]", path, index)); !ok {
				return failedPath, false
			}
		}
		return "", true
	}
	return path, reflect.DeepEqual(want, got)
}

func compact(data []byte) string {
	value := jsontext.Value(append([]byte(nil), data...))
	if err := value.Compact(); err != nil {
		return string(data)
	}
	return string(value)
}

// TestPinnedSchema checks the pinned schema files against their checksums
// and the version the code was generated from.
func TestPinnedSchema(t *testing.T) {
	t.Parallel()
	sums, err := os.ReadFile("schema/SHA256SUMS")
	if err != nil {
		t.Fatal(err)
	}
	for line := range strings.Lines(string(sums)) {
		sum, name, ok := strings.Cut(strings.TrimSpace(line), "  ")
		if !ok {
			t.Fatalf("malformed line %q", line)
		}
		data, err := os.ReadFile(filepath.Join("schema", name))
		if err != nil {
			t.Fatal(err)
		}
		if got := fmt.Sprintf("%x", sha256.Sum256(data)); got != sum {
			t.Errorf("%s: sha256 %s, want %s", name, got, sum)
		}
	}
	version, err := os.ReadFile("schema/VERSION")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(version), "tag: "+SchemaVersion+"\n") && !strings.Contains(string(version), "ref: "+SchemaVersion+"\n") {
		t.Errorf("schema/VERSION does not name %s", SchemaVersion)
	}
}
