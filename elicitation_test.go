package acp_test

import (
	"encoding/json/jsontext"
	"testing"

	"github.com/go-acp/acp"
)

func TestValidateElicitationContent(t *testing.T) {
	t.Parallel()
	schema := &acp.ElicitationSchema{
		Type: acp.ElicitationSchemaTypeObject,
		Properties: map[string]acp.ElicitationPropertySchema{
			"name":   &acp.StringPropertySchema{MinLength: new(uint32(2)), MaxLength: new(uint32(5))},
			"color":  &acp.StringPropertySchema{Enum: []string{"red", "blue"}},
			"size":   &acp.StringPropertySchema{OneOf: []acp.EnumOption{{Const: "s", Title: "Small"}}},
			"count":  &acp.IntegerPropertySchema{Minimum: new(int64(1)), Maximum: new(int64(3))},
			"ratio":  &acp.NumberPropertySchema{Maximum: new(1.0)},
			"agree":  &acp.BooleanPropertySchema{},
			"tags":   &acp.MultiSelectPropertySchema{MaxItems: new(uint64(1)), Items: &acp.TitledMultiSelectItems{AnyOf: []acp.EnumOption{{Const: "a", Title: "A"}}}},
			"custom": &acp.OtherElicitationPropertySchema{Type: "_com.example/point"},
		},
		Required: []string{"name"},
	}
	valid := map[string]jsontext.Value{
		"name": jsontext.Value(`"Ådå"`), "color": jsontext.Value(`"red"`), "size": jsontext.Value(`"s"`),
		"count": jsontext.Value(`3.0`), "ratio": jsontext.Value(`0.5`), "agree": jsontext.Value(`false`),
		"tags": jsontext.Value(`["a"]`), "custom": jsontext.Value(`{"x":1}`),
	}
	if err := acp.ValidateElicitationContent(schema, valid); err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name  string
		value string
		want  string
	}{
		{"name", `"A"`, `acp: property "name": needs at least 2 characters`},
		{"name", `"Abcdef"`, `acp: property "name": allows at most 5 characters`},
		{"name", `1`, `acp: property "name": want a string, got 1`},
		{"color", `"green"`, `acp: property "color": "green" is not one of the options`},
		{"size", `"m"`, `acp: property "size": "m" is not one of the options`},
		{"count", `2.5`, `acp: property "count": want an integer, got 2.5`},
		{"count", `4`, `acp: property "count": must be at most 3`},
		{"ratio", `"1"`, `acp: property "ratio": want a number, got "1"`},
		{"agree", `null`, `acp: property "agree": want a boolean, got null`},
		{"tags", `["a","a"]`, `acp: property "tags": allows at most 1 choices`},
		{"tags", `["b"]`, `acp: property "tags": "b" is not one of the options`},
		{"other", `1`, `acp: property "other" is not in the requested schema`},
	} {
		content := map[string]jsontext.Value{"name": jsontext.Value(`"Ada"`), test.name: jsontext.Value(test.value)}
		if err := acp.ValidateElicitationContent(schema, content); err == nil || err.Error() != test.want {
			t.Errorf("%s=%s: got %v, want %q", test.name, test.value, err, test.want)
		}
	}
	if err := acp.ValidateElicitationContent(schema, nil); err == nil || err.Error() != `acp: property "name" is required` {
		t.Errorf("missing required: %v", err)
	}
	if err := acp.ValidateElicitationContent(nil, nil); err != nil {
		t.Errorf("nil schema: %v", err)
	}
}
