package acp

import (
	"bytes"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"maps"
	"os"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
)

// This file checks the generated protocol types against
// schema/schema.unstable.json, which has everything that schema/schema.json
// has, mechanically. It walks the schema from the methods of x-methods, finds
// the Go type of every $def it reaches through the Go struct fields and by
// decoding generated examples, and checks fields, required members,
// nullability, patch fields, numeric types, enums, unions and the method
// table. The examples are generated from the schema: a minimal one with only
// the required members and a maximal one with every member.

// codegenSchema is the parsed schema.
type codegenSchema struct {
	root map[string]any
	defs map[string]map[string]any
}

var (
	codegenSchemaOnce   sync.Once
	codegenSchemaValue  *codegenSchema
	codegenSchemaErr    error
	codegenBindingsOnce sync.Once
	codegenBindingsList []defBinding
	codegenBindingsErr  error
)

func loadCodegenSchema(t *testing.T) *codegenSchema {
	t.Helper()
	codegenSchemaOnce.Do(func() {
		data, err := os.ReadFile("schema/schema.unstable.json")
		if err != nil {
			codegenSchemaErr = err
			return
		}
		var root map[string]any
		if err := json.Unmarshal(data, &root); err != nil {
			codegenSchemaErr = err
			return
		}
		defs := map[string]map[string]any{}
		for name, def := range root["$defs"].(map[string]any) {
			defs[name] = def.(map[string]any)
		}
		codegenSchemaValue = &codegenSchema{root: root, defs: defs}
	})
	if codegenSchemaErr != nil {
		t.Fatal(codegenSchemaErr)
	}
	return codegenSchemaValue
}

// Small accessors for decoded schema nodes.

func schemaObject(value any) map[string]any {
	object, _ := value.(map[string]any)
	return object
}

func schemaList(value any) []any {
	list, _ := value.([]any)
	return list
}

func schemaStrings(value any) []string {
	var result []string
	for _, item := range schemaList(value) {
		if text, ok := item.(string); ok {
			result = append(result, text)
		}
	}
	return result
}

// schemaRef returns the $defs name of a "$ref" or "allOf: [{$ref}]" node.
func schemaRef(node map[string]any) string {
	if ref, ok := node["$ref"].(string); ok {
		return strings.TrimPrefix(ref, "#/$defs/")
	}
	if allOf := schemaList(node["allOf"]); len(allOf) == 1 {
		return schemaRef(schemaObject(allOf[0]))
	}
	return ""
}

// schemaTypes returns the "type" keyword without "null".
func schemaTypes(node map[string]any) []string {
	var types []string
	switch value := node["type"].(type) {
	case string:
		types = []string{value}
	case []any:
		types = schemaStrings(value)
	}
	return slices.DeleteFunc(types, func(name string) bool { return name == "null" })
}

func isNullType(node map[string]any) bool {
	switch value := node["type"].(type) {
	case string:
		return value == "null"
	case []any:
		return slices.Equal(schemaStrings(value), []string{"null"})
	}
	return false
}

// schemaNullable reports whether a property allows null.
func schemaNullable(node map[string]any) bool {
	if types, ok := node["type"].([]any); ok && slices.Contains(schemaStrings(types), "null") {
		return true
	}
	for _, alternative := range schemaList(node["anyOf"]) {
		if isNullType(schemaObject(alternative)) {
			return true
		}
	}
	return false
}

// nonNullAlternatives returns the anyOf alternatives that are not null.
func nonNullAlternatives(node map[string]any) []map[string]any {
	var result []map[string]any
	for _, alternative := range schemaList(node["anyOf"]) {
		if object := schemaObject(alternative); !isNullType(object) {
			result = append(result, object)
		}
	}
	return result
}

// propertyRef returns the def that a property refers to, directly, through
// a nullable anyOf, as array items or as map values.
func propertyRef(node map[string]any) string {
	if ref := schemaRef(node); ref != "" {
		return ref
	}
	if alternatives := nonNullAlternatives(node); len(alternatives) == 1 {
		return propertyRef(alternatives[0])
	}
	if items := schemaObject(node["items"]); items != nil {
		return propertyRef(items)
	}
	if additional := schemaObject(node["additionalProperties"]); additional != nil {
		return propertyRef(additional)
	}
	return ""
}

// unionTagOf returns the discriminator of a tagged anyOf, or "".
func unionTagOf(alternatives []any) string {
	for _, alternative := range alternatives {
		for name, property := range schemaObject(schemaObject(alternative)["properties"]) {
			if _, ok := schemaObject(property)["const"]; ok {
				return name
			}
		}
	}
	return ""
}

func isEnumAlternatives(alternatives []any) bool {
	for _, alternative := range alternatives {
		if _, ok := schemaObject(alternative)["const"]; ok {
			return true
		}
	}
	return false
}

// schemaVariant is one alternative of a tagged anyOf.
type schemaVariant struct {
	tagValue string // "" for the "other" and "none" alternatives
	other    bool
	none     bool
	node     map[string]any
	ref      string
}

func variantsOf(alternatives []any, tag string) []schemaVariant {
	var result []schemaVariant
	for _, alternative := range alternatives {
		node := schemaObject(alternative)
		tagNode := schemaObject(schemaObject(node["properties"])[tag])
		variant := schemaVariant{node: node, ref: schemaRef(node)}
		switch value := tagNode["const"].(type) {
		case string:
			variant.tagValue = value
		default:
			switch {
			case isNullType(tagNode):
				variant.none = true
			case node["not"] != nil:
				variant.other = true
			default:
				// An untagged alternative, such as the titled form of
				// MultiSelectItems.
				variant.none = true
			}
		}
		result = append(result, variant)
	}
	return result
}

// Example generation.

const customTag = "_example.com/custom"

type exampleBuilder struct {
	schema  *codegenSchema
	maximal bool
}

func (b *exampleBuilder) def(name string, depth int) any {
	def := b.schema.defs[name]
	if def == nil {
		panic("unknown def " + name)
	}
	return b.value(def, depth+1)
}

// value returns an example value for a schema node.
func (b *exampleBuilder) value(node map[string]any, depth int) any {
	if depth > 80 {
		panic("example recursion")
	}
	if value, ok := node["const"]; ok {
		return value
	}
	if ref := schemaRef(node); ref != "" {
		return b.def(ref, depth)
	}
	if alternatives := schemaList(node["anyOf"]); alternatives != nil && node["properties"] == nil {
		nonNull := nonNullAlternatives(node)
		switch {
		case isEnumAlternatives(alternatives):
			return schemaObject(alternatives[0])["const"]
		case unionTagOf(alternatives) != "":
			return b.unionVariant(alternatives, 0, depth)
		default:
			return b.value(nonNull[0], depth)
		}
	}
	if alternatives := schemaList(node["oneOf"]); alternatives != nil && node["properties"] == nil && isEnumAlternatives(alternatives) {
		return schemaObject(alternatives[0])["const"]
	}
	types := schemaTypes(node)
	if len(types) == 0 {
		// Any JSON value.
		return map[string]any{"any": []any{1.0, "x", true}}
	}
	switch types[0] {
	case "object":
		return b.object(node, 0, depth)
	case "string":
		switch node["format"] {
		case "uri":
			return "https://example.com/a"
		case "date-time":
			return "2026-01-02T03:04:05Z"
		}
		if node["contentEncoding"] == "base64" {
			return "aGVsbG8="
		}
		return "text"
	case "integer":
		minimum, hasMinimum := node["minimum"].(float64)
		maximum, hasMaximum := node["maximum"].(float64)
		value := 1.0
		if hasMinimum && value < minimum {
			value = minimum
		}
		if hasMaximum && value > maximum {
			value = maximum
		}
		return value
	case "number":
		return 0.5
	case "boolean":
		return true
	case "array":
		return []any{b.value(schemaObject(node["items"]), depth+1)}
	}
	panic(fmt.Sprintf("no example for %v", node))
}

// unionVariant returns an example of variant index of a tagged anyOf.
func (b *exampleBuilder) unionVariant(alternatives []any, index, depth int) any {
	tag := unionTagOf(alternatives)
	variant := variantsOf(alternatives, tag)[index]
	if variant.other {
		result := map[string]any{tag: customTag, "custom": 1.0}
		// The fallback alternative can require more members than the tag,
		// such as the methodId and name of an AuthMethod.
		properties := schemaObject(variant.node["properties"])
		for _, name := range schemaStrings(variant.node["required"]) {
			if name != tag {
				result[name] = b.value(schemaObject(properties[name]), depth+1)
			}
		}
		return result
	}
	result := map[string]any{}
	if variant.ref != "" {
		maps.Copy(result, b.def(variant.ref, depth).(map[string]any))
	}
	if variant.tagValue != "" {
		result[tag] = variant.tagValue
	}
	return result
}

// object returns an example of an object node. For an object with an anyOf
// over a discriminator, variant picks the alternative.
func (b *exampleBuilder) object(node map[string]any, variant, depth int) map[string]any {
	result := map[string]any{}
	b.addProperties(result, node, depth)
	if properties := schemaObject(node["properties"]); properties == nil {
		switch additional := node["additionalProperties"].(type) {
		case bool:
			if additional {
				result["com.example/key"] = 1.0
			}
		case map[string]any:
			result["key"] = b.value(additional, depth+1)
		}
	}
	if alternatives := schemaList(node["anyOf"]); alternatives != nil {
		tag := unionTagOf(alternatives)
		chosen := variantsOf(alternatives, tag)[variant]
		switch {
		case chosen.other:
			result[tag] = customTag
			for name, property := range schemaObject(chosen.node["properties"]) {
				if name != tag && b.include(chosen.node, name) {
					result[name] = b.value(schemaObject(property), depth+1)
				}
			}
		case chosen.none:
		default:
			result[tag] = chosen.tagValue
			b.addProperties(result, chosen.node, depth)
			if chosen.ref != "" {
				b.addProperties(result, b.schema.defs[chosen.ref], depth)
			}
		}
		if chosen.other {
			b.addFirstOneOf(result, chosen.node, depth)
		}
	}
	b.addFirstOneOf(result, node, depth)
	return result
}

func (b *exampleBuilder) include(node map[string]any, name string) bool {
	return b.maximal || slices.Contains(schemaStrings(node["required"]), name)
}

func (b *exampleBuilder) addProperties(result map[string]any, node map[string]any, depth int) {
	for name, property := range schemaObject(node["properties"]) {
		propertyNode := schemaObject(property)
		if _, isConst := propertyNode["const"]; isConst {
			continue
		}
		if !b.include(node, name) {
			continue
		}
		result[name] = b.value(propertyNode, depth+1)
	}
	b.addFirstOneOf(result, node, depth)
}

// addFirstOneOf adds the members of the first oneOf alternative (the
// session scope of an elicitation).
func (b *exampleBuilder) addFirstOneOf(result map[string]any, node map[string]any, depth int) {
	oneOf := schemaList(node["oneOf"])
	if len(oneOf) == 0 || node["properties"] == nil && node["not"] == nil {
		return
	}
	if ref := schemaRef(schemaObject(oneOf[0])); ref != "" {
		b.addProperties(result, b.schema.defs[ref], depth)
	}
}

func mustJSON(t *testing.T, value any) []byte {
	t.Helper()
	data, err := json.Marshal(value, json.Deterministic(true))
	if err != nil {
		t.Fatal(err)
	}
	return data
}

// Binding of $defs to Go types.

type defBinding struct {
	def       string
	goType    reflect.Type
	flattened bool // the def is flattened into goType (an object-level anyOf variant)
}

var (
	jsontextValueType = reflect.TypeFor[jsontext.Value]()
	metaType          = reflect.TypeFor[Meta]()
)

func isPatchType(goType reflect.Type) bool {
	return goType.Kind() == reflect.Struct && strings.HasPrefix(goType.Name(), "Patch[")
}

// baseGoType strips pointers, Patch, slices and maps.
func baseGoType(goType reflect.Type) reflect.Type {
	for {
		switch {
		case goType.Kind() == reflect.Pointer:
			goType = goType.Elem()
		case isPatchType(goType):
			goType = goType.Field(1).Type
		case goType.Kind() == reflect.Slice && goType != jsontextValueType:
			goType = goType.Elem()
		case goType.Kind() == reflect.Map && goType != metaType:
			goType = goType.Elem()
		default:
			return goType
		}
	}
}

// jsonField finds the struct field with a JSON member name.
func jsonField(goType reflect.Type, name string) (reflect.StructField, bool, bool) {
	for index := range goType.NumField() {
		structField := goType.Field(index)
		tag, ok := structField.Tag.Lookup("json")
		if !ok {
			continue
		}
		tagName, options, _ := strings.Cut(tag, ",")
		tagName = strings.Trim(tagName, "'")
		if tagName == name {
			return structField, strings.Contains(options, "omitzero"), true
		}
	}
	return reflect.StructField{}, false, false
}

// decodeExample decodes data strictly into a new value of goType and
// returns a pointer to it.
func decodeExample(goType reflect.Type, data []byte) (reflect.Value, error) {
	pointer := reflect.New(goType)
	err := json.Unmarshal(data, pointer.Interface(), decodeOptions(true))
	return pointer, err
}

func encodeExample(pointer reflect.Value) ([]byte, error) {
	return json.Marshal(pointer.Interface(), marshalOptions(json.Deterministic(true)))
}

// codegenBindings walks the schema from the methods and returns the Go type
// of every $def it reaches.
func codegenBindings(t *testing.T) []defBinding {
	t.Helper()
	schema := loadCodegenSchema(t)
	codegenBindingsOnce.Do(func() {
		codegenBindingsList, codegenBindingsErr = schema.bind()
	})
	if codegenBindingsErr != nil {
		t.Fatal(codegenBindingsErr)
	}
	return codegenBindingsList
}

func (s *codegenSchema) bind() ([]defBinding, error) {
	var result []defBinding
	seen := map[string]bool{}
	var queue []defBinding
	add := func(binding defBinding) {
		key := binding.def + "\x00" + binding.goType.String()
		if !seen[key] {
			seen[key] = true
			queue = append(queue, binding)
			result = append(result, binding)
		}
	}
	for side, entries := range schemaObject(s.root["x-methods"]) {
		for method, entry := range schemaObject(entries) {
			entryObject := schemaObject(entry)
			for _, key := range []string{"request", "notification"} {
				ref, ok := entryObject[key].(string)
				if !ok {
					continue
				}
				info, ok := methodTable[methodKey{name: method, direction: sideDirections[side], notification: key == "notification"}]
				if !ok {
					return nil, fmt.Errorf("%s %s %s is not in methodTable", side, key, method)
				}
				add(defBinding{def: s.aliasTarget(strings.TrimPrefix(ref, "#/$defs/")), goType: reflect.TypeOf(info.newParams()).Elem()})
				if ref, ok := entryObject["result"].(string); ok && key == "request" && info.newResult != nil {
					add(defBinding{def: s.aliasTarget(strings.TrimPrefix(ref, "#/$defs/")), goType: reflect.TypeOf(info.newResult()).Elem()})
				}
			}
		}
	}
	builder := &exampleBuilder{schema: s, maximal: true}
	for len(queue) > 0 {
		binding := queue[0]
		queue = queue[1:]
		def := s.defs[binding.def]
		goType := binding.goType
		switch goType.Kind() {
		case reflect.Interface:
			alternatives := schemaList(def["anyOf"])
			tag := unionTagOf(alternatives)
			for index, variant := range variantsOf(alternatives, tag) {
				if variant.other || variant.ref == "" {
					continue
				}
				if nested, ok := nestedUnions[variant.ref]; ok {
					add(defBinding{def: variant.ref, goType: nested})
					continue
				}
				example := mustJSONNoT(builder.unionVariant(alternatives, index, 0))
				pointer, err := decodeExample(goType, example)
				if err != nil {
					return nil, fmt.Errorf("%s variant %q: %v\n%s", binding.def, variant.tagValue, err, example)
				}
				concrete := pointer.Elem().Elem()
				if !concrete.IsValid() {
					return nil, fmt.Errorf("%s variant %q decoded to nil", binding.def, variant.tagValue)
				}
				add(defBinding{def: variant.ref, goType: concrete.Type().Elem()})
			}
			if binding.def == "EmbeddedResourceResource" || binding.def == "MultiSelectItems" {
				for _, alternative := range alternatives {
					if ref := schemaRef(schemaObject(alternative)); ref != "" {
						example := mustJSONNoT(builder.def(ref, 0))
						if binding.def == "MultiSelectItems" && ref == "StringMultiSelectItems" {
							continue
						}
						pointer, err := decodeExample(goType, example)
						if err != nil {
							return nil, fmt.Errorf("%s alternative %s: %v", binding.def, ref, err)
						}
						add(defBinding{def: ref, goType: pointer.Elem().Elem().Type().Elem()})
					}
				}
			}
		case reflect.Struct:
			for _, manual := range manualBindings[binding.def] {
				add(manual)
			}
			if def["properties"] == nil {
				continue // RequestID, SessionConfigSelectOptions
			}
			bindProperties := func(node map[string]any) {
				for name, property := range schemaObject(node["properties"]) {
					ref := propertyRef(schemaObject(property))
					if ref == "" {
						continue
					}
					structField, _, ok := jsonField(goType, name)
					if !ok {
						continue // reported by TestSchemaStructFields
					}
					add(defBinding{def: ref, goType: baseGoType(structField.Type)})
				}
			}
			bindProperties(def)
			bindFlattened := func(ref string) {
				if ref == "" {
					return
				}
				add(defBinding{def: ref, goType: goType, flattened: true})
				bindProperties(s.defs[ref])
			}
			for _, alternative := range schemaList(def["anyOf"]) {
				alternativeNode := schemaObject(alternative)
				bindProperties(alternativeNode)
				bindFlattened(schemaRef(alternativeNode))
				for _, oneOf := range schemaList(alternativeNode["oneOf"]) {
					bindFlattened(schemaRef(schemaObject(oneOf)))
				}
			}
			for _, oneOf := range schemaList(def["oneOf"]) {
				bindFlattened(schemaRef(schemaObject(oneOf)))
			}
		}
	}
	return result, nil
}

// sideDirections are the directions of the x-methods sides.
var sideDirections = map[string]direction{
	"agent":    directionClientToAgent,
	"client":   directionAgentToClient,
	"protocol": directionBoth,
	"proxy":    directionProxy,
}

// methodByName returns the only methodTable entry with a name and kind.
// It reports false when there is none, or one for each of several
// directions, such as for mcp/message requests and notifications.
func methodByName(name string, notification bool) (methodInfo, bool) {
	var found []methodInfo
	for key, info := range methodTable {
		if key.name == name && key.notification == notification {
			found = append(found, info)
		}
	}
	if len(found) != 1 {
		return methodInfo{}, false
	}
	return found[0], true
}

// aliasTarget returns the $def that a $def is an alias of (an allOf of one
// $ref and annotations, which is a Go type alias), or the name itself.
func (s *codegenSchema) aliasTarget(name string) string {
	def := s.defs[name]
	allOf := schemaList(def["allOf"])
	if def["properties"] != nil || def["anyOf"] != nil || len(allOf) != 1 {
		return name
	}
	if target := schemaRef(schemaObject(allOf[0])); target != "" {
		return s.aliasTarget(target)
	}
	return name
}

// nestedUnions are union variants that are unions themselves. The walk
// cannot find their Go interface by decoding, because decoding returns a
// variant of the inner union.
var nestedUnions = map[string]reflect.Type{
	"StateUpdate": reflect.TypeFor[StateUpdate](),
}

// manualBindings are $defs that hand-written types reach in a way the walk
// cannot see: the forms of SessionConfigSelectOptions, and the data of
// Error, which is raw JSON with typed accessors.
var manualBindings = map[string][]defBinding{
	"SessionConfigSelectOptions": {
		{def: "SessionConfigSelectOption", goType: reflect.TypeFor[SessionConfigSelectOption]()},
		{def: "SessionConfigSelectGroup", goType: reflect.TypeFor[SessionConfigSelectGroup]()},
	},
	"Error": {
		{def: "UnsupportedProtocolVersionErrorData", goType: reflect.TypeFor[UnsupportedProtocolVersionErrorData]()},
		{def: "SessionNotFoundErrorData", goType: reflect.TypeFor[SessionNotFoundErrorData]()},
	},
	"MessageMcpResponse": {
		{def: "McpError", goType: reflect.TypeFor[MCPError]()},
	},
}

func mustJSONNoT(value any) []byte {
	data, err := json.Marshal(value, json.Deterministic(true))
	if err != nil {
		panic(err)
	}
	return data
}

// notGenerated are the $defs that have no Go type of their own, with the
// reason.
var notGenerated = map[string]string{
	"AgentRequest":       "JSON-RPC envelope aggregate; internal/jsonrpc",
	"AgentResponse":      "JSON-RPC envelope aggregate; internal/jsonrpc",
	"AgentNotification":  "JSON-RPC envelope aggregate; internal/jsonrpc",
	"ClientRequest":      "JSON-RPC envelope aggregate; internal/jsonrpc",
	"ClientResponse":     "JSON-RPC envelope aggregate; internal/jsonrpc",
	"ClientNotification": "JSON-RPC envelope aggregate; internal/jsonrpc",
	"ExtRequest":         "extension methods are raw JSON",
	"ExtResponse":        "extension methods are raw JSON",
	"ExtNotification":    "extension methods are raw JSON",
	"ProxyRequest":       "JSON-RPC envelope aggregate; internal/jsonrpc",
	"ProxyResponse":      "JSON-RPC envelope aggregate; internal/jsonrpc",
	"ProxyNotification":  "JSON-RPC envelope aggregate; internal/jsonrpc",
	// The Go types are aliases (type X = Y), so they have the Go type of the
	// def that they are an alias of.
	"InitializeProxyRequest":  "Go type alias of InitializeRequest",
	"InitializeProxyResponse": "Go type alias of InitializeResponse",
}

// sharedVariantDefs are $defs that several variants of one union use, so
// that each variant has a Go type of its own with the same fields.
var sharedVariantDefs = map[string]bool{
	"ContentChunk":        true,
	"CursorMessageAnchor": true,
}

// TestSchemaDefsHaveGoTypes checks that every $def reached from a method
// has a Go type, and that every $def is either reached or listed in
// notGenerated with a reason.
func TestSchemaDefsHaveGoTypes(t *testing.T) {
	t.Parallel()
	schema := loadCodegenSchema(t)
	bound := map[string][]string{}
	for _, binding := range codegenBindings(t) {
		name := binding.goType.String()
		if binding.flattened {
			name += " (flattened)"
		}
		if !slices.Contains(bound[binding.def], name) {
			bound[binding.def] = append(bound[binding.def], name)
		}
	}
	for _, name := range slices.Sorted(maps.Keys(schema.defs)) {
		_, skipped := notGenerated[name]
		switch {
		case len(bound[name]) == 0 && !skipped:
			t.Errorf("$defs.%s has no Go type and no reason in notGenerated", name)
		case len(bound[name]) > 0 && skipped:
			t.Errorf("$defs.%s is bound to %v but listed in notGenerated", name, bound[name])
		}
	}
	// A def with several Go types must be a shared variant (ContentChunk),
	// a def that is flattened into its parents, or a def that is also the
	// type of a conflicting flattened field, which is raw JSON.
	for name, goTypes := range bound {
		if len(goTypes) < 2 {
			continue
		}
		other := 0
		for _, goType := range goTypes {
			if !strings.HasSuffix(goType, "(flattened)") && goType != "jsontext.Value" {
				other++
			}
		}
		if !sharedVariantDefs[name] && other > 1 {
			t.Errorf("$defs.%s has several Go types: %v", name, goTypes)
		}
	}
	// nestedUnions must list every union variant that is itself a union.
	for name, def := range schema.defs {
		alternatives := schemaList(def["anyOf"])
		if def["properties"] != nil || unionTagOf(alternatives) == "" {
			continue
		}
		for _, variant := range variantsOf(alternatives, unionTagOf(alternatives)) {
			variantDef := schema.defs[variant.ref]
			if variantDef == nil || variantDef["properties"] != nil {
				continue
			}
			if unionTagOf(schemaList(variantDef["anyOf"])) != "" {
				if _, ok := nestedUnions[variant.ref]; !ok {
					t.Errorf("$defs.%s variant %q is the union %s; add it to nestedUnions", name, variant.tagValue, variant.ref)
				}
			}
		}
	}
}

// upsertTargets returns the defs whose optional fields are patch fields,
// computed from x-state as the spec defines it.
func (s *codegenSchema) upsertTargets() map[string]bool {
	result := map[string]bool{}
	for _, alternative := range schemaList(s.defs["SessionUpdate"]["anyOf"]) {
		node := schemaObject(alternative)
		for _, rule := range schemaList(schemaObject(node["x-state"])["session"]) {
			ruleObject := schemaObject(rule)
			if ruleObject["action"] == "upsert" && ruleObject["value"] == nil && ruleObject["field"] == nil {
				result[schemaRef(node)] = true
			}
		}
	}
	return result
}

// expectedKinds maps an integer format to its Go kind.
var expectedKinds = map[string]reflect.Kind{
	"uint16": reflect.Uint16,
	"uint32": reflect.Uint32,
	"uint64": reflect.Uint64,
	"int64":  reflect.Int64,
	"int32":  reflect.Int32,
	"double": reflect.Float64,
}

// TestSchemaStructFields checks the Go fields of every object $def: each
// property has a field with its JSON name, required members are not
// omitzero, optional members are, optional scalars are pointers, patch
// fields are exactly the optional fields of upsert updates, and numeric
// fields have the Go kind of the schema format.
func TestSchemaStructFields(t *testing.T) {
	t.Parallel()
	schema := loadCodegenSchema(t)
	upserts := schema.upsertTargets()
	for _, binding := range codegenBindings(t) {
		def := schema.defs[binding.def]
		goType := binding.goType
		if goType.Kind() != reflect.Struct || def["properties"] == nil || goType.NumField() == 0 || !goType.Field(0).IsExported() {
			continue
		}
		required := schemaStrings(def["required"])
		for name, property := range schemaObject(def["properties"]) {
			propertyNode := schemaObject(property)
			where := fmt.Sprintf("$defs.%s.properties.%s (%s)", binding.def, name, goType.Name())
			structField, omitzero, ok := jsonField(goType, name)
			if !ok {
				if _, isConst := propertyNode["const"]; !isConst {
					t.Errorf("%s: no Go field", where)
				}
				continue
			}
			isRequired := slices.Contains(required, name) && !binding.flattened
			if isRequired == omitzero {
				t.Errorf("%s: required=%v but omitzero=%v", where, isRequired, omitzero)
			}
			wantPatch := upserts[binding.def] && !isRequired
			if isPatchType(structField.Type) != wantPatch {
				t.Errorf("%s: patch=%v, want %v", where, isPatchType(structField.Type), wantPatch)
			}
			fieldType := structField.Type
			if !isRequired && !isPatchType(fieldType) {
				switch fieldType.Kind() {
				case reflect.Bool, reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
					reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Float32, reflect.Float64:
					t.Errorf("%s: optional %s is not a pointer; its zero value would be left out", where, fieldType)
				}
			}
			types := schemaTypes(propertyNode)
			format, _ := propertyNode["format"].(string)
			if len(types) == 1 && (types[0] == "integer" || types[0] == "number") {
				if want, ok := expectedKinds[format]; ok && baseGoType(fieldType).Kind() != want {
					t.Errorf("%s: format %s is Go %s", where, format, baseGoType(fieldType))
				}
			}
		}
	}
}

// structExamples returns the examples of an object def: one per variant
// of an object-level anyOf, otherwise one.
func structExamples(schema *codegenSchema, def map[string]any, maximal bool) []map[string]any {
	builder := &exampleBuilder{schema: schema, maximal: maximal}
	alternatives := schemaList(def["anyOf"])
	if alternatives == nil {
		return []map[string]any{builder.object(def, 0, 0)}
	}
	var result []map[string]any
	for index := range variantsOf(alternatives, unionTagOf(alternatives)) {
		result = append(result, builder.object(def, index, 0))
	}
	return result
}

// TestSchemaStructRoundTrip decodes the minimal and the maximal example of
// every object $def strictly, encodes it again and compares the JSON. It
// also checks that each required member is required, that null is
// accepted where the schema allows it, and that unknown members are
// ignored.
func TestSchemaStructRoundTrip(t *testing.T) {
	t.Parallel()
	schema := loadCodegenSchema(t)
	for _, binding := range codegenBindings(t) {
		def := schema.defs[binding.def]
		goType := binding.goType
		if binding.flattened || goType.Kind() != reflect.Struct || def["properties"] == nil || goType.NumField() == 0 || !goType.Field(0).IsExported() {
			continue
		}
		t.Run(binding.def+"/"+goType.Name(), func(t *testing.T) {
			t.Parallel()
			for _, maximal := range []bool{false, true} {
				for _, example := range structExamples(schema, def, maximal) {
					checkStructExample(t, schema, binding, def, example)
				}
			}
		})
	}
}

func checkStructExample(t *testing.T, schema *codegenSchema, binding defBinding, def map[string]any, example map[string]any) {
	t.Helper()
	data := mustJSON(t, example)
	pointer, err := decodeExample(binding.goType, data)
	if err != nil {
		t.Errorf("decode %s: %v", data, err)
		return
	}
	encoded, err := encodeExample(pointer)
	if err != nil {
		t.Errorf("encode %s: %v", data, err)
		return
	}
	var want, got any
	_ = json.Unmarshal(data, &want)
	_ = json.Unmarshal(encoded, &got)
	if path, ok := sameJSON(want, got, "$"); !ok {
		t.Errorf("round trip differs at %s\nwant: %s\ngot:  %s", path, data, encoded)
	}
	// Unknown members are ignored.
	withUnknown := maps.Clone(example)
	withUnknown["futureMember"] = map[string]any{"x": 1.0}
	if _, err := decodeExample(binding.goType, mustJSON(t, withUnknown)); err != nil {
		t.Errorf("unknown member rejected: %v", err)
	}
	required := schemaStrings(def["required"])
	for name := range example {
		if !slices.Contains(required, name) {
			continue
		}
		without := maps.Clone(example)
		delete(without, name)
		if _, err := decodeExample(binding.goType, mustJSON(t, without)); err == nil {
			t.Errorf("accepted %s without required member %q", binding.def, name)
		}
		withNull := maps.Clone(example)
		withNull[name] = nil
		if _, err := decodeExample(binding.goType, mustJSON(t, withNull)); err == nil {
			t.Errorf("accepted %s with required member %q null", binding.def, name)
		}
	}
	for name, property := range schemaObject(def["properties"]) {
		propertyNode := schemaObject(property)
		if slices.Contains(required, name) {
			continue
		}
		if !schemaNullable(propertyNode) && propertyNode["x-deserialize-default-on-null"] != true {
			continue
		}
		withNull := maps.Clone(example)
		withNull[name] = nil
		// An if/then can require the member when another member is present.
		if slices.Contains(schemaStrings(schemaObject(def["then"])["required"]), name) {
			for _, condition := range schemaStrings(schemaObject(def["if"])["required"]) {
				delete(withNull, condition)
			}
		}
		if _, err := decodeExample(binding.goType, mustJSON(t, withNull)); err != nil {
			t.Errorf("rejected null for nullable member %q: %v", name, err)
		}
	}
}

// TestSchemaUnions checks every tagged union: each variant decodes to its
// own Go type and encodes again with the discriminator first, an unknown
// value decodes to Other<Union> with the raw JSON kept, and a missing
// discriminator is an error.
func TestSchemaUnions(t *testing.T) {
	t.Parallel()
	schema := loadCodegenSchema(t)
	for _, binding := range codegenBindings(t) {
		if binding.goType.Kind() != reflect.Interface {
			continue
		}
		def := schema.defs[binding.def]
		alternatives := schemaList(def["anyOf"])
		tag := unionTagOf(alternatives)
		if tag == "" {
			continue // ResourceContents is untagged
		}
		t.Run(binding.def, func(t *testing.T) {
			t.Parallel()
			builder := &exampleBuilder{schema: schema, maximal: true}
			concrete := map[reflect.Type]string{}
			open := false
			for index, variant := range variantsOf(alternatives, tag) {
				if variant.none {
					continue
				}
				if variant.other {
					open = true
				}
				data := mustJSON(t, builder.unionVariant(alternatives, index, 0))
				pointer, err := decodeExample(binding.goType, data)
				if err != nil {
					t.Errorf("variant %q: decode %s: %v", variant.tagValue, data, err)
					continue
				}
				value := pointer.Elem().Elem()
				if previous, ok := concrete[value.Type()]; ok {
					t.Errorf("variants %q and %q decode to the same type %s", previous, variant.tagValue, value.Type())
				}
				concrete[value.Type()] = variant.tagValue
				encoded, err := encodeExample(pointer)
				if err != nil {
					t.Errorf("variant %q: encode: %v", variant.tagValue, err)
					continue
				}
				if !variant.other && !bytes.HasPrefix(encoded, []byte(`{"`+tag+`":`)) {
					t.Errorf("variant %q: discriminator is not the first member: %s", variant.tagValue, encoded)
				}
				var want, got any
				_ = json.Unmarshal(data, &want)
				_ = json.Unmarshal(encoded, &got)
				if path, ok := sameJSON(want, got, "$"); !ok {
					t.Errorf("variant %q: round trip differs at %s\nwant: %s\ngot:  %s", variant.tagValue, path, data, encoded)
				}
				if variant.other {
					if value.Type().Elem().Name() != "Other"+binding.goType.Name() {
						t.Errorf("unknown value decoded to %s", value.Type())
					}
					raw := value.Elem().FieldByName("Raw").Bytes()
					if !bytes.Equal(raw, data) {
						t.Errorf("Other%s.Raw = %s, want %s", binding.goType.Name(), raw, data)
					}
				}
				var object map[string]any
				_ = json.Unmarshal(data, &object)
				delete(object, tag)
				if _, err := decodeExample(binding.goType, mustJSON(t, object)); err == nil {
					t.Errorf("variant %q: accepted an object without %q", variant.tagValue, tag)
				}
			}
			if !open {
				data := fmt.Appendf(nil, `{%q:%q}`, tag, customTag)
				if _, err := decodeExample(binding.goType, data); err == nil {
					t.Errorf("closed union accepted %s", data)
				}
			}
		})
	}
}

// goConstants returns the constants of each named type in the given files.
func goConstants(t *testing.T, files ...string) map[string][]string {
	t.Helper()
	result := map[string][]string{}
	fileSet := token.NewFileSet()
	for _, name := range files {
		file, err := parser.ParseFile(fileSet, name, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		for _, declaration := range file.Decls {
			general, ok := declaration.(*ast.GenDecl)
			if !ok || general.Tok != token.CONST {
				continue
			}
			for _, spec := range general.Specs {
				valueSpec := spec.(*ast.ValueSpec)
				typeName, ok := valueSpec.Type.(*ast.Ident)
				if !ok {
					continue
				}
				for _, value := range valueSpec.Values {
					result[typeName.Name] = append(result[typeName.Name], constantText(value))
				}
			}
		}
	}
	return result
}

func constantText(expression ast.Expr) string {
	switch expression := expression.(type) {
	case *ast.BasicLit:
		if expression.Kind == token.STRING {
			text, _ := strconv.Unquote(expression.Value)
			return text
		}
		return expression.Value
	case *ast.UnaryExpr:
		return expression.Op.String() + constantText(expression.X)
	}
	return fmt.Sprintf("%T", expression)
}

func constText(value any) string {
	switch value := value.(type) {
	case string:
		return value
	case float64:
		return strconv.FormatFloat(value, 'f', -1, 64)
	}
	return fmt.Sprint(value)
}

// schemaEnums returns the values and openness of every enum in the
// schema, keyed by the def name, or by "Def.property" for a discriminator
// of an object-level anyOf.
func (s *codegenSchema) schemaEnums() map[string]schemaEnum {
	result := map[string]schemaEnum{}
	for name, def := range s.defs {
		alternatives := schemaList(def["anyOf"])
		if alternatives == nil {
			alternatives = schemaList(def["oneOf"])
		}
		if alternatives == nil {
			continue
		}
		if def["properties"] == nil && isEnumAlternatives(alternatives) {
			enum := schemaEnum{}
			for _, alternative := range alternatives {
				if value, ok := schemaObject(alternative)["const"]; ok {
					enum.values = append(enum.values, constText(value))
				} else {
					enum.open = true
				}
			}
			result[name] = enum
			continue
		}
		if def["properties"] != nil && def["anyOf"] != nil {
			tag := unionTagOf(alternatives)
			enum := schemaEnum{}
			for _, variant := range variantsOf(alternatives, tag) {
				switch {
				case variant.other:
					enum.open = true
				case variant.tagValue != "":
					enum.values = append(enum.values, variant.tagValue)
				}
			}
			result[name+"."+tag] = enum
		}
	}
	return result
}

type schemaEnum struct {
	values []string
	open   bool
}

// TestSchemaEnums checks every enum: the Go constants are exactly the
// schema values, Known reports them, and an unknown value decodes for an
// open enum and fails for a closed one.
func TestSchemaEnums(t *testing.T) {
	t.Parallel()
	schema := loadCodegenSchema(t)
	constants := goConstants(t, "protocol.gen.go")
	goTypes := map[string]reflect.Type{}
	for _, binding := range codegenBindings(t) {
		goType := binding.goType
		def := schema.defs[binding.def]
		if goType.Kind() == reflect.String || goType.Kind() == reflect.Int32 {
			goTypes[binding.def] = goType
		}
		if goType.Kind() == reflect.Struct && def["properties"] != nil && def["anyOf"] != nil {
			tag := unionTagOf(schemaList(def["anyOf"]))
			if structField, _, ok := jsonField(goType, tag); ok {
				goTypes[binding.def+"."+tag] = baseGoType(structField.Type)
			}
		}
	}
	enums := schema.schemaEnums()
	for _, name := range slices.Sorted(maps.Keys(enums)) {
		enum := enums[name]
		goType, ok := goTypes[name]
		if !ok {
			t.Errorf("enum %s has no Go type", name)
			continue
		}
		got := slices.Sorted(slices.Values(constants[goType.Name()]))
		want := slices.Sorted(slices.Values(enum.values))
		if !slices.Equal(got, want) {
			t.Errorf("enum %s (%s): Go constants %v, schema values %v", name, goType.Name(), got, want)
		}
		for _, value := range enum.values {
			candidate := reflect.New(goType).Elem()
			if goType.Kind() == reflect.String {
				candidate.SetString(value)
			} else {
				number, _ := strconv.ParseInt(value, 10, 64)
				candidate.SetInt(number)
			}
			if !candidate.MethodByName("Known").Call(nil)[0].Bool() {
				t.Errorf("enum %s: %s.Known(%q) = false", name, goType.Name(), value)
			}
		}
		unknown := []byte(strconv.Quote(customTag))
		if goType.Kind() == reflect.Int32 {
			unknown = []byte("12345")
		}
		_, err := decodeExample(goType, unknown)
		if enum.open && err != nil {
			t.Errorf("open enum %s rejected %s: %v", name, unknown, err)
		}
		if !enum.open && err == nil {
			t.Errorf("closed enum %s accepted %s", name, unknown)
		}
	}
}

// schemaMethodKeys returns the methods of the x-methods of a schema file
// as method table keys, with the x-methods entry of each.
func schemaMethodKeys(t *testing.T, path string) map[methodKey]map[string]any {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var root map[string]any
	if err := json.Unmarshal(data, &root); err != nil {
		t.Fatal(err)
	}
	result := map[methodKey]map[string]any{}
	for side, entries := range schemaObject(root["x-methods"]) {
		direction, ok := sideDirections[side]
		if !ok {
			t.Fatalf("%s: unknown x-methods side %q", path, side)
		}
		for method, entry := range schemaObject(entries) {
			entryObject := schemaObject(entry)
			for _, key := range []string{"request", "notification"} {
				if _, ok := entryObject[key]; ok {
					result[methodKey{name: method, direction: direction, notification: key == "notification"}] = entryObject
				}
			}
		}
	}
	return result
}

// metaMethodNames returns the methods of a meta file as "side name"
// strings.
func metaMethodNames(t *testing.T, path string) map[string]bool {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var meta map[string]any
	if err := json.Unmarshal(data, &meta); err != nil {
		t.Fatal(err)
	}
	if version, _ := meta["version"].(float64); version != 2 {
		t.Errorf("%s: version %v", path, meta["version"])
	}
	result := map[string]bool{}
	for side := range sideDirections {
		for _, method := range schemaObject(meta[side+"Methods"]) {
			result[side+" "+method.(string)] = true
		}
	}
	return result
}

// TestSchemaMethods checks methods.gen.go against the x-methods of both
// schemas and their meta files: every method, its direction, its params
// and result types, and that a method is unstable when only the unstable
// schema has it.
func TestSchemaMethods(t *testing.T) {
	t.Parallel()
	schema := loadCodegenSchema(t)
	unstableMethods := schemaMethodKeys(t, "schema/schema.unstable.json")
	stableMethods := schemaMethodKeys(t, "schema/schema.json")
	for key := range stableMethods {
		if _, ok := unstableMethods[key]; !ok {
			t.Errorf("method %v is in schema.json but not in schema.unstable.json", key)
		}
	}
	for _, files := range [][2]string{
		{"schema/schema.json", "schema/meta.json"},
		{"schema/schema.unstable.json", "schema/meta.unstable.json"},
	} {
		names := map[string]bool{}
		for side, entries := range schemaObject(loadSchemaRoot(t, files[0])["x-methods"]) {
			for method := range schemaObject(entries) {
				names[side+" "+method] = true
			}
		}
		if meta := metaMethodNames(t, files[1]); !maps.Equal(meta, names) {
			t.Errorf("%s methods %v differ from the x-methods of %s %v", files[1], meta, files[0], names)
		}
	}
	for key, entryObject := range unstableMethods {
		info, ok := methodTable[key]
		if !ok {
			t.Errorf("method %v is not in methodTable", key)
			continue
		}
		if _, stable := stableMethods[key]; info.unstable == stable {
			t.Errorf("method %v: unstable=%v", key, info.unstable)
		}
		if !key.notification && info.newResult == nil {
			t.Errorf("method %v: request without a result type", key)
		}
		if key.notification && info.newResult != nil {
			t.Errorf("method %v: notification with a result type", key)
		}
		paramsKey := "request"
		if key.notification {
			paramsKey = "notification"
		}
		check := func(member string, newValue func() any) {
			ref, ok := entryObject[member].(string)
			if !ok || newValue == nil {
				return
			}
			defName := strings.TrimPrefix(ref, "#/$defs/")
			def := schema.defs[defName]
			// A def that is an alias of another def has the Go type of the
			// other def.
			goName := reflect.TypeOf(newValue()).Elem().Name()
			if want := schema.aliasTarget(defName); !strings.EqualFold(strings.ReplaceAll(goName, "MCP", "Mcp"), want) && goName != "Value" {
				t.Errorf("method %v: %s is %s, want %s", key, member, goName, want)
			}
			side := ""
			for name, direction := range sideDirections {
				if direction == key.direction {
					side = name
				}
			}
			if def["x-method"] != key.name || def["x-side"] != side {
				t.Errorf("method %v: $defs.%s has x-method %v x-side %v", key, defName, def["x-method"], def["x-side"])
			}
		}
		check(paramsKey, info.newParams)
		if !key.notification {
			check("result", info.newResult)
		}
	}
	for key := range methodTable {
		if _, ok := unstableMethods[key]; !ok {
			t.Errorf("methodTable has %v, which the schema does not define", key)
		}
	}
}

// loadSchemaRoot reads a schema file.
func loadSchemaRoot(t *testing.T, path string) map[string]any {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var root map[string]any
	if err := json.Unmarshal(data, &root); err != nil {
		t.Fatal(err)
	}
	return root
}

// constraintCheck says where a schema constraint is enforced.
type constraintCheck string

const (
	checkedByType    constraintCheck = "type"    // the Go type rejects it on decode
	checkedByDecoder constraintCheck = "decoder" // strict decoding rejects it
	checkedByAgent   constraintCheck = "agent"   // agent.Conn rejects the request (agent/validate.go)
	notChecked       constraintCheck = "none"
)

// constraintInventory lists every value constraint of the schema (minItems,
// minimum, maximum, minLength, maxLength, propertyNames, string formats),
// an input that violates only that constraint, and where the SDK checks it.
// TestCodegenConstraintInventory checks that the list is complete and that
// strict decoding behaves as listed.
var constraintInventory = []struct {
	path   string
	target func() any
	input  string
	check  constraintCheck
}{
	{"minItems $defs.RequestPermissionRequest.properties.options", func() any { return new(RequestPermissionRequest) }, `{"sessionId":"s","title":"t","options":[]}`, checkedByDecoder},
	{"minItems $defs.Diff.properties.changes", func() any { return new(Diff) }, `{"changes":[]}`, checkedByDecoder},
	{"minItems $defs.StringPropertySchema.properties.enum", func() any { return new(StringPropertySchema) }, `{"enum":[]}`, checkedByDecoder},
	{"minItems $defs.StringPropertySchema.properties.oneOf", func() any { return new(StringPropertySchema) }, `{"oneOf":[]}`, checkedByDecoder},
	{"minItems $defs.StringMultiSelectItems.properties.enum", func() any { return new(StringMultiSelectItems) }, `{"enum":[]}`, checkedByDecoder},
	{"minItems $defs.TitledMultiSelectItems.properties.anyOf", func() any { return new(TitledMultiSelectItems) }, `{"anyOf":[]}`, checkedByDecoder},
	{"minItems $defs.SessionConfigSelectOptions.anyOf.0", func() any { return new(SessionConfigSelectOptions) }, `[]`, checkedByDecoder},
	{"minItems $defs.SessionConfigSelectOptions.anyOf.1", func() any { return new(SessionConfigSelectOptions) }, `[]`, checkedByDecoder},
	{"minItems $defs.SessionConfigSelectGroup.properties.options", func() any { return new(SessionConfigSelectGroup) }, `{"groupId":"g","name":"G","options":[]}`, checkedByDecoder},
	{"minItems $defs.SystemPrompt.properties.content", func() any { return new(SystemPrompt) }, `{"mode":"append","content":[]}`, checkedByDecoder},
	{"minItems $defs.PromptRequest.properties.prompt", func() any { return new(PromptRequest) }, `{"sessionId":"s","prompt":[]}`, checkedByDecoder},
	{"minimum $defs.Annotations.properties.priority", func() any { return new(Annotations) }, `{"priority":-0.5}`, notChecked},
	{"maximum $defs.Annotations.properties.priority", func() any { return new(Annotations) }, `{"priority":1.5}`, notChecked},
	{"minimum $defs.ResourceLink.properties.size", func() any { return new(ResourceLink) }, `{"name":"n","uri":"file:///a","size":-1}`, checkedByType},
	{"minimum $defs.ToolCallLocation.properties.line", func() any { return new(ToolCallLocation) }, `{"path":"/a","line":0}`, notChecked},
	{"minimum $defs.StringPropertySchema.properties.minLength", func() any { return new(StringPropertySchema) }, `{"minLength":-1}`, checkedByType},
	{"minimum $defs.StringPropertySchema.properties.maxLength", func() any { return new(StringPropertySchema) }, `{"maxLength":-1}`, checkedByType},
	{"minimum $defs.MultiSelectPropertySchema.properties.minItems", func() any { return new(MultiSelectPropertySchema) }, `{"items":{"type":"string","enum":["a"]},"minItems":-1}`, checkedByType},
	{"minimum $defs.MultiSelectPropertySchema.properties.maxItems", func() any { return new(MultiSelectPropertySchema) }, `{"items":{"type":"string","enum":["a"]},"maxItems":-1}`, checkedByType},
	{"minimum $defs.ProtocolVersion", func() any { return new(ProtocolVersion) }, `-1`, checkedByType},
	{"maximum $defs.ProtocolVersion", func() any { return new(ProtocolVersion) }, `65536`, checkedByType},
	{"minimum $defs.TerminalSize.properties.cols", func() any { return new(TerminalSize) }, `{"cols":0,"rows":1}`, notChecked},
	{"minimum $defs.TerminalSize.properties.rows", func() any { return new(TerminalSize) }, `{"cols":1,"rows":0}`, notChecked},
	{"maximum $defs.TerminalSize.properties.cols", func() any { return new(TerminalSize) }, `{"cols":65536,"rows":1}`, checkedByType},
	{"maximum $defs.TerminalSize.properties.rows", func() any { return new(TerminalSize) }, `{"cols":1,"rows":65536}`, checkedByType},
	{"minimum $defs.UsageUpdate.properties.used", func() any { return new(UsageUpdate) }, `{"used":-1,"size":1}`, checkedByType},
	{"minimum $defs.UsageUpdate.properties.size", func() any { return new(UsageUpdate) }, `{"used":1,"size":-1}`, checkedByType},
	{"minLength $defs.Notice.properties.title", func() any { return new(Notice) }, `{"severity":"info","title":""}`, notChecked},
	{"minLength $defs.IdempotencyKey", func() any { return new(PromptRequest) }, `{"sessionId":"s","prompt":[{"type":"text","text":"x"}],"idempotencyKey":""}`, checkedByAgent},
	{"maxLength $defs.IdempotencyKey", func() any { return new(PromptRequest) }, `{"sessionId":"s","prompt":[{"type":"text","text":"x"}],"idempotencyKey":"` + strings.Repeat("k", 256) + `"}`, checkedByAgent},
	{"propertyNames $defs.ElicitationSessionScope", func() any { return new(CreateElicitationRequest) }, `{"mode":"url","message":"m","elicitationId":"e","url":"https://example.com","sessionId":"s","requestId":1}`, checkedByDecoder},
	{"propertyNames $defs.ElicitationRequestScope", func() any { return new(CreateElicitationRequest) }, `{"mode":"url","message":"m","elicitationId":"e","url":"https://example.com","requestId":1,"toolCallId":"c"}`, checkedByDecoder},
	{"propertyNames $defs.TitledMultiSelectItems", func() any { return new(MultiSelectItems) }, `{"type":"titled","anyOf":[{"const":"a","title":"A"}]}`, notChecked},
	{"format $defs.ImageContent.properties.uri", func() any { return new(ImageContent) }, `{"data":"aGk=","mimeType":"image/png","uri":"not a uri"}`, notChecked},
	{"format $defs.Icon.properties.src", func() any { return new(Icon) }, `{"src":"not a uri"}`, notChecked},
	{"format $defs.ResourceLink.properties.uri", func() any { return new(ResourceLink) }, `{"name":"n","uri":"not a uri"}`, notChecked},
	{"format $defs.TextResourceContents.properties.uri", func() any { return new(TextResourceContents) }, `{"uri":"not a uri","text":"x"}`, notChecked},
	{"format $defs.BlobResourceContents.properties.uri", func() any { return new(BlobResourceContents) }, `{"uri":"not a uri","blob":"aGk="}`, notChecked},
	{"format $defs.ElicitationUrlMode.properties.url", func() any { return new(CreateElicitationRequest) }, `{"mode":"url","message":"m","elicitationId":"e","url":"not a uri","sessionId":"s"}`, notChecked},
	{"format $defs.McpServerHttp.properties.url", func() any { return new(MCPServerHTTP) }, `{"name":"n","url":"not a uri"}`, notChecked},
	{"format $defs.SessionInfo.properties.updatedAt", func() any { return new(SessionInfo) }, `{"sessionId":"s","cwd":"/w","updatedAt":"yesterday"}`, notChecked},
	{"format $defs.SessionInfoUpdate.properties.updatedAt", func() any { return new(SessionInfoUpdate) }, `{"updatedAt":"yesterday"}`, notChecked},
	{"contentEncoding $defs.ImageContent.properties.data", func() any { return new(ImageContent) }, `{"data":"not base64!","mimeType":"image/png"}`, notChecked},
	{"contentEncoding $defs.AudioContent.properties.data", func() any { return new(AudioContent) }, `{"data":"not base64!","mimeType":"audio/wav"}`, notChecked},
	{"contentEncoding $defs.BlobResourceContents.properties.blob", func() any { return new(BlobResourceContents) }, `{"uri":"file:///a","blob":"not base64!"}`, notChecked},
	{"contentEncoding $defs.TerminalOutput.properties.data", func() any { return new(TerminalOutput) }, `{"data":"not base64!"}`, notChecked},
	{"contentEncoding $defs.TerminalOutputChunk.properties.data", func() any { return new(TerminalOutputChunk) }, `{"terminalId":"t","data":"not base64!"}`, notChecked},
	// Unstable.
	{"format $defs.ProviderCurrentConfig.properties.baseUrl", func() any { return new(ProviderCurrentConfig) }, `{"apiType":"openai","baseUrl":"not a uri"}`, notChecked},
	{"format $defs.SetProviderRequest.properties.baseUrl", func() any { return new(SetProviderRequest) }, `{"providerId":"p","apiType":"openai","baseUrl":"not a uri"}`, notChecked},
	{"minimum $defs.Usage.properties.totalTokens", func() any { return new(Usage) }, `{"totalTokens":-1,"inputTokens":1,"outputTokens":1}`, checkedByType},
	{"minimum $defs.Usage.properties.inputTokens", func() any { return new(Usage) }, `{"totalTokens":1,"inputTokens":-1,"outputTokens":1}`, checkedByType},
	{"minimum $defs.Usage.properties.outputTokens", func() any { return new(Usage) }, `{"totalTokens":1,"inputTokens":1,"outputTokens":-1}`, checkedByType},
	{"minimum $defs.Usage.properties.thoughtTokens", func() any { return new(Usage) }, `{"totalTokens":1,"inputTokens":1,"outputTokens":1,"thoughtTokens":-1}`, checkedByType},
	{"minimum $defs.Usage.properties.cachedReadTokens", func() any { return new(Usage) }, `{"totalTokens":1,"inputTokens":1,"outputTokens":1,"cachedReadTokens":-1}`, checkedByType},
	{"minimum $defs.Usage.properties.cachedWriteTokens", func() any { return new(Usage) }, `{"totalTokens":1,"inputTokens":1,"outputTokens":1,"cachedWriteTokens":-1}`, checkedByType},
	{"minItems $defs.PromptSuggestion.properties.prompt", func() any { return new(PromptSuggestion) }, `{"prompt":[]}`, checkedByDecoder},
}

// TestCodegenConstraintInventory checks that constraintInventory names
// every value constraint of the schema, and that strict decoding rejects
// exactly the inputs listed as checked by the type or the decoder. It is
// an inventory, not a judgment: see the regression tests below for the
// constraints that matter.
func TestCodegenConstraintInventory(t *testing.T) {
	t.Parallel()
	schema := loadCodegenSchema(t)
	listed := map[string]bool{}
	for _, entry := range constraintInventory {
		listed[entry.path] = true
	}
	var walk func(node any, path string)
	walk = func(node any, path string) {
		switch node := node.(type) {
		case map[string]any:
			for _, keyword := range []string{"minItems", "maxItems", "minimum", "maximum", "minLength", "maxLength", "propertyNames", "contentEncoding"} {
				value, ok := node[keyword]
				if !ok {
					continue
				}
				if _, isSchema := value.(map[string]any); isSchema && keyword != "propertyNames" {
					continue // a property with this name, not a constraint
				}
				if !listed[keyword+" "+path] {
					t.Errorf("constraint %s %s is not in constraintInventory", keyword, path)
				}
			}
			if format, ok := node["format"].(string); ok && (format == "uri" || format == "date-time") && !listed["format "+path] {
				t.Errorf("constraint format %s is not in constraintInventory", path)
			}
			for key, value := range node {
				walk(value, path+"."+key)
			}
		case []any:
			for index, value := range node {
				walk(value, fmt.Sprintf("%s.%d", path, index))
			}
		}
	}
	for name, def := range schema.defs {
		walk(def, "$defs."+name)
	}
	for _, entry := range constraintInventory {
		err := json.Unmarshal([]byte(entry.input), entry.target(), decodeOptions(true))
		rejected := err != nil
		wantRejected := entry.check == checkedByType || entry.check == checkedByDecoder
		if rejected != wantRejected {
			t.Errorf("%s: strict decoding rejected=%v (%v), inventory says %q", entry.path, rejected, err, entry.check)
		}
	}
}

// TestCodegenElicitationScope checks that an elicitation names exactly one
// scope: a session (optionally a tool call) or a request.
//
// Regression (spec review 2026-12-02). Before the fix: CreateElicitationRequest decodes and encodes with no scope, or with
// both scopes; the generator merges the oneOf alternatives as optional
// fields and drops their required members and propertyNames.
// Schema: $defs.ElicitationFormMode.oneOf, $defs.ElicitationUrlMode.oneOf,
// $defs.CreateElicitationRequest.anyOf.2.oneOf, $defs.ElicitationSessionScope
// (required sessionId, propertyNames not requestId), $defs.ElicitationRequestScope
// (required requestId, propertyNames not sessionId or toolCallId).
func TestCodegenElicitationScope(t *testing.T) {
	t.Parallel()
	const form = `"mode":"form","message":"m","requestedSchema":{"type":"object","properties":{}}`
	valid := []string{
		`{` + form + `,"sessionId":"s"}`,
		`{` + form + `,"sessionId":"s","toolCallId":"c"}`,
		`{` + form + `,"requestId":1}`,
		`{"mode":"_example.com/custom","message":"m","requestId":"r"}`,
	}
	for _, input := range valid {
		if err := decodeStrict(input, new(CreateElicitationRequest)); err != nil {
			t.Errorf("rejected %s: %v", input, err)
		}
	}
	invalid := []string{
		`{` + form + `}`,
		`{` + form + `,"sessionId":"s","requestId":1}`,
		`{` + form + `,"toolCallId":"c","requestId":1}`,
		`{"mode":"_example.com/custom","message":"m"}`,
	}
	for _, input := range invalid {
		if err := decodeStrict(input, new(CreateElicitationRequest)); err == nil {
			t.Errorf("accepted %s", input)
		}
	}
	request := &CreateElicitationRequest{
		Mode:            ElicitationModeForm,
		Message:         "m",
		RequestedSchema: &ElicitationSchema{Type: ElicitationSchemaTypeObject, Properties: map[string]ElicitationPropertySchema{}},
	}
	if encoded, err := Marshal(request); err == nil {
		t.Errorf("encoded an elicitation without a scope: %s", encoded)
	}
	request.SessionID, request.RequestID = "s", NumberRequestID(1)
	if encoded, err := Marshal(request); err == nil {
		t.Errorf("encoded an elicitation with two scopes: %s", encoded)
	}
}

// TestCodegenZeroValueEncodeDecodes encodes the zero value of every
// generated struct. When the encoder accepts it, strict decoding must
// accept the result: encoding must not write JSON the decoder rejects.
//
// Regression (spec review 2026-12-02). Before the fix: a required closed enum is written as "" when it is zero, and the
// decoder rejects "": ElicitationSchema{} encodes {"type":"",...}. The
// encode-time checks cover required unions and raw values only.
// Schema: $defs.ElicitationSchema.properties.type ($defs.ElicitationSchemaType,
// a closed oneOf with the single value "object").
//
// Regression (spec review 2026-12-02). Before the fix: EmbeddedResource{} encodes {"resource":null}; see
// TestCodegenRequiredManualUnionOnEncode.
func TestCodegenZeroValueEncodeDecodes(t *testing.T) {
	t.Parallel()
	seen := map[reflect.Type]bool{}
	for _, binding := range codegenBindings(t) {
		goType := binding.goType
		if seen[goType] || goType.Kind() != reflect.Struct || goType.NumField() == 0 || !goType.Field(0).IsExported() {
			continue
		}
		seen[goType] = true
		encoded, err := encodeExample(reflect.New(goType))
		if err != nil {
			continue
		}
		if _, err := decodeExample(goType, encoded); err != nil {
			t.Errorf("%s{} encodes as %s, which strict decoding rejects: %v", goType.Name(), encoded, err)
		}
	}
}

// TestCodegenRequiredManualUnionOnEncode checks that a required member of
// a hand-written union type is checked on encode, like a generated union.
//
// Regression (spec review 2026-12-02). Before the fix: requiredChecks in internal/cmd/acpgen/emit.go looks up manualDefs by
// the Go type name ("ResourceContents"), but manualDefs is keyed by the
// $def name ("EmbeddedResourceResource"), so EmbeddedResource.validate has
// no nil check and a nil Resource is written as null, which the decoder
// rejects. (MultiSelectItems works only because its Go and $def names are
// the same.)
// Schema: $defs.EmbeddedResource.required ["resource"],
// $defs.EmbeddedResource.properties.resource ($ref EmbeddedResourceResource).
func TestCodegenRequiredManualUnionOnEncode(t *testing.T) {
	t.Parallel()
	var block ContentBlock = &EmbeddedResource{}
	if encoded, err := Marshal(block); err == nil {
		t.Errorf("encoded a resource block without its resource: %s", encoded)
	}
	property := &MultiSelectPropertySchema{}
	if encoded, err := Marshal(property); err == nil {
		t.Errorf("encoded a multi-select property without items: %s", encoded)
	}
}

// TestCodegenOtherVariantEncode checks that an Other<Union> value is not
// written when the decoder would not read it back as the same value.
//
// Regression (spec review 2026-12-02). Before the fix: marshalOther writes Raw (or {tag: Type}) without checking that Type
// is unknown and that Raw carries the same tag, so a known tag is written
// without its required members and the decoder rejects the message.
// Schema: $defs.ContentBlock.anyOf.5 and $defs.SessionUpdate.anyOf.24 (the
// "other" variants have not: {anyOf: [known tags]}).
func TestCodegenOtherVariantEncode(t *testing.T) {
	t.Parallel()
	values := map[string]any{
		"known tag without raw": func() *ContentBlock {
			var block ContentBlock = &OtherContentBlock{Type: "text"}
			return &block
		}(),
		"raw with another known tag": func() *SessionUpdate {
			var update SessionUpdate = &OtherSessionUpdate{Type: customTag, Raw: jsontext.Value(`{"sessionUpdate":"agent_message_chunk"}`)}
			return &update
		}(),
	}
	for name, value := range values {
		encoded, err := json.Marshal(value, marshalOptions(json.JoinOptions()))
		if err != nil {
			continue
		}
		target := reflect.New(reflect.TypeOf(value).Elem())
		if err := json.Unmarshal(encoded, target.Interface(), decodeOptions(true)); err != nil {
			t.Errorf("%s: encoded %s, which strict decoding rejects: %v", name, encoded, err)
		}
	}
}

// TestCodegenErrorDataRule checks the schema rule that code -32022 has
// data of type UnsupportedProtocolVersionErrorData, on encode and decode.
//
// Regression (spec review 2026-12-02). Before the fix: Error has no MarshalJSONTo, so {code:-32022} without data encodes
// although the decoder rejects it, and the decoder accepts any data value
// for -32022 instead of an UnsupportedProtocolVersionErrorData object.
// Schema: $defs.Error.if / $defs.Error.then (required data, data $ref
// UnsupportedProtocolVersionErrorData).
func TestCodegenErrorDataRule(t *testing.T) {
	t.Parallel()
	if encoded, err := Marshal(&Error{Code: ErrorCodeUnsupportedProtocolVersion, Message: "m"}); err == nil {
		t.Errorf("encoded %s; the decoder rejects -32022 without data", encoded)
	}
	for _, input := range []string{
		`{"code":-32022,"message":"m","data":5}`,
		`{"code":-32022,"message":"m","data":{"sessionId":"s"}}`,
	} {
		if err := decodeStrict(input, new(Error)); err == nil {
			t.Errorf("accepted %s", input)
		}
	}
	if err := decodeStrict(`{"code":-32022,"message":"m","data":{"requested":3,"supported":[2]}}`, new(Error)); err != nil {
		t.Errorf("rejected a valid -32022 error: %v", err)
	}
}

// TestCodegenErrorCodeRange checks that an error code outside the int32
// range of the schema does not turn into a different, known code.
//
// Regression (spec review 2026-12-02). Before the fix: fromRPCError converts the int64 code of the JSON-RPC runtime with
// ErrorCode(code), which truncates to int32: code 4294934694 (2^32-32602)
// becomes -32602, so errors.Is(err, ErrorCodeInvalidParams) is true.
// Schema: $defs.ErrorCode (every alternative has format int32).
func TestCodegenErrorCodeRange(t *testing.T) {
	t.Parallel()
	// The conversion of a JSON-RPC error is tested in internal/acprpc.
	var decoded Error
	if decodeStrict(`{"code":4294934694,"message":"m"}`, &decoded) == nil {
		t.Errorf("the Error decoder accepted an out-of-range code: %d", decoded.Code)
	}
}

// TestCodegenNullItems checks that strict decoding rejects null where the
// schema has no null: array items and map values.
//
// Regression (spec review 2026-12-02). Before the fix: the union unmarshalers decode null as a nil interface in every
// position, so [null] in a union array and null map values decode without
// error (and nil items encode as null); null items of string arrays decode
// as "".
// Schema: $defs.PromptRequest.properties.prompt.items ($ref ContentBlock),
// $defs.ElicitationSchema.properties.properties.additionalProperties ($ref
// ElicitationPropertySchema), $defs.McpServerStdio.properties.args.items
// (type string).
func TestCodegenNullItems(t *testing.T) {
	t.Parallel()
	inputs := map[string]func() any{
		`{"sessionId":"s","prompt":[null]}`:                 func() any { return new(PromptRequest) },
		`{"type":"object","properties":{"a":null}}`:         func() any { return new(ElicitationSchema) },
		`{"name":"n","command":"/bin/x","args":["a",null]}`: func() any { return new(MCPServerStdio) },
		`{"messageId":"m","content":[null]}`:                func() any { return new(AgentMessage) },
	}
	for input, target := range inputs {
		if err := decodeStrict(input, target()); err == nil {
			t.Errorf("accepted %s", input)
		}
	}
	if encoded, err := Marshal(&PromptRequest{SessionID: "s", Prompt: []ContentBlock{nil}}); err == nil {
		t.Errorf("encoded a nil content block: %s", encoded)
	}
}

// TestCodegenMinItems checks the minItems constraints that decide whether a
// message can be acted on: a permission request needs an option to select,
// and a select option needs a value.
//
// Regression (spec review 2026-12-02). Before the fix: RequestPermissionRequest{} encodes "options":[] and decodes it, and
// a select option with an empty options list encodes and decodes; the
// generator does not emit minItems checks.
// Schema: $defs.RequestPermissionRequest.properties.options (minItems 1),
// $defs.SessionConfigSelectOptions.anyOf.0 and .anyOf.1 (minItems 1).
func TestCodegenMinItems(t *testing.T) {
	t.Parallel()
	if err := decodeStrict(`{"sessionId":"s","title":"t","options":[]}`, new(RequestPermissionRequest)); err == nil {
		t.Error("accepted a permission request without options")
	}
	if encoded, err := Marshal(&RequestPermissionRequest{SessionID: "s", Title: "t"}); err == nil {
		t.Errorf("encoded a permission request without options: %s", encoded)
	}
	option := SelectConfigOption("c", "C", "a")
	option.Options = SessionConfigSelectOptions{Options: []SessionConfigSelectOption{}}
	if encoded, err := Marshal(&option); err == nil {
		t.Errorf("encoded a select option without options: %s", encoded)
	}
	if err := decodeStrict(`{"type":"select","configId":"c","name":"C","currentValue":"a","options":[]}`, new(SessionConfigOption)); err == nil {
		t.Error("accepted a select option without options")
	}
}

// TestCodegenResourceContentsAnyOf checks that an embedded resource with
// both text and blob decodes: the schema is an anyOf, and such an object
// matches the text alternative (both official SDKs pick the first match).
//
// Regression (spec review 2026-12-02). Before the fix: unmarshalResourceContents requires exactly one of text and blob and
// rejects a schema-valid object.
// Schema: $defs.EmbeddedResourceResource (anyOf TextResourceContents,
// BlobResourceContents; neither forbids additional properties).
func TestCodegenResourceContentsAnyOf(t *testing.T) {
	t.Parallel()
	var contents ResourceContents
	if err := decodeStrict(`{"uri":"file:///a","text":"x","blob":"aGk="}`, &contents); err != nil {
		t.Errorf("rejected a schema-valid resource: %v", err)
	}
}

// TestCodegenConflictFieldType checks that the per-variant type of a
// flattened field that conflicts between variants is checked on decode.
// The field is raw JSON; this test is about validation only.
//
// Regression (spec review 2026-12-02). Before the fix: strict decoding accepts a boolean option whose currentValue is a
// string and an "id" request whose value is a boolean; the typed helpers
// then report no value.
// Schema: $defs.SessionConfigBoolean.properties.currentValue (boolean),
// $defs.SessionConfigSelect.properties.currentValue (SessionConfigValueId),
// $defs.SetSessionConfigOptionRequest.anyOf.0.properties.value.
func TestCodegenConflictFieldType(t *testing.T) {
	t.Parallel()
	inputs := map[string]func() any{
		`{"type":"boolean","configId":"c","name":"n","currentValue":"yes"}`:                                    func() any { return new(SessionConfigOption) },
		`{"type":"select","configId":"c","name":"n","currentValue":true,"options":[{"value":"a","name":"A"}]}`: func() any { return new(SessionConfigOption) },
		`{"type":"id","sessionId":"s","configId":"c","value":true}`:                                            func() any { return new(SetSessionConfigOptionRequest) },
	}
	for input, target := range inputs {
		if err := decodeStrict(input, target()); err == nil {
			t.Errorf("accepted %s", input)
		}
	}
}
