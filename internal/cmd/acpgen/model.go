package main

import (
	"errors"
	"fmt"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"unicode"
)

// skippedDefs are $defs that the generator does not emit. The JSON-RPC
// envelopes and the method aggregates are the runtime's job.
var skippedDefs = map[string]bool{
	"AgentRequest":       true,
	"AgentResponse":      true,
	"AgentNotification":  true,
	"ClientRequest":      true,
	"ClientResponse":     true,
	"ClientNotification": true,
	"ExtRequest":         true,
	"ExtResponse":        true,
	"ExtNotification":    true,
	"ErrorData":          true,
	"ProxyRequest":       true,
	"ProxyResponse":      true,
	"ProxyNotification":  true,
}

// manualDefs are $defs written by hand in types_manual.go, with the Go type
// that represents them and how a field of that type is declared.
var manualDefs = map[string]typeRef{
	"RequestId":                  {expr: "RequestID", kind: kindValue},
	"Error":                      {expr: "Error", kind: kindStruct},
	"ElicitationContentValue":    {expr: "jsontext.Value", kind: kindRaw},
	"EmbeddedResourceResource":   {expr: "ResourceContents", kind: kindUnion},
	"SessionConfigSelectOptions": {expr: "SessionConfigSelectOptions", kind: kindValue},
	"MultiSelectItems":           {expr: "MultiSelectItems", kind: kindUnion},
	// An untagged anyOf of a result and an MCP error.
	"MessageMcpResponse": {expr: "MessageMCPResponse", kind: kindStruct},
}

// variantTypeNames name the Go types of union variants that share a $def
// with other variants of the same union, when the name from the tag
// collides with a $def. Every entry must be used.
var variantTypeNames = map[string]string{
	"CursorAnchor.user_message":    "CursorUserMessageAnchor",
	"CursorAnchor.agent_message":   "CursorAgentMessageAnchor",
	"CursorAnchor.agent_thought":   "CursorAgentThoughtAnchor",
	"CursorAnchor.session_message": "CursorSessionMessageAnchor",
}

// discriminatorNames names the enum types of discriminators inside objects
// (an object with shared properties and an anyOf over a tag).
var discriminatorNames = map[string]string{
	"IdleStateUpdate.stopReason":         "StopReason",
	"CreateElicitationRequest.mode":      "ElicitationMode",
	"CreateElicitationResponse.action":   "ElicitationAction",
	"DiffChange.operation":               "DiffOperation",
	"SessionConfigOption.type":           "SessionConfigOptionType",
	"SetSessionConfigOptionRequest.type": "SessionConfigValueType",
	// The same discriminator as SetSessionConfigOptionRequest.type.
	"InitialSessionConfigOption.type": "SessionConfigValueType",
}

// conflictFields are flattened fields whose type differs between variants.
// They are represented as raw JSON. Every entry must be used, so a schema
// change that removes the conflict is noticed.
var conflictFields = map[string]bool{
	"SessionConfigOption.currentValue":    true,
	"SetSessionConfigOptionRequest.value": true,
	"InitialSessionConfigOption.value":    true,
}

// presenceFields are optional string fields whose empty value has a
// meaning, so the Go type must tell "" from absent. They are pointers.
// Every entry must be used. The generator also fails on an optional field
// whose description says that an empty string is valid, so that a new one
// is not missed.
var presenceFields = map[string]bool{
	// session-list.mdx: "An empty string is a valid cursor".
	"ListSessionsResponse.nextCursor": true,
	// The request echoes the nextCursor of the previous response.
	"ListSessionsRequest.cursor": true,
}

// emptyIsMeaningful matches a description that gives the empty string a
// meaning.
var emptyIsMeaningful = regexp.MustCompile(`(?i)empty string is a valid`)

type kind int

const (
	kindString kind = iota + 1
	kindInt
	kindFloat
	kindBool
	kindStruct // a struct; optional fields are pointers
	kindValue  // a value type with a useful zero value; optional fields use omitzero
	kindUnion  // a sealed interface
	kindEnum   // a named string or integer type
	kindSlice
	kindMap
	kindRaw  // jsontext.Value
	kindMeta // Meta
)

// typeRef is a Go type expression for a schema node.
type typeRef struct {
	expr     string
	kind     kind
	nullable bool
	elem     *typeRef // for slices and maps with a schema for their values
	// itemsNonNull reports that the schema does not allow null for the
	// array items or map values.
	itemsNonNull bool
}

type enumValue struct {
	goName   string
	value    string // the JSON value: a string, or integer text
	doc      string
	unstable bool
}

type enumType struct {
	name    string
	doc     string
	integer bool
	base    string
	values  []enumValue
	open    bool
	// unstable reports a type that only the unstable schema has.
	unstable bool
}

type aliasType struct {
	name string
	doc  string
	base string
	// typeAlias makes the type a Go alias (type X = Y) of base.
	typeAlias bool
	unstable  bool
}

type field struct {
	jsonName     string
	goName       string
	goType       string
	doc          string
	required     bool
	patch        bool
	lenient      bool
	skipInvalid  bool
	elemType     string // element type, for skipInvalid
	validateType string // the type used to validate a lenient field
	// ref is the schema type of the field. Its expr is the Go type without
	// the pointer or Patch wrapper.
	ref typeRef
	// minItems is the minimum number of array items, or 0.
	minItems int
	// nonNullItems reports that the decoder must reject null array items or
	// map values, because the Go element type would accept them.
	nonNullItems bool
	// unstable reports a field that only the unstable schema has.
	unstable bool
}

type structType struct {
	name   string
	doc    string
	fields []*field
	// forbidden are member names that propertyNames does not allow.
	forbidden []string
	// oneOf are the oneOf groups of the object itself.
	oneOf []oneOfGroup
	// tagField and tagVariants describe a flattened discriminator: the
	// rules for each tag value. otherVariant has the rules for a tag value
	// that the schema does not define, or is nil.
	tagField     string
	tagVariants  map[string]*variantRules
	otherVariant *variantRules
	tagOrder     []string
	unions       []string // unions this struct is a variant of
	// dependencies are members that require other members when present
	// (an if/then).
	dependencies []dependency
	unstable     bool
}

// dependency is an if/then rule: when member is present, the members of
// requires must be present too.
type dependency struct {
	member   string
	requires []string
}

// variantRules are the rules of one alternative of a discriminated anyOf.
type variantRules struct {
	// required are the members that the alternative requires, without the
	// discriminator.
	required []string
	// members are the property types of the alternative, without the
	// discriminator, in schema order.
	members []variantMember
	// oneOf are the oneOf groups of the alternative.
	oneOf []oneOfGroup
}

type variantMember struct {
	name string
	ref  typeRef
}

// oneOfGroup is a oneOf: exactly one of the alternatives must match.
type oneOfGroup []*alternativeRule

// alternativeRule is a oneOf alternative: an object with required members
// and member names that propertyNames does not allow.
type alternativeRule struct {
	defName   string
	required  []string
	forbidden []string
}

type unionVariant struct {
	tag      string
	typeName string
	nested   bool // the variant is itself a union
	unstable bool
}

type unionType struct {
	name     string
	doc      string
	tagField string
	variants []unionVariant
	open     bool
	// other has the rules of the fallback alternative of an open union, or
	// is nil.
	other *variantRules
	// parents are unions that contain this union as a nested variant.
	parents  []string
	unstable bool
}

type method struct {
	name         string
	goName       string
	side         string
	params       string
	result       string
	notification bool
	unstable     bool
}

type model struct {
	schema  *node
	defs    *node
	aliases []*aliasType
	enums   []*enumType
	structs []*structType
	unions  []*unionType
	methods []*method

	structByName map[string]*structType
	unionByName  map[string]*unionType
	enumByName   map[string]*enumType
	patchDefs    map[string]bool
	usedConflict map[string]bool
	usedPresence map[string]bool
	usedVariant  map[string]bool
	// alternatives are the oneOf alternatives, in order of first use.
	alternatives      []*alternativeRule
	alternativeByName map[string]*alternativeRule
}

// buildModel builds the model of a schema. With checkUsage, it fails when
// an entry of a hand-written table is not used: the tables are for the
// schema that the types are generated from.
func buildModel(schema *node, checkUsage bool) (*model, error) {
	defs := schema.get("$defs")
	if defs == nil {
		return nil, fmt.Errorf("schema has no $defs")
	}
	m := &model{
		schema:       schema,
		defs:         defs,
		structByName: map[string]*structType{},
		unionByName:  map[string]*unionType{},
		enumByName:   map[string]*enumType{},
		usedConflict: map[string]bool{},
		usedPresence: map[string]bool{},
		usedVariant:  map[string]bool{},

		alternativeByName: map[string]*alternativeRule{},
	}
	patchDefs, err := upsertDefs(defs)
	if err != nil {
		return nil, err
	}
	m.patchDefs = patchDefs
	for _, def := range defs.members {
		if skippedDefs[def.name] {
			continue
		}
		if _, ok := manualDefs[def.name]; ok {
			continue
		}
		if err := m.addDef(def.name, def.value); err != nil {
			return nil, fmt.Errorf("$defs.%s: %w", def.name, err)
		}
	}
	if checkUsage {
		if err := m.checkUsage(); err != nil {
			return nil, err
		}
	}
	if err := m.linkUnions(); err != nil {
		return nil, err
	}
	if err := m.addMethods(); err != nil {
		return nil, err
	}
	return m, nil
}

// checkUsage fails when an entry of a hand-written table is not used, so
// that a schema change that makes it unneeded is noticed.
func (m *model) checkUsage() error {
	for name := range conflictFields {
		if !m.usedConflict[name] {
			return fmt.Errorf("conflict field %s no longer has a conflict; update conflictFields", name)
		}
	}
	for name := range presenceFields {
		if !m.usedPresence[name] {
			return fmt.Errorf("presence field %s is not an optional string; update presenceFields", name)
		}
	}
	for name := range variantTypeNames {
		if !m.usedVariant[name] {
			return fmt.Errorf("variant type name %s is not used; update variantTypeNames", name)
		}
	}
	return nil
}

// manualUses are the generated types that types_manual.go uses.
var manualUses = []string{
	"ErrorCode", "UnsupportedProtocolVersionErrorData", "SessionNotFoundErrorData",
	"TextResourceContents", "BlobResourceContents",
	"SessionConfigSelectOption", "SessionConfigSelectGroup",
	"StringMultiSelectItems", "TitledMultiSelectItems",
}

// manualUsesUnstable are the generated types that the hand-written types
// of unstable defs use. Only the unstable schema has them.
var manualUsesUnstable = []string{"MCPError"}

var identifierPattern = regexp.MustCompile(`[A-Z][A-Za-z0-9]*`)

// prune removes the types that nothing reaches from a method, such as the
// variant defs that were flattened into an object or copied into a
// synthesized variant type.
func (m *model) prune() {
	reached := map[string]bool{}
	var queue []string
	visit := func(name string) {
		if !reached[name] {
			reached[name] = true
			queue = append(queue, name)
		}
	}
	for _, entry := range m.methods {
		visit(entry.params)
		visit(entry.result)
	}
	for _, name := range slices.Concat(manualUses, manualUsesUnstable) {
		visit(name)
	}
	for len(queue) > 0 {
		name := queue[0]
		queue = queue[1:]
		if structType, ok := m.structByName[name]; ok {
			for _, structField := range structType.fields {
				for _, identifier := range identifierPattern.FindAllString(structField.goType, -1) {
					visit(identifier)
				}
			}
		}
		if union, ok := m.unionByName[name]; ok {
			for _, variant := range union.variants {
				visit(variant.typeName)
			}
		}
		for _, alias := range m.aliases {
			if alias.name == name && alias.typeAlias {
				for _, identifier := range identifierPattern.FindAllString(alias.base, -1) {
					visit(identifier)
				}
			}
		}
	}
	m.structs = slices.DeleteFunc(m.structs, func(structType *structType) bool { return !reached[structType.name] })
	m.unions = slices.DeleteFunc(m.unions, func(union *unionType) bool { return !reached[union.name] })
	m.enums = slices.DeleteFunc(m.enums, func(enum *enumType) bool { return !reached[enum.name] })
	m.aliases = slices.DeleteFunc(m.aliases, func(alias *aliasType) bool { return !reached[alias.name] })
}

// upsertDefs returns the $defs whose optional fields are patch fields: the
// targets of x-state "upsert" rules that write a whole session update
// variant.
func upsertDefs(defs *node) (map[string]bool, error) {
	result := map[string]bool{}
	sessionUpdate := defs.get("SessionUpdate")
	if sessionUpdate == nil {
		return nil, fmt.Errorf("no SessionUpdate def")
	}
	targets := map[string]string{}
	for _, variant := range sessionUpdate.get("anyOf").list() {
		for _, rule := range variant.get("x-state").get("session").list() {
			if rule.get("action").stringValue() != "upsert" || rule.has("value") || rule.has("field") {
				continue
			}
			ref := variant.refName()
			if ref == "" {
				return nil, fmt.Errorf("upsert rule on a SessionUpdate variant without $ref")
			}
			result[ref] = true
			targets[rule.get("target").stringValue()] = ref
		}
	}
	// Rules with a value path elsewhere must write a target that a session
	// update variant already defines, so its type is already a patch type.
	var walk func(n *node) error
	walk = func(n *node) error {
		if n == nil {
			return nil
		}
		for _, rule := range n.get("x-state").get("session").list() {
			if rule.get("action").stringValue() != "upsert" || !rule.has("value") {
				continue
			}
			target := rule.get("target").stringValue()
			if _, ok := targets[target]; !ok {
				return fmt.Errorf("upsert rule with value for unknown target %q", target)
			}
		}
		for _, objectMember := range n.members {
			if err := walk(objectMember.value); err != nil {
				return err
			}
		}
		for _, item := range n.items {
			if err := walk(item); err != nil {
				return err
			}
		}
		return nil
	}
	if err := walk(defs); err != nil {
		return nil, err
	}
	return result, nil
}

func (m *model) addDef(name string, def *node) error {
	goTypeName := defTypeName(name)
	doc := def.get("description").stringValue()
	switch {
	case def.has("anyOf") && !def.has("properties"):
		if isEnum(def.get("anyOf")) {
			return m.addEnum(goTypeName, doc, def.get("anyOf").list())
		}
		if tag := unionTag(def.get("anyOf")); tag != "" {
			return m.addUnion(goTypeName, doc, tag, def.get("anyOf").list())
		}
		return fmt.Errorf("untagged union is not supported; add it to manualDefs")
	case def.has("oneOf") && !def.has("properties"):
		if isEnum(def.get("oneOf")) {
			return m.addEnum(goTypeName, doc, def.get("oneOf").list())
		}
		return fmt.Errorf("oneOf is not supported here")
	case def.has("properties") || slices.Contains(def.typeNames(), "object"):
		return m.addStruct(name, goTypeName, doc, def)
	case len(def.typeNames()) == 1:
		base, err := scalarGoType(def)
		if err != nil {
			return err
		}
		m.aliases = append(m.aliases, &aliasType{name: goTypeName, doc: doc, base: base})
		return nil
	case isRefAlias(def):
		// The same type as another $def, such as the params of
		// proxy/initialize, which are the params of initialize.
		m.aliases = append(m.aliases, &aliasType{name: goTypeName, doc: doc, base: defTypeName(def.refName()), typeAlias: true})
		return nil
	case onlyAnnotations(def):
		// Any JSON value, such as the result of proxy/successor.
		m.aliases = append(m.aliases, &aliasType{name: goTypeName, doc: doc, base: "jsontext.Value", typeAlias: true})
		return nil
	default:
		return fmt.Errorf("unsupported construct")
	}
}

// isRefAlias reports whether a $def is an allOf of one $ref with only
// annotations besides it.
func isRefAlias(def *node) bool {
	allOf := def.get("allOf")
	if allOf == nil || len(allOf.items) != 1 || allOf.items[0].get("$ref") == nil || len(allOf.items[0].members) != 1 {
		return false
	}
	for _, objectMember := range def.members {
		if objectMember.name != "allOf" && objectMember.name != "description" && objectMember.name != "title" && !strings.HasPrefix(objectMember.name, "x-") {
			return false
		}
	}
	return true
}

func isEnum(alternatives *node) bool {
	for _, alternative := range alternatives.items {
		if alternative.has("const") {
			return true
		}
	}
	return false
}

// unionTag returns the discriminator property of a tagged anyOf, or "".
func unionTag(alternatives *node) string {
	for _, alternative := range alternatives.items {
		for _, property := range alternative.get("properties").fields() {
			if property.value.has("const") {
				return property.name
			}
		}
	}
	return ""
}

func (m *model) addEnum(name, doc string, alternatives []*node) error {
	enum := &enumType{name: name, doc: doc}
	for _, alternative := range alternatives {
		// The alternative without a const is the fallback for custom and
		// future values. Its title varies ("other", "Other", "unknown").
		if !alternative.has("const") {
			if enum.open {
				return fmt.Errorf("enum with two fallback alternatives")
			}
			enum.open = true
			continue
		}
		value := alternative.constValue()
		valueName := goName(value)
		if slices.Contains(alternative.typeNames(), "integer") {
			enum.integer = true
			valueName = goName(alternative.get("title").stringValue())
		}
		enum.values = append(enum.values, enumValue{
			goName: name + valueName,
			value:  value,
			doc:    alternative.get("description").stringValue(),
		})
	}
	enum.base = "string"
	if enum.integer {
		enum.base = "int32"
	}
	m.enums = append(m.enums, enum)
	m.enumByName[name] = enum
	return nil
}

func (m *model) addUnion(name, doc, tag string, alternatives []*node) error {
	union := &unionType{name: name, doc: doc, tagField: tag}
	refCount := map[string]int{}
	for _, alternative := range alternatives {
		refCount[alternative.refName()]++
	}
	for _, alternative := range alternatives {
		tagValue := alternative.get("properties").get(tag).constValue()
		if tagValue == "" {
			// The fallback for custom and future values: a string tag and a
			// "not" over the known tags.
			if !alternative.has("not") || union.open {
				return fmt.Errorf("variant without %q const", tag)
			}
			if alternative.has("oneOf") || alternative.has("anyOf") || alternative.has("allOf") {
				return fmt.Errorf("fallback variant with a oneOf, anyOf or allOf is not supported")
			}
			other, err := m.variantRules(alternative, tag)
			if err != nil {
				return fmt.Errorf("fallback variant: %w", err)
			}
			union.open = true
			union.other = other
			continue
		}
		ref := alternative.refName()
		if ref == "" {
			return fmt.Errorf("variant %q without $ref", tagValue)
		}
		if extra := slices.DeleteFunc(alternative.get("properties").keys(), func(key string) bool { return key == tag }); len(extra) > 0 {
			return fmt.Errorf("variant %q has inline properties %v", tagValue, extra)
		}
		refDef := m.defs.get(ref)
		if refDef == nil {
			return fmt.Errorf("variant %q refers to unknown def %q", tagValue, ref)
		}
		variant := unionVariant{tag: tagValue, typeName: defTypeName(ref)}
		if refDef.has("anyOf") && !refDef.has("properties") && !isEnum(refDef.get("anyOf")) {
			variant.nested = true
		}
		if refCount[ref] > 1 {
			// One struct serves several tags. Give each tag its own type with
			// the same fields, so the tag follows from the Go type.
			variant.typeName = goName(tagValue)
			if typeName, ok := variantTypeNames[name+"."+tagValue]; ok {
				m.usedVariant[name+"."+tagValue] = true
				variant.typeName = typeName
			}
			if m.defs.has(variant.typeName) {
				return fmt.Errorf("synthesized variant type %s collides with a def; add a name to variantTypeNames", variant.typeName)
			}
			if err := m.addStruct(ref, variant.typeName, refDef.get("description").stringValue(), refDef); err != nil {
				return err
			}
		}
		union.variants = append(union.variants, variant)
	}
	m.unions = append(m.unions, union)
	m.unionByName[name] = union
	return nil
}

func (m *model) addStruct(defName, name, doc string, def *node) error {
	result := &structType{name: name, doc: doc}
	required := def.get("required").stringList()
	patch := m.patchDefs[defName]
	seen := map[string]*field{}
	forbidden, err := forbiddenNames(def)
	if err != nil {
		return err
	}
	result.forbidden = forbidden
	for _, property := range def.get("properties").fields() {
		newField, err := m.newField(defName, property.name, property.value, slices.Contains(required, property.name), patch)
		if err != nil {
			return fmt.Errorf("property %s: %w", property.name, err)
		}
		result.fields = append(result.fields, newField)
		seen[property.name] = newField
	}
	if def.has("anyOf") {
		if err := m.flattenVariants(defName, result, def, seen); err != nil {
			return err
		}
	}
	if def.has("oneOf") {
		group, err := m.mergeOneOf(defName, result, def.get("oneOf"), seen)
		if err != nil {
			return err
		}
		result.oneOf = append(result.oneOf, group)
	}
	if def.has("if") || def.has("then") || def.has("else") {
		rule, err := ifThenDependency(def, seen)
		if err != nil {
			return err
		}
		result.dependencies = append(result.dependencies, rule)
	}
	m.structs = append(m.structs, result)
	m.structByName[name] = result
	return nil
}

// ifThenDependency returns the rule of an if/then of the form "when member
// X is a string, member Y is a string too". Both members must be optional
// string fields, so that "is a string" means "is present and not null".
func ifThenDependency(def *node, seen map[string]*field) (dependency, error) {
	unsupported := errors.New("if/then other than \"a string member requires a string member\" is not supported")
	if def.has("else") {
		return dependency{}, unsupported
	}
	stringMember := func(condition *node) (string, bool) {
		properties := condition.get("properties")
		required := condition.get("required").stringList()
		if len(condition.members) != 2 || properties == nil || len(properties.members) != 1 || len(required) != 1 {
			return "", false
		}
		property := properties.members[0]
		if property.name != required[0] || len(property.value.members) != 1 || !slices.Equal(property.value.typeNames(), []string{"string"}) {
			return "", false
		}
		memberField, ok := seen[property.name]
		if !ok || memberField.required || memberField.goType != memberField.ref.expr || memberField.ref.kind != kindString && memberField.ref.kind != kindEnum {
			return "", false
		}
		return property.name, true
	}
	member, ok := stringMember(def.get("if"))
	if !ok {
		return dependency{}, unsupported
	}
	required, ok := stringMember(def.get("then"))
	if !ok {
		return dependency{}, unsupported
	}
	return dependency{member: member, requires: []string{required}}, nil
}

// flattenVariants merges the variants of an object-level anyOf into one
// struct. The discriminator becomes an enum field, and the fields of all
// variants become optional fields. The rules of each variant are kept in
// tagVariants and otherVariant, so that the codec can check them.
func (m *model) flattenVariants(defName string, result *structType, def *node, seen map[string]*field) error {
	alternatives := def.get("anyOf")
	tag := unionTag(alternatives)
	if tag == "" {
		return fmt.Errorf("object anyOf without a discriminator")
	}
	enumName, ok := discriminatorNames[defName+"."+tag]
	if !ok {
		return fmt.Errorf("no name for discriminator %s.%s; add it to discriminatorNames", defName, tag)
	}
	enum := &enumType{name: enumName, base: "string", doc: fmt.Sprintf("%s is the `%s` discriminator of %s.", enumName, tag, result.name)}
	result.tagField = tag
	result.tagVariants = map[string]*variantRules{}
	for _, alternative := range alternatives.items {
		tagValue := alternative.get("properties").get(tag).constValue()
		if slices.Equal(alternative.get("properties").get(tag).typeNames(), []string{"null"}) {
			// The "none" alternative: the discriminator is absent or null.
			continue
		}
		rules := &variantRules{}
		addFields := func(source *node) error {
			if forbidden, err := forbiddenNames(source); err != nil || len(forbidden) > 0 {
				return fmt.Errorf("propertyNames in a variant is not supported")
			}
			sourceRules, err := m.variantRules(source, tag)
			if err != nil {
				return err
			}
			for _, member := range sourceRules.members {
				if err := m.mergeField(defName, result, seen, member.name, source.get("properties").get(member.name)); err != nil {
					return err
				}
			}
			rules.required = append(rules.required, sourceRules.required...)
			rules.members = append(rules.members, sourceRules.members...)
			if oneOf := source.get("oneOf"); oneOf != nil {
				group, err := m.mergeOneOf(defName, result, oneOf, seen)
				if err != nil {
					return err
				}
				rules.oneOf = append(rules.oneOf, group)
			}
			return nil
		}
		if tagValue == "" {
			// The fallback for custom and future values.
			if !alternative.has("not") || enum.open {
				return fmt.Errorf("variant without %q const", tag)
			}
			enum.open = true
			if err := addFields(alternative); err != nil {
				return fmt.Errorf("fallback variant: %w", err)
			}
			sort.Strings(rules.required)
			result.otherVariant = rules
			continue
		}
		enum.values = append(enum.values, enumValue{goName: enumName + goName(tagValue), value: tagValue, doc: alternative.get("description").stringValue()})
		result.tagOrder = append(result.tagOrder, tagValue)
		if err := addFields(alternative); err != nil {
			return err
		}
		if ref := alternative.refName(); ref != "" {
			refDef := m.defs.get(ref)
			if refDef == nil {
				return fmt.Errorf("unknown def %q", ref)
			}
			if err := addFields(refDef); err != nil {
				return err
			}
		}
		sort.Strings(rules.required)
		result.tagVariants[tagValue] = rules
	}
	// Two objects can share a discriminator type when its values are the
	// same.
	if existing, ok := m.enumByName[enumName]; ok {
		if !sameEnumValues(existing, enum) {
			return fmt.Errorf("discriminator %s.%s: the values differ from those of %s", defName, tag, enumName)
		}
		enum = existing
	} else {
		m.enums = append(m.enums, enum)
		m.enumByName[enumName] = enum
	}
	// The discriminator field has the enum type. When the object also
	// declares it as a property (for example an optional stopReason), that
	// property gets the enum type.
	if existing, ok := seen[tag]; ok {
		existing.goType = enumName
		existing.validateType = enumName
		existing.ref = typeRef{expr: enumName, kind: kindEnum}
		return nil
	}
	tagField := &field{jsonName: tag, goName: goName(tag), goType: enumName, required: true, doc: enum.doc, ref: typeRef{expr: enumName, kind: kindEnum}}
	// Put the discriminator first, as the spec examples do.
	result.fields = slices.Insert(result.fields, 0, tagField)
	seen[tag] = tagField
	return nil
}

// sameEnumValues reports whether two enums have the same values.
func sameEnumValues(a, b *enumType) bool {
	return a.open == b.open && a.base == b.base && slices.EqualFunc(a.values, b.values, func(x, y enumValue) bool {
		return x.goName == y.goName && x.value == y.value
	})
}

// variantRules returns the required members and the property types of an
// alternative, without the discriminator tag. It does not read oneOf.
func (m *model) variantRules(alternative *node, tag string) (*variantRules, error) {
	rules := &variantRules{}
	for _, name := range alternative.get("required").stringList() {
		if name != tag {
			rules.required = append(rules.required, name)
		}
	}
	for _, property := range alternative.get("properties").fields() {
		if property.name == tag {
			continue
		}
		ref, err := m.resolve(property.value, property.name)
		if err != nil {
			return nil, fmt.Errorf("property %s: %w", property.name, err)
		}
		rules.members = append(rules.members, variantMember{name: property.name, ref: ref})
	}
	return rules, nil
}

// mergeOneOf merges the fields of oneOf alternatives (each an allOf $ref)
// into a struct as optional fields, and returns the alternatives, so that
// the codec can check that exactly one matches.
func (m *model) mergeOneOf(defName string, result *structType, oneOf *node, seen map[string]*field) (oneOfGroup, error) {
	var group oneOfGroup
	for _, alternative := range oneOf.items {
		ref := alternative.refName()
		if ref == "" {
			return nil, fmt.Errorf("oneOf alternative without $ref")
		}
		refDef := m.defs.get(ref)
		if refDef == nil {
			return nil, fmt.Errorf("oneOf alternative refers to unknown def %q", ref)
		}
		if refDef.has("anyOf") || refDef.has("oneOf") {
			return nil, fmt.Errorf("oneOf alternative %s with anyOf or oneOf is not supported", ref)
		}
		for _, property := range refDef.get("properties").fields() {
			if err := m.mergeField(defName, result, seen, property.name, property.value); err != nil {
				return nil, err
			}
		}
		rule, err := m.alternative(ref, refDef)
		if err != nil {
			return nil, err
		}
		group = append(group, rule)
	}
	return group, nil
}

// alternative returns the rule of a oneOf alternative def, shared by every
// struct that uses it.
func (m *model) alternative(defName string, def *node) (*alternativeRule, error) {
	if rule, ok := m.alternativeByName[defName]; ok {
		return rule, nil
	}
	forbidden, err := forbiddenNames(def)
	if err != nil {
		return nil, fmt.Errorf("$defs.%s: %w", defName, err)
	}
	rule := &alternativeRule{defName: defName, required: def.get("required").stringList(), forbidden: forbidden}
	m.alternatives = append(m.alternatives, rule)
	m.alternativeByName[defName] = rule
	return rule, nil
}

// forbiddenNames returns the member names that the propertyNames of an
// object schema does not allow. Only {"not": {"const": name}} and
// {"not": {"enum": [names]}} are supported.
func forbiddenNames(def *node) ([]string, error) {
	propertyNames := def.get("propertyNames")
	if propertyNames == nil {
		return nil, nil
	}
	not := propertyNames.get("not")
	if not == nil || len(propertyNames.members) != 1 {
		return nil, fmt.Errorf("propertyNames without a single \"not\" is not supported")
	}
	switch {
	case not.has("const") && len(not.members) == 1:
		return []string{not.constValue()}, nil
	case not.has("enum") && len(not.members) == 1:
		return not.get("enum").stringList(), nil
	}
	return nil, fmt.Errorf("propertyNames.not must be a const or an enum")
}

func (m *model) mergeField(defName string, result *structType, seen map[string]*field, name string, schema *node) error {
	newField, err := m.newField(defName, name, schema, false, false)
	if err != nil {
		return fmt.Errorf("property %s: %w", name, err)
	}
	if existing, ok := seen[name]; ok {
		if existing.goType == newField.goType || conflictFields[defName+"."+name] && existing.goType == "jsontext.Value" {
			return nil
		}
		if !conflictFields[defName+"."+name] {
			return fmt.Errorf("field %s has types %s and %s; add it to conflictFields", name, existing.goType, newField.goType)
		}
		m.usedConflict[defName+"."+name] = true
		existing.goType = "jsontext.Value"
		existing.validateType = "jsontext.Value"
		existing.ref = typeRef{expr: "jsontext.Value", kind: kindRaw}
		existing.minItems = 0
		existing.nonNullItems = false
		existing.doc += "\n\nThe type of this value depends on the discriminator."
		return nil
	}
	result.fields = append(result.fields, newField)
	seen[name] = newField
	return nil
}

func (m *model) newField(defName, name string, schema *node, required, patch bool) (*field, error) {
	ref, err := m.resolve(schema, name)
	if err != nil {
		return nil, err
	}
	newField := &field{
		jsonName:    name,
		goName:      goName(name),
		doc:         schema.get("description").stringValue(),
		required:    required,
		lenient:     schema.get("x-deserialize-default-on-error").isTrue(),
		skipInvalid: schema.get("x-deserialize-skip-invalid-items").isTrue(),
		ref:         ref,
	}
	if name == "_meta" {
		newField.goName = "Meta"
	}
	presence := presenceFields[defName+"."+name]
	if emptyIsMeaningful.MatchString(newField.doc) && !presence && !required {
		return nil, fmt.Errorf("the description gives the empty string a meaning; add %s.%s to presenceFields", defName, name)
	}
	isString := ref.kind == kindString || ref.kind == kindEnum && m.isStringAlias(ref.expr)
	switch {
	case required:
		newField.goType = ref.expr
	case patch:
		newField.patch = true
		newField.goType = "Patch[" + ref.expr + "]"
	case presence && isString:
		m.usedPresence[defName+"."+name] = true
		newField.goType = "*" + ref.expr
	case ref.kind == kindStruct || ref.kind == kindInt || ref.kind == kindFloat || ref.kind == kindBool:
		newField.goType = "*" + ref.expr
	default:
		newField.goType = ref.expr
	}
	newField.validateType = newField.goType
	if newField.skipInvalid {
		if ref.kind != kindSlice {
			return nil, fmt.Errorf("x-deserialize-skip-invalid-items on a non-array")
		}
		newField.elemType = ref.elem.expr
	}
	minItems, err := arrayMinItems(schema)
	if err != nil {
		return nil, err
	}
	if minItems > 0 && ref.kind != kindSlice {
		return nil, fmt.Errorf("minItems on a non-array")
	}
	newField.minItems = minItems
	// A struct or a hand-written value type rejects null itself.
	if ref.elem != nil && ref.itemsNonNull && ref.elem.kind != kindStruct && ref.elem.kind != kindValue {
		newField.nonNullItems = true
	}
	return newField, nil
}

// isStringAlias reports whether a $def name is a plain string type.
func (m *model) isStringAlias(goTypeName string) bool {
	for _, def := range m.defs.members {
		if defTypeName(def.name) == goTypeName {
			return slices.Equal(def.value.typeNames(), []string{"string"}) && !def.value.has("anyOf") && !def.value.has("oneOf")
		}
	}
	return false
}

// arrayMinItems returns the minItems of an array schema, of the array
// alternative of a nullable anyOf, or 0.
func arrayMinItems(schema *node) (int, error) {
	candidates := append([]*node{schema}, schema.get("anyOf").list()...)
	for _, candidate := range candidates {
		minItems := candidate.get("minItems")
		if minItems == nil {
			continue
		}
		value, err := strconv.Atoi(minItems.raw)
		if err != nil || value < 0 {
			return 0, fmt.Errorf("minItems %q is not a non-negative integer", minItems.raw)
		}
		return value, nil
	}
	return 0, nil
}

// allowsNull reports whether a schema accepts the JSON null: its type
// includes null, it has no type constraint, or an anyOf alternative or the
// referenced $def accepts null.
func (m *model) allowsNull(schema *node, depth int) bool {
	if schema == nil || depth > 16 {
		return false
	}
	if ref := schema.refName(); ref != "" {
		return m.allowsNull(m.defs.get(ref), depth+1)
	}
	if slices.Contains(schema.typeNames(), "null") {
		return true
	}
	for _, keyword := range []string{"anyOf", "oneOf"} {
		for _, alternative := range schema.get(keyword).list() {
			if m.allowsNull(alternative, depth+1) {
				return true
			}
		}
	}
	// A schema with only annotations accepts any value.
	for _, objectMember := range schema.members {
		if objectMember.name != "description" && objectMember.name != "title" && !strings.HasPrefix(objectMember.name, "x-") {
			return false
		}
	}
	return true
}

// resolve returns the Go type of a schema node, ignoring nullability.
func (m *model) resolve(schema *node, propertyName string) (typeRef, error) {
	if ref := schema.refName(); ref != "" {
		return m.resolveDef(ref)
	}
	if anyOf := schema.get("anyOf"); anyOf != nil {
		var nonNull []*node
		for _, alternative := range anyOf.items {
			if slices.Equal(alternative.typeNames(), []string{"null"}) {
				continue
			}
			nonNull = append(nonNull, alternative)
		}
		if len(nonNull) == 1 {
			result, err := m.resolve(nonNull[0], propertyName)
			result.nullable = true
			return result, err
		}
		// An inline request ID: integer or string.
		if len(nonNull) == 2 && nonNull[0].get("title").stringValue() == "Number" && nonNull[1].get("title").stringValue() == "Str" {
			return typeRef{expr: "RequestID", kind: kindValue, nullable: true}, nil
		}
		return typeRef{}, fmt.Errorf("unsupported inline anyOf")
	}
	types := slices.DeleteFunc(schema.typeNames(), func(name string) bool { return name == "null" })
	if len(types) == 0 {
		if len(schema.members) == 0 || onlyAnnotations(schema) {
			return typeRef{expr: "jsontext.Value", kind: kindRaw}, nil
		}
		return typeRef{}, fmt.Errorf("schema without type")
	}
	if len(types) > 1 {
		return typeRef{}, fmt.Errorf("multiple types %v", types)
	}
	switch types[0] {
	case "string":
		return typeRef{expr: "string", kind: kindString}, nil
	case "integer":
		goType, err := integerGoType(schema.get("format").stringValue())
		return typeRef{expr: goType, kind: kindInt}, err
	case "number":
		return typeRef{expr: "float64", kind: kindFloat}, nil
	case "boolean":
		return typeRef{expr: "bool", kind: kindBool}, nil
	case "array":
		elem, err := m.resolve(schema.get("items"), propertyName)
		if err != nil {
			return typeRef{}, fmt.Errorf("items: %w", err)
		}
		items := schema.get("items")
		return typeRef{expr: "[]" + elem.expr, kind: kindSlice, elem: &elem, itemsNonNull: !m.allowsNull(items, 0)}, nil
	case "object":
		additional := schema.get("additionalProperties")
		switch {
		case additional.isTrue() && propertyName == "_meta":
			return typeRef{expr: "Meta", kind: kindMeta}, nil
		case additional.isTrue():
			return typeRef{expr: "map[string]jsontext.Value", kind: kindMap}, nil
		case additional != nil && additional.kind == '{':
			elem, err := m.resolve(additional, propertyName)
			if err != nil {
				return typeRef{}, err
			}
			return typeRef{expr: "map[string]" + elem.expr, kind: kindMap, elem: &elem, itemsNonNull: !m.allowsNull(additional, 0)}, nil
		}
		return typeRef{}, fmt.Errorf("inline object is not supported")
	}
	return typeRef{}, fmt.Errorf("unsupported type %q", types[0])
}

func onlyAnnotations(schema *node) bool {
	for _, objectMember := range schema.members {
		if objectMember.name != "description" && !strings.HasPrefix(objectMember.name, "x-") {
			return false
		}
	}
	return true
}

// resolveDef returns the Go type for a reference to a $def.
func (m *model) resolveDef(name string) (typeRef, error) {
	if manual, ok := manualDefs[name]; ok {
		return manual, nil
	}
	if skippedDefs[name] {
		return typeRef{}, fmt.Errorf("reference to skipped def %s", name)
	}
	def := m.defs.get(name)
	if def == nil {
		return typeRef{}, fmt.Errorf("unknown def %s", name)
	}
	if isRefAlias(def) {
		return m.resolveDef(def.refName())
	}
	goTypeName := defTypeName(name)
	switch {
	case def.has("anyOf") && !def.has("properties"):
		if isEnum(def.get("anyOf")) {
			return typeRef{expr: goTypeName, kind: kindEnum}, nil
		}
		return typeRef{expr: goTypeName, kind: kindUnion}, nil
	case def.has("oneOf") && !def.has("properties"):
		return typeRef{expr: goTypeName, kind: kindEnum}, nil
	case def.has("properties") || slices.Contains(def.typeNames(), "object"):
		return typeRef{expr: goTypeName, kind: kindStruct}, nil
	case slices.Equal(def.typeNames(), []string{"string"}):
		return typeRef{expr: goTypeName, kind: kindEnum}, nil
	case slices.Equal(def.typeNames(), []string{"integer"}):
		return typeRef{expr: goTypeName, kind: kindInt}, nil
	}
	return typeRef{}, fmt.Errorf("cannot reference def %s", name)
}

func scalarGoType(def *node) (string, error) {
	switch def.typeNames()[0] {
	case "string":
		return "string", nil
	case "integer":
		return integerGoType(def.get("format").stringValue())
	}
	return "", fmt.Errorf("unsupported scalar type %v", def.typeNames())
}

func integerGoType(format string) (string, error) {
	switch format {
	case "", "int64":
		return "int64", nil
	case "int32", "uint16", "uint32", "uint64":
		return format, nil
	case "uint":
		return "uint64", nil
	}
	return "", fmt.Errorf("unsupported integer format %q", format)
}

// linkUnions records, for each struct, the unions it belongs to, and for
// each nested union its parents.
func (m *model) linkUnions() error {
	for _, union := range m.unions {
		for _, variant := range union.variants {
			if variant.nested {
				nested, ok := m.unionByName[variant.typeName]
				if !ok {
					return fmt.Errorf("union %s: unknown nested union %s", union.name, variant.typeName)
				}
				nested.parents = append(nested.parents, union.name)
				continue
			}
			variantStruct, ok := m.structByName[variant.typeName]
			if !ok {
				return fmt.Errorf("union %s: variant type %s is not a struct", union.name, variant.typeName)
			}
			variantStruct.unions = append(variantStruct.unions, union.name)
		}
	}
	return nil
}

func (m *model) addMethods() error {
	sides := m.schema.get("x-methods")
	if sides == nil {
		return fmt.Errorf("schema has no x-methods")
	}
	for _, side := range sides.members {
		for _, entry := range side.value.members {
			for _, key := range entry.value.keys() {
				if key != "request" && key != "result" && key != "notification" {
					return fmt.Errorf("x-methods.%s.%s: unknown member %q", side.name, entry.name, key)
				}
			}
			found := false
			if ref := entry.value.get("request").stringValue(); ref != "" {
				found = true
				m.methods = append(m.methods, &method{
					name: entry.name, goName: "Method" + goName(entry.name), side: side.name,
					params: defTypeName(strings.TrimPrefix(ref, "#/$defs/")),
					result: defTypeName(strings.TrimPrefix(entry.value.get("result").stringValue(), "#/$defs/")),
				})
			}
			if ref := entry.value.get("notification").stringValue(); ref != "" {
				found = true
				m.methods = append(m.methods, &method{
					name: entry.name, goName: "Method" + goName(entry.name), side: side.name,
					params:       defTypeName(strings.TrimPrefix(ref, "#/$defs/")),
					notification: true,
				})
			}
			if !found {
				return fmt.Errorf("x-methods.%s.%s: no request or notification", side.name, entry.name)
			}
		}
	}
	// A method name can have several entries: mcp/message is a request
	// to the Client and a notification to the Agent, and proxy/successor
	// is a request and a notification.
	sort.SliceStable(m.methods, func(i, j int) bool {
		if m.methods[i].name != m.methods[j].name {
			return m.methods[i].name < m.methods[j].name
		}
		if m.methods[i].side != m.methods[j].side {
			return m.methods[i].side < m.methods[j].side
		}
		return !m.methods[i].notification && m.methods[j].notification
	})
	return nil
}

var initialisms = map[string]string{
	"id": "ID", "url": "URL", "uri": "URI", "http": "HTTP", "mcp": "MCP",
	"json": "JSON", "api": "API", "uuid": "UUID", "acp": "ACP", "llm": "LLM",
}

// typeRenames gives Go names to $defs whose schema name reads badly in
// Go. The tool call content variants "Content" and "Terminal" would sit
// next to ContentBlock and TerminalUpdate with names that say nothing
// about tool calls.
var typeRenames = map[string]string{
	"Content":  "ToolCallContentBlock",
	"Terminal": "TerminalReference",
}

// defTypeName returns the Go type name of a $def.
func defTypeName(name string) string {
	if renamed, ok := typeRenames[name]; ok {
		return renamed
	}
	return goName(name)
}

// goName converts a schema name (camelCase, snake_case, PascalCase, a
// method name, or a title) to an exported Go identifier.
func goName(name string) string {
	var words []string
	var current []rune
	flush := func() {
		if len(current) > 0 {
			words = append(words, string(current))
			current = current[:0]
		}
	}
	runes := []rune(name)
	for index, r := range runes {
		switch {
		case !unicode.IsLetter(r) && !unicode.IsDigit(r):
			flush()
		case unicode.IsUpper(r) && index > 0 && (unicode.IsLower(runes[index-1]) || unicode.IsDigit(runes[index-1])):
			flush()
			current = append(current, r)
		default:
			current = append(current, r)
		}
	}
	flush()
	var builder strings.Builder
	for _, word := range words {
		if initialism, ok := initialisms[strings.ToLower(word)]; ok {
			builder.WriteString(initialism)
			continue
		}
		wordRunes := []rune(strings.ToLower(word))
		wordRunes[0] = unicode.ToUpper(wordRunes[0])
		builder.WriteString(string(wordRunes))
	}
	return builder.String()
}
