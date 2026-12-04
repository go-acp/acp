package acp

import (
	"bytes"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"reflect"
	"slices"
	"sync"
)

// The union codecs are type-specific marshalers and unmarshalers. They are
// added to the options of every marshal and unmarshal call that starts at
// a generated type. Two unmarshaler sets with the same content exist: the
// pointer identity of the set in the options tells a decoder whether
// strict decoding is on.
var (
	codecsOnce          sync.Once
	unionMarshalers     *json.Marshalers
	lenientUnmarshalers *json.Unmarshalers
	strictUnmarshalers  *json.Unmarshalers
)

func loadCodecs() {
	codecsOnce.Do(func() {
		unionMarshalers = json.JoinMarshalers(slices.Concat(generatedMarshalers(), manualMarshalers())...)
		unmarshalers := slices.Concat(generatedUnmarshalers(), manualUnmarshalers())
		lenientUnmarshalers = json.JoinUnmarshalers(unmarshalers...)
		strictUnmarshalers = json.JoinUnmarshalers(unmarshalers...)
	})
}

// marshalOptions adds the union marshalers to opts.
func marshalOptions(opts json.Options) json.Options {
	loadCodecs()
	if current, ok := json.GetOption(opts, json.WithMarshalers); ok && current == unionMarshalers {
		return opts
	}
	return json.JoinOptions(opts, json.WithMarshalers(unionMarshalers))
}

// unmarshalOptions adds the union unmarshalers to opts, and reports whether
// strict decoding is on.
func unmarshalOptions(opts json.Options) (json.Options, bool) {
	loadCodecs()
	current, ok := json.GetOption(opts, json.WithUnmarshalers)
	switch {
	case ok && current == strictUnmarshalers:
		return opts, true
	case ok && current == lenientUnmarshalers:
		return opts, false
	}
	return json.JoinOptions(opts, json.WithUnmarshalers(lenientUnmarshalers)), false
}

// decodeOptions returns the options for decoding a message. Strict
// decoding turns off the lenient decoding that the schema allows with
// x-deserialize-default-on-error and x-deserialize-skip-invalid-items.
func decodeOptions(strict bool) json.Options {
	loadCodecs()
	if strict {
		return json.WithUnmarshalers(strictUnmarshalers)
	}
	return json.WithUnmarshalers(lenientUnmarshalers)
}

// validator reports whether a JSON value decodes as one Go type.
type validator func(value jsontext.Value, opts json.Options) error

func validateAs[T any](value jsontext.Value, opts json.Options) error {
	var target T
	return json.Unmarshal(value, &target, opts)
}

// objectSpec describes the decoding rules of a generated struct.
type objectSpec struct {
	name string
	// required are members that must be present and not null.
	required []string
	// forbidden are members that must not be present (propertyNames).
	forbidden []string
	// minItems are array members with a minimum number of items.
	minItems map[string]int
	// nonNullItems are array and object members whose items must not be
	// null.
	nonNullItems []string
	// lenient are members that are left out when they do not decode.
	lenient map[string]validator
	// skipInvalidItems are array members whose items are left out when
	// they do not decode.
	skipInvalidItems map[string]validator
	// oneOf are groups of alternatives. Exactly one alternative of each
	// group must match.
	oneOf [][]*alternativeSpec
	// dependencies are members that require other members when present
	// (an if/then of the schema).
	dependencies []memberDependency
	// tagField and variants give the rules for each value of a flattened
	// discriminator. other has the rules for a value that variants does not
	// name, or is nil.
	tagField string
	variants map[string]variantSpec
	other    *variantSpec
}

// memberDependency is a member that requires other members: when member is
// present, each member of requires must be present too.
type memberDependency struct {
	member   string
	requires []string
}

// variantSpec has the rules of one variant of a discriminated object.
type variantSpec struct {
	// required are members that must be present and not null.
	required []string
	// members check the type of members whose Go field does not, because
	// the type depends on the variant.
	members map[string]validator
	// oneOf are groups of alternatives, as in objectSpec.
	oneOf [][]*alternativeSpec
}

// alternativeSpec is an alternative of a oneOf: it matches when its
// required members are present and its forbidden members are not.
//
// In all rules, a member with the value null counts as absent, as for
// required members: the schema says that omitted and null are equivalent.
type alternativeSpec struct {
	name      string
	required  []string
	forbidden []string
}

func (spec *objectSpec) hasRules() bool {
	return len(spec.required) > 0 || len(spec.forbidden) > 0 || len(spec.minItems) > 0 ||
		len(spec.nonNullItems) > 0 || len(spec.oneOf) > 0 || len(spec.dependencies) > 0 || spec.tagField != ""
}

func (spec *objectSpec) canRepair() bool {
	return len(spec.lenient) > 0 || len(spec.skipInvalidItems) > 0
}

func marshalObject(enc *jsontext.Encoder, value any) error {
	return json.MarshalEncode(enc, value, marshalOptions(enc.Options()))
}

func unmarshalObject(dec *jsontext.Decoder, value any, spec *objectSpec) error {
	opts, strict := unmarshalOptions(dec.Options())
	raw, err := dec.ReadValue()
	if err != nil {
		return err
	}
	if raw.Kind() != '{' {
		return fmt.Errorf("acp: %s: want a JSON object, got %s", spec.name, raw.Kind())
	}
	lenient := !strict && spec.canRepair()
	checkErr := checkObject(raw, spec, opts)
	switch {
	case checkErr == nil:
		var saved reflect.Value
		if lenient {
			// Keep the destination as it was: decoding merges into it, and a
			// failed attempt may have changed some fields.
			saved = reflect.New(reflect.TypeOf(value).Elem())
			saved.Elem().Set(reflect.ValueOf(value).Elem())
		}
		err := json.Unmarshal(raw, value, opts)
		if err == nil || !lenient {
			return err
		}
		reflect.ValueOf(value).Elem().Set(saved.Elem())
	case !lenient:
		return fmt.Errorf("acp: %s: %w", spec.name, checkErr)
	}
	// Lenient decoding: leave out what does not decode and try again. This
	// only costs extra work for a message that needs it.
	repaired, repairErr := repairObject(raw, spec, opts)
	if repairErr != nil {
		return fmt.Errorf("acp: %s: %w", spec.name, repairErr)
	}
	if err := checkObject(repaired, spec, opts); err != nil {
		return fmt.Errorf("acp: %s: %w", spec.name, err)
	}
	return json.Unmarshal(repaired, value, opts)
}

// checkObject checks the rules of spec that the Go types do not check:
// required and forbidden members, minItems, null items, the rules of the
// discriminator value, oneOf groups, and member dependencies.
func checkObject(raw jsontext.Value, spec *objectSpec, opts json.Options) error {
	if !spec.hasRules() {
		return nil
	}
	present := map[string]bool{}
	tag, hasTag := "", false
	var typed map[string]jsontext.Value
	err := eachMember(raw, func(name string, value jsontext.Value) error {
		if value.Kind() == 'n' {
			return nil
		}
		present[name] = true
		if name == spec.tagField && value.Kind() == '"' {
			hasTag = true
			if err := json.Unmarshal(value, &tag); err != nil {
				return err
			}
		}
		if err := spec.checkMember(name, value); err != nil {
			return err
		}
		if spec.typedByVariant(name) {
			if typed == nil {
				typed = map[string]jsontext.Value{}
			}
			typed[name] = value.Clone()
		}
		return nil
	})
	if err != nil {
		return err
	}
	for _, name := range spec.required {
		if !present[name] {
			return fmt.Errorf("missing required member %q", name)
		}
	}
	if err := checkForbidden(present, spec.forbidden); err != nil {
		return err
	}
	if err := checkOneOf(present, spec.oneOf); err != nil {
		return err
	}
	for _, dependency := range spec.dependencies {
		if !present[dependency.member] {
			continue
		}
		for _, name := range dependency.requires {
			if !present[name] {
				return fmt.Errorf("member %q requires member %q", dependency.member, name)
			}
		}
	}
	if !hasTag {
		return nil
	}
	variant, known := spec.variants[tag]
	if !known {
		if spec.other == nil {
			return nil
		}
		variant = *spec.other
	}
	if err := variant.check(present, typed, opts); err != nil {
		return fmt.Errorf("%s %q: %w", spec.tagField, tag, err)
	}
	return nil
}

// checkMember checks the minItems and null item rules of one member. A
// value that is not an array or an object has no items: its type is the
// job of the Go type.
func (spec *objectSpec) checkMember(name string, value jsontext.Value) error {
	minimum, hasMinimum := spec.minItems[name]
	nonNull := slices.Contains(spec.nonNullItems, name)
	if !hasMinimum && !nonNull || value.Kind() != '[' && value.Kind() != '{' {
		return nil
	}
	count, hasNull, err := countItems(value)
	if err != nil {
		return err
	}
	if hasMinimum && count < minimum {
		return fmt.Errorf("member %q has %d items, want at least %d", name, count, minimum)
	}
	if nonNull && hasNull {
		return fmt.Errorf("member %q has a null item", name)
	}
	return nil
}

// typedByVariant reports whether a variant checks the type of a member.
func (spec *objectSpec) typedByVariant(name string) bool {
	for _, variant := range spec.variants {
		if _, ok := variant.members[name]; ok {
			return true
		}
	}
	if spec.other != nil {
		_, ok := spec.other.members[name]
		return ok
	}
	return false
}

// countItems returns the number of items of a JSON array, or of members of
// a JSON object, and whether one of them is null.
func countItems(value jsontext.Value) (int, bool, error) {
	kind := value.Kind()
	decoder := jsontext.NewDecoder(bytes.NewReader(value))
	if _, err := decoder.ReadToken(); err != nil {
		return 0, false, err
	}
	count, hasNull := 0, false
	for decoder.PeekKind() != ']' && decoder.PeekKind() != '}' {
		if kind == '{' {
			if _, err := decoder.ReadToken(); err != nil {
				return 0, false, err
			}
		}
		hasNull = hasNull || decoder.PeekKind() == 'n'
		if err := decoder.SkipValue(); err != nil {
			return 0, false, err
		}
		count++
	}
	return count, hasNull, nil
}

// checkObject checks a JSON object against the rules of a variant. It is
// used for the fallback variant of a union, whose Go type is raw JSON.
func (variant *variantSpec) checkObject(raw jsontext.Value, opts json.Options) error {
	present := map[string]bool{}
	var typed map[string]jsontext.Value
	err := eachMember(raw, func(name string, value jsontext.Value) error {
		if value.Kind() == 'n' {
			return nil
		}
		present[name] = true
		if _, ok := variant.members[name]; ok {
			if typed == nil {
				typed = map[string]jsontext.Value{}
			}
			typed[name] = value.Clone()
		}
		return nil
	})
	if err != nil {
		return err
	}
	return variant.check(present, typed, opts)
}

// check checks the rules of a variant against the members of an object:
// present has the names of the members that are not null, and typed has
// the values of the members whose type the variant checks.
func (variant *variantSpec) check(present map[string]bool, typed map[string]jsontext.Value, opts json.Options) error {
	for _, name := range variant.required {
		if !present[name] {
			return fmt.Errorf("missing required member %q", name)
		}
	}
	for name, memberValidator := range variant.members {
		value, ok := typed[name]
		if !ok {
			continue
		}
		if err := memberValidator(value, opts); err != nil {
			return fmt.Errorf("member %q: %w", name, err)
		}
	}
	return checkOneOf(present, variant.oneOf)
}

func checkForbidden(present map[string]bool, forbidden []string) error {
	for _, name := range forbidden {
		if present[name] {
			return fmt.Errorf("member %q is not allowed", name)
		}
	}
	return nil
}

// checkOneOf checks that exactly one alternative of each group matches.
func checkOneOf(present map[string]bool, groups [][]*alternativeSpec) error {
	for _, group := range groups {
		var matched []string
		for _, alternative := range group {
			if alternative.matches(present) {
				matched = append(matched, alternative.name)
			}
		}
		if len(matched) != 1 {
			names := make([]string, 0, len(group))
			for _, alternative := range group {
				names = append(names, alternative.name)
			}
			return fmt.Errorf("want exactly one of %v to match, got %d %v", names, len(matched), matched)
		}
	}
	return nil
}

func (alternative *alternativeSpec) matches(present map[string]bool) bool {
	for _, name := range alternative.required {
		if !present[name] {
			return false
		}
	}
	for _, name := range alternative.forbidden {
		if present[name] {
			return false
		}
	}
	return true
}

// exactlyOne reports whether exactly one of the conditions is true. The
// generated validate methods use it for oneOf groups.
func exactlyOne(conditions ...bool) bool {
	count := 0
	for _, condition := range conditions {
		if condition {
			count++
		}
	}
	return count == 1
}

// isAbsent reports whether a raw member is empty or null, which the
// decoder treats as absent.
func isAbsent(value jsontext.Value) bool {
	return len(value) == 0 || value.Kind() == 'n'
}

// hasNilItem reports whether a slice of a union type has a nil item, which
// encodes as null.
func hasNilItem[E any](items []E) bool {
	for _, item := range items {
		if any(item) == nil {
			return true
		}
	}
	return false
}

// hasNilValue reports whether a map of a union type has a nil value.
func hasNilValue[V any](values map[string]V) bool {
	for _, value := range values {
		if any(value) == nil {
			return true
		}
	}
	return false
}

// repairObject leaves out the lenient members that do not decode or break
// a member rule, and the items of skipInvalidItems arrays that do not
// decode or are null where null is not allowed.
func repairObject(raw jsontext.Value, spec *objectSpec, opts json.Options) (jsontext.Value, error) {
	var output bytes.Buffer
	encoder := jsontext.NewEncoder(&output)
	if err := encoder.WriteToken(jsontext.BeginObject); err != nil {
		return nil, err
	}
	changed := false
	err := eachMember(raw, func(name string, value jsontext.Value) error {
		if itemValidator, ok := spec.skipInvalidItems[name]; ok && value.Kind() == '[' {
			filtered, dropped, err := filterItems(value, itemValidator, slices.Contains(spec.nonNullItems, name), opts)
			if err != nil {
				return err
			}
			if dropped {
				value, changed = filtered, true
			}
		}
		if memberValidator, ok := spec.lenient[name]; ok {
			if memberValidator(value, opts) != nil || spec.checkMember(name, value) != nil {
				changed = true
				return nil
			}
		}
		if err := encoder.WriteToken(jsontext.String(name)); err != nil {
			return err
		}
		return encoder.WriteValue(value)
	})
	if err != nil {
		return nil, err
	}
	if !changed {
		return raw, nil
	}
	if err := encoder.WriteToken(jsontext.EndObject); err != nil {
		return nil, err
	}
	return jsontext.Value(bytes.TrimSpace(output.Bytes())), nil
}

func filterItems(raw jsontext.Value, itemValidator validator, nonNull bool, opts json.Options) (jsontext.Value, bool, error) {
	decoder := jsontext.NewDecoder(bytes.NewReader(raw))
	if _, err := decoder.ReadToken(); err != nil {
		return nil, false, err
	}
	var output bytes.Buffer
	encoder := jsontext.NewEncoder(&output)
	if err := encoder.WriteToken(jsontext.BeginArray); err != nil {
		return nil, false, err
	}
	dropped := false
	for decoder.PeekKind() != ']' {
		item, err := decoder.ReadValue()
		if err != nil {
			return nil, false, err
		}
		if nonNull && item.Kind() == 'n' || itemValidator(item, opts) != nil {
			dropped = true
			continue
		}
		if err := encoder.WriteValue(item); err != nil {
			return nil, false, err
		}
	}
	if err := encoder.WriteToken(jsontext.EndArray); err != nil {
		return nil, false, err
	}
	return jsontext.Value(bytes.TrimSpace(output.Bytes())), dropped, nil
}

// eachMember calls fn for each member of a JSON object, in order.
func eachMember(raw jsontext.Value, fn func(name string, value jsontext.Value) error) error {
	decoder := jsontext.NewDecoder(bytes.NewReader(raw))
	token, err := decoder.ReadToken()
	if err != nil {
		return err
	}
	if token.Kind() != '{' {
		return fmt.Errorf("want a JSON object, got %s", token.Kind())
	}
	for decoder.PeekKind() != '}' {
		nameToken, err := decoder.ReadToken()
		if err != nil {
			return err
		}
		name := nameToken.String()
		value, err := decoder.ReadValue()
		if err != nil {
			return err
		}
		if err := fn(name, value); err != nil {
			return err
		}
	}
	return nil
}

// readTagged reads a JSON object and its string discriminator. For a JSON
// null it returns a nil raw value.
func readTagged(dec *jsontext.Decoder, tagField string) (jsontext.Value, string, error) {
	raw, err := dec.ReadValue()
	if err != nil {
		return nil, "", err
	}
	switch raw.Kind() {
	case 'n':
		return nil, "", nil
	case '{':
	default:
		return nil, "", fmt.Errorf("want a JSON object, got %s", raw.Kind())
	}
	tag := ""
	found := false
	err = eachMember(raw, func(name string, value jsontext.Value) error {
		if name != tagField {
			return nil
		}
		found = true
		if value.Kind() != '"' {
			return fmt.Errorf("member %q is not a string", tagField)
		}
		return json.Unmarshal(value, &tag)
	})
	if err != nil {
		return nil, "", err
	}
	if !found {
		return nil, "", fmt.Errorf("missing discriminator %q", tagField)
	}
	return raw, tag, nil
}

// marshalVariant writes a variant struct with its discriminator first.
func marshalVariant(enc *jsontext.Encoder, tagField, tag string, variant any) error {
	encoded, err := json.Marshal(variant, marshalOptions(enc.Options()))
	if err != nil {
		return err
	}
	return writeTagged(enc, tagField, tag, encoded)
}

// marshalNested writes a variant that is itself a union, with the outer
// discriminator first.
func marshalNested(enc *jsontext.Encoder, tagField, tag string, marshalInner func(*jsontext.Encoder) error) error {
	var buffer bytes.Buffer
	inner := jsontext.NewEncoder(&buffer, marshalOptions(enc.Options()))
	if err := marshalInner(inner); err != nil {
		return err
	}
	return writeTagged(enc, tagField, tag, bytes.TrimSpace(buffer.Bytes()))
}

// checkVariant reports a typed nil pointer in a union value: the encoder
// cannot write its discriminator or its members.
func checkVariant(union string, value any) error {
	if value == nil {
		return nil
	}
	if variant := reflect.ValueOf(value); variant.Kind() == reflect.Pointer && variant.IsNil() {
		return fmt.Errorf("acp: %s: nil %T", union, value)
	}
	return nil
}

// marshalOther writes an unknown variant: its raw object when it has one,
// otherwise an object with only the discriminator. It fails when the
// decoder would not read the result back as the same unknown variant: for
// a known tag, a raw object with another tag, or a raw object without the
// members that the fallback variant of the schema requires.
func marshalOther(enc *jsontext.Encoder, union, tagField, tag string, raw jsontext.Value, knownTags []string, spec *variantSpec) error {
	if slices.Contains(knownTags, tag) {
		return fmt.Errorf("acp: Other%s: %s %q is a known value; use its variant type", union, tagField, tag)
	}
	if len(raw) == 0 {
		var buffer bytes.Buffer
		if err := writeTagged(jsontext.NewEncoder(&buffer), tagField, tag, []byte("{}")); err != nil {
			return err
		}
		raw = jsontext.Value(bytes.TrimSpace(buffer.Bytes()))
	} else {
		object, rawTag, err := readTagged(jsontext.NewDecoder(bytes.NewReader(raw)), tagField)
		switch {
		case err != nil:
			return fmt.Errorf("acp: Other%s: Raw: %w", union, err)
		case object == nil:
			return fmt.Errorf("acp: Other%s: Raw is null", union)
		case rawTag != tag:
			return fmt.Errorf("acp: Other%s: Raw has %s %q, want %q", union, tagField, rawTag, tag)
		}
	}
	if spec != nil {
		if err := spec.checkObject(raw, decodeOptions(true)); err != nil {
			return fmt.Errorf("acp: Other%s %q: %w", union, tag, err)
		}
	}
	return enc.WriteValue(raw)
}

// writeTagged writes the object encoded with the discriminator added as the
// first member. A discriminator member already in encoded is dropped.
func writeTagged(enc *jsontext.Encoder, tagField, tag string, encoded []byte) error {
	if err := enc.WriteToken(jsontext.BeginObject); err != nil {
		return err
	}
	if err := enc.WriteToken(jsontext.String(tagField)); err != nil {
		return err
	}
	if err := enc.WriteToken(jsontext.String(tag)); err != nil {
		return err
	}
	err := eachMember(encoded, func(name string, value jsontext.Value) error {
		if name == tagField {
			return nil
		}
		if err := enc.WriteToken(jsontext.String(name)); err != nil {
			return err
		}
		return enc.WriteValue(value)
	})
	if err != nil {
		return err
	}
	return enc.WriteToken(jsontext.EndObject)
}

// unmarshalNested decodes raw with a union unmarshal function.
func unmarshalNested(raw jsontext.Value, opts json.Options, unmarshalInner func(*jsontext.Decoder) error) error {
	decoder := jsontext.NewDecoder(bytes.NewReader(raw), opts)
	if err := unmarshalInner(decoder); err != nil {
		return err
	}
	if _, err := decoder.ReadToken(); !errors.Is(err, io.EOF) {
		return fmt.Errorf("trailing data after object")
	}
	return nil
}

// Marshal encodes a protocol value as JSON. The static type of value picks
// the encoding, so a union value gets its discriminator:
//
//	var update acp.SessionUpdate = &acp.AgentMessageChunk{...}
//	data, err := acp.Marshal(update) // {"sessionUpdate":"agent_message_chunk",...}
//
// json.Marshal of the same value writes no discriminator, because it sees
// only the dynamic type. Marshal fails for a value that the decoder would
// reject because a required member is missing.
func Marshal[T any](value T) ([]byte, error) {
	return json.Marshal(&value, marshalOptions(json.JoinOptions()))
}

// Unmarshal decodes JSON into a protocol value, with the lenient decoding
// that the schema allows. Pass a pointer, for example to a SessionUpdate.
func Unmarshal(data []byte, value any) error {
	return json.Unmarshal(data, value, decodeOptions(false))
}

// UnmarshalStrict decodes JSON into a protocol value without the lenient
// decoding that the schema allows, as a connection with StrictDecoding
// does.
func UnmarshalStrict(data []byte, value any) error {
	return json.Unmarshal(data, value, decodeOptions(true))
}
