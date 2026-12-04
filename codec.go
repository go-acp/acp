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

func marshalOptions(opts json.Options) json.Options {
	loadCodecs()
	if current, ok := json.GetOption(opts, json.WithMarshalers); ok && current == unionMarshalers {
		return opts
	}
	return json.JoinOptions(opts, json.WithMarshalers(unionMarshalers))
}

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

func decodeOptions(strict bool) json.Options {
	loadCodecs()
	if strict {
		return json.WithUnmarshalers(strictUnmarshalers)
	}
	return json.WithUnmarshalers(lenientUnmarshalers)
}

type validator func(value jsontext.Value, opts json.Options) error

func validateAs[T any](value jsontext.Value, opts json.Options) error {
	var target T
	return json.Unmarshal(value, &target, opts)
}

type objectSpec struct {
	name string

	required []string

	forbidden []string

	minItems map[string]int

	nonNullItems []string

	lenient map[string]validator

	skipInvalidItems map[string]validator

	oneOf [][]*alternativeSpec

	dependencies []memberDependency

	tagField string
	variants map[string]variantSpec
	other    *variantSpec
}

type memberDependency struct {
	member   string
	requires []string
}

type variantSpec struct {
	required []string

	members map[string]validator

	oneOf [][]*alternativeSpec
}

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

	repaired, repairErr := repairObject(raw, spec, opts)
	if repairErr != nil {
		return fmt.Errorf("acp: %s: %w", spec.name, repairErr)
	}
	if err := checkObject(repaired, spec, opts); err != nil {
		return fmt.Errorf("acp: %s: %w", spec.name, err)
	}
	return json.Unmarshal(repaired, value, opts)
}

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

func exactlyOne(conditions ...bool) bool {
	count := 0
	for _, condition := range conditions {
		if condition {
			count++
		}
	}
	return count == 1
}

func isAbsent(value jsontext.Value) bool {
	return len(value) == 0 || value.Kind() == 'n'
}

func hasNilItem[E any](items []E) bool {
	for _, item := range items {
		if any(item) == nil {
			return true
		}
	}
	return false
}

func hasNilValue[V any](values map[string]V) bool {
	for _, value := range values {
		if any(value) == nil {
			return true
		}
	}
	return false
}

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

func marshalVariant(enc *jsontext.Encoder, tagField, tag string, variant any) error {
	encoded, err := json.Marshal(variant, marshalOptions(enc.Options()))
	if err != nil {
		return err
	}
	return writeTagged(enc, tagField, tag, encoded)
}

func marshalNested(enc *jsontext.Encoder, tagField, tag string, marshalInner func(*jsontext.Encoder) error) error {
	var buffer bytes.Buffer
	inner := jsontext.NewEncoder(&buffer, marshalOptions(enc.Options()))
	if err := marshalInner(inner); err != nil {
		return err
	}
	return writeTagged(enc, tagField, tag, bytes.TrimSpace(buffer.Bytes()))
}

func checkVariant(union string, value any) error {
	if value == nil {
		return nil
	}
	if variant := reflect.ValueOf(value); variant.Kind() == reflect.Pointer && variant.IsNil() {
		return fmt.Errorf("acp: %s: nil %T", union, value)
	}
	return nil
}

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

func Marshal[T any](value T) ([]byte, error) {
	return json.Marshal(&value, marshalOptions(json.JoinOptions()))
}

func Unmarshal(data []byte, value any) error {
	return json.Unmarshal(data, value, decodeOptions(false))
}

func UnmarshalStrict(data []byte, value any) error {
	return json.Unmarshal(data, value, decodeOptions(true))
}
