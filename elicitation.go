package acp

import (
	"encoding/json/jsontext"
	"encoding/json/v2"
	"fmt"
	"maps"
	"math"
	"slices"
	"unicode/utf8"
)

func ValidateElicitationContent(schema *ElicitationSchema, content map[string]jsontext.Value) error {
	var properties map[string]ElicitationPropertySchema
	var required []string
	if schema != nil {
		properties, required = schema.Properties, schema.Required
	}
	for _, name := range required {
		if _, ok := content[name]; !ok {
			return fmt.Errorf("acp: property %q is required", name)
		}
	}
	for _, name := range slices.Sorted(maps.Keys(content)) {
		property, ok := properties[name]
		if !ok {
			return fmt.Errorf("acp: property %q is not in the requested schema", name)
		}
		if err := validateProperty(property, content[name]); err != nil {
			return fmt.Errorf("acp: property %q: %w", name, err)
		}
	}
	return nil
}

func validateProperty(property ElicitationPropertySchema, value jsontext.Value) error {
	switch property := property.(type) {
	case *StringPropertySchema:
		var text string
		if value.Kind() != '"' || json.Unmarshal(value, &text) != nil {
			return fmt.Errorf("want a string, got %s", value)
		}
		length := uint32(utf8.RuneCountInString(text))
		if property.MinLength != nil && length < *property.MinLength {
			return fmt.Errorf("needs at least %d characters", *property.MinLength)
		}
		if property.MaxLength != nil && length > *property.MaxLength {
			return fmt.Errorf("allows at most %d characters", *property.MaxLength)
		}
		if len(property.Enum) > 0 && !slices.Contains(property.Enum, text) {
			return fmt.Errorf("%q is not one of the options", text)
		}
		if len(property.OneOf) > 0 && !slices.ContainsFunc(property.OneOf, func(option EnumOption) bool { return option.Const == text }) {
			return fmt.Errorf("%q is not one of the options", text)
		}
	case *NumberPropertySchema:
		number, err := decodeNumber(value)
		if err != nil {
			return err
		}
		if property.Minimum != nil && number < *property.Minimum {
			return fmt.Errorf("must be at least %v", *property.Minimum)
		}
		if property.Maximum != nil && number > *property.Maximum {
			return fmt.Errorf("must be at most %v", *property.Maximum)
		}
	case *IntegerPropertySchema:
		number, err := decodeNumber(value)
		if err != nil {
			return err
		}
		if number != math.Trunc(number) {
			return fmt.Errorf("want an integer, got %s", value)
		}
		if property.Minimum != nil && number < float64(*property.Minimum) {
			return fmt.Errorf("must be at least %d", *property.Minimum)
		}
		if property.Maximum != nil && number > float64(*property.Maximum) {
			return fmt.Errorf("must be at most %d", *property.Maximum)
		}
	case *BooleanPropertySchema:
		if kind := value.Kind(); kind != 't' && kind != 'f' {
			return fmt.Errorf("want a boolean, got %s", value)
		}
	case *MultiSelectPropertySchema:
		var selected []string
		if value.Kind() != '[' || json.Unmarshal(value, &selected) != nil {
			return fmt.Errorf("want an array of strings, got %s", value)
		}
		count := uint64(len(selected))
		if property.MinItems != nil && count < *property.MinItems {
			return fmt.Errorf("needs at least %d choices", *property.MinItems)
		}
		if property.MaxItems != nil && count > *property.MaxItems {
			return fmt.Errorf("allows at most %d choices", *property.MaxItems)
		}
		var options []string
		switch items := property.Items.(type) {
		case *StringMultiSelectItems:
			options = items.Enum
		case *TitledMultiSelectItems:
			for _, option := range items.AnyOf {
				options = append(options, option.Const)
			}
		default:

			return nil
		}
		for _, choice := range selected {
			if !slices.Contains(options, choice) {
				return fmt.Errorf("%q is not one of the options", choice)
			}
		}
	}

	return nil
}

func decodeNumber(value jsontext.Value) (float64, error) {
	var number float64
	if value.Kind() != '0' || json.Unmarshal(value, &number) != nil {
		return 0, fmt.Errorf("want a number, got %s", value)
	}
	return number, nil
}
