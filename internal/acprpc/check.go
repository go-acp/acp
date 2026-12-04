package acprpc

import (
	"bytes"
	"encoding/json/jsontext"
	"fmt"
	"path/filepath"

	"github.com/go-acp/acp"
)

// CheckPermissionRequest checks the rules of the spec that the generated
// types cannot express: at least one option, unique option IDs, and an
// absolute cwd for a command subject.
func CheckPermissionRequest(request *acp.RequestPermissionRequest) error {
	if len(request.Options) == 0 {
		return acp.InvalidParamsError("options must have at least one option")
	}
	optionIDs := make(map[acp.PermissionOptionID]struct{}, len(request.Options))
	for _, option := range request.Options {
		if _, duplicate := optionIDs[option.OptionID]; duplicate {
			return acp.InvalidParamsError("optionId %q is not unique", option.OptionID)
		}
		optionIDs[option.OptionID] = struct{}{}
	}
	if subject, ok := request.Subject.(*acp.CommandPermissionSubject); ok && subject != nil && !filepath.IsAbs(string(subject.Cwd)) {
		return acp.InvalidParamsError("command subject cwd must be an absolute path")
	}
	return nil
}

// CheckElicitationScope checks that a received elicitation has exactly one
// of sessionId and requestId, and no toolCallId with requestId.
func CheckElicitationScope(request *acp.CreateElicitationRequest) error {
	hasSession, hasRequest := request.SessionID != "", !request.RequestID.IsZero()
	switch {
	case hasSession == hasRequest:
		return acp.InvalidParamsError("exactly one of sessionId and requestId must be present")
	case hasRequest && request.ToolCallID != "":
		return acp.InvalidParamsError("toolCallId is not allowed with requestId")
	}
	return nil
}

// CheckElicitationForm rejects forms that no Client can render, as the
// spec lists them: a required entry with no matching property, and a
// string property that sets both enum and oneOf. Other checks stay with
// the handler, because a Client can support custom property types.
func CheckElicitationForm(schema *acp.ElicitationSchema) error {
	if schema == nil {
		return nil
	}
	for _, name := range schema.Required {
		if _, ok := schema.Properties[name]; !ok {
			return acp.InvalidParamsError("required property %q is not in properties", name)
		}
	}
	for name, property := range schema.Properties {
		if stringProperty, ok := property.(*acp.StringPropertySchema); ok && stringProperty != nil &&
			stringProperty.Enum != nil && stringProperty.OneOf != nil {
			return acp.InvalidParamsError("property %q sets both enum and oneOf", name)
		}
	}
	return nil
}

// HasNonNullMember reports whether the JSON object raw has the member name
// with a value other than null.
func HasNonNullMember(raw jsontext.Value, name string) bool {
	found := false
	_ = eachMember(raw, func(memberName string, value jsontext.Value) error {
		if memberName == name && value.Kind() != 'n' {
			found = true
		}
		return nil
	})
	return found
}

// eachMember calls fn for each member of the JSON object raw, in order.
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
