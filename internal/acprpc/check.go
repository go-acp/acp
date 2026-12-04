package acprpc

import (
	"bytes"
	"encoding/json/jsontext"
	"fmt"
	"strings"

	"github.com/go-acp/acp"
)

func CheckPermissionRequest(request *acp.RequestPermissionRequest, isAbsolute func(string) bool) error {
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
	if subject, ok := request.Subject.(*acp.CommandPermissionSubject); ok && subject != nil && !isAbsolute(string(subject.Cwd)) {
		return acp.InvalidParamsError("command subject cwd must be an absolute path")
	}
	return nil
}

func IsAbsoluteOnAnyOS(path string) bool {
	switch {
	case strings.HasPrefix(path, "/"), strings.HasPrefix(path, `\\`):
		return true
	case len(path) >= 3 && path[1] == ':' && (path[2] == '\\' || path[2] == '/'):
		letter := path[0] | 0x20
		return letter >= 'a' && letter <= 'z'
	}
	return false
}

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
