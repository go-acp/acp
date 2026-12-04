package acp

import (
	"encoding/json/jsontext"
	"encoding/json/v2"
)

// The value of a session configuration option has a type that depends on
// the option's type, so the generated types keep it as raw JSON. These
// helpers build and read it.

// SelectConfigOption returns a select configuration option.
func SelectConfigOption(configID SessionConfigID, name string, current SessionConfigValueID, options ...SessionConfigSelectOption) SessionConfigOption {
	return SessionConfigOption{
		Type:         SessionConfigOptionTypeSelect,
		ConfigID:     configID,
		Name:         name,
		CurrentValue: mustMarshal(current),
		Options:      SessionConfigSelectOptions{Options: options},
	}
}

// BooleanConfigOption returns a boolean configuration option.
func BooleanConfigOption(configID SessionConfigID, name string, current bool) SessionConfigOption {
	return SessionConfigOption{
		Type:         SessionConfigOptionTypeBoolean,
		ConfigID:     configID,
		Name:         name,
		CurrentValue: mustMarshal(current),
	}
}

// SelectValue returns the current value of a select option.
func (o *SessionConfigOption) SelectValue() (SessionConfigValueID, bool) {
	var value SessionConfigValueID
	ok := o.Type == SessionConfigOptionTypeSelect && o.CurrentValue.Kind() == '"' && json.Unmarshal(o.CurrentValue, &value) == nil
	return value, ok
}

// BooleanValue returns the current value of a boolean option.
func (o *SessionConfigOption) BooleanValue() (bool, bool) {
	var value bool
	ok := o.Type == SessionConfigOptionTypeBoolean && isJSONBoolean(o.CurrentValue) && json.Unmarshal(o.CurrentValue, &value) == nil
	return value, ok
}

// SelectConfigValueRequest returns a request that sets a select option.
func SelectConfigValueRequest(sessionID SessionID, configID SessionConfigID, value SessionConfigValueID) *SetSessionConfigOptionRequest {
	return &SetSessionConfigOptionRequest{Type: SessionConfigValueTypeID, SessionID: sessionID, ConfigID: configID, Value: mustMarshal(value)}
}

// BooleanConfigValueRequest returns a request that sets a boolean option.
func BooleanConfigValueRequest(sessionID SessionID, configID SessionConfigID, value bool) *SetSessionConfigOptionRequest {
	return &SetSessionConfigOptionRequest{Type: SessionConfigValueTypeBoolean, SessionID: sessionID, ConfigID: configID, Value: mustMarshal(value)}
}

// SelectValue returns the value of a request with type "id".
func (r *SetSessionConfigOptionRequest) SelectValue() (SessionConfigValueID, bool) {
	var value SessionConfigValueID
	ok := r.Type == SessionConfigValueTypeID && r.Value.Kind() == '"' && json.Unmarshal(r.Value, &value) == nil
	return value, ok
}

// BooleanValue returns the value of a request with type "boolean".
func (r *SetSessionConfigOptionRequest) BooleanValue() (bool, bool) {
	var value bool
	ok := r.Type == SessionConfigValueTypeBoolean && isJSONBoolean(r.Value) && json.Unmarshal(r.Value, &value) == nil
	return value, ok
}

// isJSONBoolean reports whether value is true or false. json would read
// null as false.
func isJSONBoolean(value jsontext.Value) bool {
	return value.Kind() == 't' || value.Kind() == 'f'
}

// mustMarshal encodes a string or a bool, which cannot fail.
func mustMarshal[T string | bool | SessionConfigValueID](value T) jsontext.Value {
	encoded, err := json.Marshal(value)
	if err != nil {
		return jsontext.Value("null")
	}
	return encoded
}
