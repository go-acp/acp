package acp

import (
	"encoding/json/jsontext"
	"encoding/json/v2"
)

func SelectConfigOption(configID SessionConfigID, name string, current SessionConfigValueID, options ...SessionConfigSelectOption) SessionConfigOption {
	return SessionConfigOption{
		Type:         SessionConfigOptionTypeSelect,
		ConfigID:     configID,
		Name:         name,
		CurrentValue: mustMarshal(current),
		Options:      SessionConfigSelectOptions{Options: options},
	}
}

func BooleanConfigOption(configID SessionConfigID, name string, current bool) SessionConfigOption {
	return SessionConfigOption{
		Type:         SessionConfigOptionTypeBoolean,
		ConfigID:     configID,
		Name:         name,
		CurrentValue: mustMarshal(current),
	}
}

func (o *SessionConfigOption) SelectValue() (SessionConfigValueID, bool) {
	var value SessionConfigValueID
	ok := o.Type == SessionConfigOptionTypeSelect && o.CurrentValue.Kind() == '"' && json.Unmarshal(o.CurrentValue, &value) == nil
	return value, ok
}

func (o *SessionConfigOption) BooleanValue() (bool, bool) {
	var value bool
	ok := o.Type == SessionConfigOptionTypeBoolean && isJSONBoolean(o.CurrentValue) && json.Unmarshal(o.CurrentValue, &value) == nil
	return value, ok
}

func SelectConfigValueRequest(sessionID SessionID, configID SessionConfigID, value SessionConfigValueID) *SetSessionConfigOptionRequest {
	return &SetSessionConfigOptionRequest{Type: SessionConfigValueTypeID, SessionID: sessionID, ConfigID: configID, Value: mustMarshal(value)}
}

func BooleanConfigValueRequest(sessionID SessionID, configID SessionConfigID, value bool) *SetSessionConfigOptionRequest {
	return &SetSessionConfigOptionRequest{Type: SessionConfigValueTypeBoolean, SessionID: sessionID, ConfigID: configID, Value: mustMarshal(value)}
}

func (r *SetSessionConfigOptionRequest) SelectValue() (SessionConfigValueID, bool) {
	var value SessionConfigValueID
	ok := r.Type == SessionConfigValueTypeID && r.Value.Kind() == '"' && json.Unmarshal(r.Value, &value) == nil
	return value, ok
}

func (r *SetSessionConfigOptionRequest) BooleanValue() (bool, bool) {
	var value bool
	ok := r.Type == SessionConfigValueTypeBoolean && isJSONBoolean(r.Value) && json.Unmarshal(r.Value, &value) == nil
	return value, ok
}

func isJSONBoolean(value jsontext.Value) bool {
	return value.Kind() == 't' || value.Kind() == 'f'
}

func mustMarshal[T string | bool | SessionConfigValueID](value T) jsontext.Value {
	encoded, err := json.Marshal(value)
	if err != nil {
		return jsontext.Value("null")
	}
	return encoded
}
