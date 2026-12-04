package acp

import (
	"bytes"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"fmt"
	"strconv"
)

// This file has the protocol types that the generator does not produce:
// untagged unions and types with rules that JSON Schema cannot express well.

// RequestID is a JSON-RPC request ID: a string or an integer, never null.
// The two forms are different IDs: 1 and "1" do not match.
//
// The zero value is not a valid ID. It is the absent state of an optional
// field.
type RequestID struct {
	number   int64
	text     string
	isString bool
	valid    bool
}

// NumberRequestID returns an integer request ID.
func NumberRequestID(number int64) RequestID {
	return RequestID{number: number, valid: true}
}

// StringRequestID returns a string request ID.
func StringRequestID(text string) RequestID {
	return RequestID{text: text, isString: true, valid: true}
}

// IsZero reports whether the ID is the zero value.
func (id RequestID) IsZero() bool {
	return !id.valid
}

// Number returns the integer form and true when the ID is an integer.
func (id RequestID) Number() (int64, bool) {
	return id.number, id.valid && !id.isString
}

// Text returns the string form and true when the ID is a string.
func (id RequestID) Text() (string, bool) {
	return id.text, id.valid && id.isString
}

// String returns the ID as JSON text, for example 7 or "abc".
func (id RequestID) String() string {
	switch {
	case !id.valid:
		return "<none>"
	case id.isString:
		return strconv.Quote(id.text)
	default:
		return strconv.FormatInt(id.number, 10)
	}
}

// MarshalJSONTo implements [json.MarshalerTo].
func (id RequestID) MarshalJSONTo(enc *jsontext.Encoder) error {
	switch {
	case !id.valid:
		return fmt.Errorf("acp: marshal a zero RequestID")
	case id.isString:
		return enc.WriteToken(jsontext.String(id.text))
	default:
		return enc.WriteToken(jsontext.Int(id.number))
	}
}

// UnmarshalJSONFrom implements [json.UnmarshalerFrom]. It accepts a string
// or an integer, and rejects null and other values.
func (id *RequestID) UnmarshalJSONFrom(dec *jsontext.Decoder) error {
	token, err := dec.ReadToken()
	if err != nil {
		return err
	}
	switch token.Kind() {
	case '"':
		*id = StringRequestID(token.String())
		return nil
	case '0':
		number, err := strconv.ParseInt(token.String(), 10, 64)
		if err != nil {
			return fmt.Errorf("acp: request ID %s is not an integer", token.String())
		}
		*id = NumberRequestID(number)
		return nil
	}
	return fmt.Errorf("acp: request ID must be a string or an integer, got %s", token.Kind())
}

// Error is a JSON-RPC error object. It implements the error interface, so
// a handler can return it to choose the code of its error response.
type Error struct {
	// Code identifies the kind of error. Receivers treat an unknown code as
	// a generic failure.
	Code ErrorCode `json:"code"`
	// Message is a short description of the error, in plain text.
	Message string `json:"message"`
	// Data is additional information, whose shape depends on the code.
	// See [Error.UnsupportedProtocolVersion] and [Error.SessionNotFound].
	Data jsontext.Value `json:"data,omitzero"`
}

// Error implements the error interface.
func (e *Error) Error() string {
	return fmt.Sprintf("acp error %d: %s", e.Code, e.Message)
}

// Is reports whether target is the ErrorCode of e, so that
// errors.Is(err, acp.ErrorCodeRequestCancelled) tests the code of an error
// response.
func (e *Error) Is(target error) bool {
	code, ok := target.(ErrorCode)
	return ok && e.Code == code
}

// Error implements the error interface, so that an ErrorCode can be the
// target of errors.Is.
func (c ErrorCode) Error() string {
	return fmt.Sprintf("acp error code %d", int32(c))
}

// Text returns a text content block.
func Text(text string) *TextContent {
	return &TextContent{Text: text}
}

// Selected returns the option the user selected, and false when the
// outcome is not a selection (cancelled, or a custom or future outcome).
// Anything other than a selection is not approval.
func (r *RequestPermissionResponse) Selected() (PermissionOptionID, bool) {
	selected, ok := r.Outcome.(*SelectedPermissionOutcome)
	if !ok {
		return "", false
	}
	return selected.OptionID, true
}

// UnsupportedProtocolVersion decodes Data for code
// [ErrorCodeUnsupportedProtocolVersion].
func (e *Error) UnsupportedProtocolVersion() (*UnsupportedProtocolVersionErrorData, error) {
	if e.Code != ErrorCodeUnsupportedProtocolVersion {
		return nil, fmt.Errorf("acp: error code is %d, not %d", e.Code, ErrorCodeUnsupportedProtocolVersion)
	}
	data := new(UnsupportedProtocolVersionErrorData)
	if err := json.Unmarshal(e.Data, data); err != nil {
		return nil, err
	}
	return data, nil
}

// SessionNotFound decodes Data for code [ErrorCodeResourceNotFound].
func (e *Error) SessionNotFound() (*SessionNotFoundErrorData, error) {
	if e.Code != ErrorCodeResourceNotFound {
		return nil, fmt.Errorf("acp: error code is %d, not %d", e.Code, ErrorCodeResourceNotFound)
	}
	data := new(SessionNotFoundErrorData)
	if err := json.Unmarshal(e.Data, data); err != nil {
		return nil, err
	}
	return data, nil
}

type errorWire Error

// MarshalJSONTo implements [json.MarshalerTo]. It fails for an error that
// breaks the schema rule for code -32022, which the decoder rejects.
func (e *Error) MarshalJSONTo(enc *jsontext.Encoder) error {
	if e == nil {
		return fmt.Errorf("acp: Error: nil value")
	}
	if err := checkErrorData(e, decodeOptions(true)); err != nil {
		return err
	}
	return marshalObject(enc, (*errorWire)(e))
}

// UnmarshalJSONFrom implements [json.UnmarshalerFrom]. It checks the
// required members and the schema rule for code -32022.
func (e *Error) UnmarshalJSONFrom(dec *jsontext.Decoder) error {
	opts, _ := unmarshalOptions(dec.Options())
	if err := unmarshalObject(dec, (*errorWire)(e), &errorSpec); err != nil {
		return err
	}
	return checkErrorData(e, opts)
}

// checkErrorData checks the schema rule that code -32022 has data of type
// UnsupportedProtocolVersionErrorData. Other codes take any data.
func checkErrorData(e *Error, opts json.Options) error {
	if e.Code != ErrorCodeUnsupportedProtocolVersion {
		return nil
	}
	if isAbsent(e.Data) {
		return fmt.Errorf("acp: Error: code %d requires data", e.Code)
	}
	if err := validateAs[UnsupportedProtocolVersionErrorData](e.Data, opts); err != nil {
		return fmt.Errorf("acp: Error: code %d: data: %w", e.Code, err)
	}
	return nil
}

var errorSpec = objectSpec{name: "Error", required: []string{"code", "message"}}

// ResourceContents is the `resource` of an [EmbeddedResource]: text or
// binary contents. The set of variants is closed.
//
// The variants are:
//   - [TextResourceContents] (has `text`)
//   - [BlobResourceContents] (has `blob`)
type ResourceContents interface {
	isResourceContents()
}

func (*TextResourceContents) isResourceContents() {}
func (*BlobResourceContents) isResourceContents() {}

func marshalResourceContents(enc *jsontext.Encoder, pointer *ResourceContents) error {
	if err := checkVariant("ResourceContents", *pointer); err != nil {
		return err
	}
	switch value := (*pointer).(type) {
	case nil:
		return enc.WriteToken(jsontext.Null)
	case *TextResourceContents:
		if err := value.validate(); err != nil {
			return err
		}
		return marshalObject(enc, (*textResourceContentsWire)(value))
	case *BlobResourceContents:
		if err := value.validate(); err != nil {
			return err
		}
		return marshalObject(enc, (*blobResourceContentsWire)(value))
	}
	return fmt.Errorf("acp: ResourceContents: unsupported variant type %T", *pointer)
}

func unmarshalResourceContents(dec *jsontext.Decoder, value *ResourceContents) error {
	raw, err := dec.ReadValue()
	if err != nil {
		return err
	}
	if raw.Kind() == 'n' {
		*value = nil
		return nil
	}
	hasText, hasBlob, err := hasMembers(raw, "text", "blob")
	if err != nil {
		return fmt.Errorf("acp: ResourceContents: %w", err)
	}
	// The schema is an anyOf, and neither alternative forbids other
	// members: an object with text and blob matches the text alternative,
	// which is the first.
	switch {
	case hasText:
		contents := new(TextResourceContents)
		if err := json.Unmarshal(raw, contents, dec.Options()); err != nil {
			return err
		}
		*value = contents
	case hasBlob:
		contents := new(BlobResourceContents)
		if err := json.Unmarshal(raw, contents, dec.Options()); err != nil {
			return err
		}
		*value = contents
	default:
		return fmt.Errorf("acp: ResourceContents: want text or blob")
	}
	return nil
}

// SessionConfigSelectOptions are the possible values of a select config
// option: a flat list of options, or a list of groups. Exactly one of the
// two fields is set, with at least one item. The set of forms is closed.
type SessionConfigSelectOptions struct {
	// Options is the flat list form.
	Options []SessionConfigSelectOption
	// Groups is the grouped form.
	Groups []SessionConfigSelectGroup
}

// IsZero reports whether neither form is set.
func (o SessionConfigSelectOptions) IsZero() bool {
	return o.Options == nil && o.Groups == nil
}

// MarshalJSONTo implements [json.MarshalerTo]. It fails when the set form
// has no items: the schema requires at least one.
func (o SessionConfigSelectOptions) MarshalJSONTo(enc *jsontext.Encoder) error {
	if o.Groups != nil {
		if len(o.Groups) == 0 {
			return fmt.Errorf("acp: SessionConfigSelectOptions: no groups")
		}
		return json.MarshalEncode(enc, o.Groups)
	}
	if len(o.Options) == 0 {
		return fmt.Errorf("acp: SessionConfigSelectOptions: no options")
	}
	return json.MarshalEncode(enc, o.Options)
}

// UnmarshalJSONFrom implements [json.UnmarshalerFrom]. An item with a
// `groupId` member selects the grouped form. An empty array is rejected:
// both forms require at least one item.
func (o *SessionConfigSelectOptions) UnmarshalJSONFrom(dec *jsontext.Decoder) error {
	raw, err := dec.ReadValue()
	if err != nil {
		return err
	}
	if raw.Kind() != '[' {
		return fmt.Errorf("acp: SessionConfigSelectOptions: want an array, got %s", raw.Kind())
	}
	var items []jsontext.Value
	if err := json.Unmarshal(raw, &items); err != nil {
		return err
	}
	if len(items) == 0 {
		return fmt.Errorf("acp: SessionConfigSelectOptions: want at least one item")
	}
	grouped, _, err := hasMembers(items[0], "groupId", "")
	if err != nil {
		return fmt.Errorf("acp: SessionConfigSelectOptions: %w", err)
	}
	*o = SessionConfigSelectOptions{}
	if grouped {
		return json.Unmarshal(raw, &o.Groups, dec.Options())
	}
	return json.Unmarshal(raw, &o.Options, dec.Options())
}

// MultiSelectItems describes the items of a multi-select elicitation
// property.
//
// The variants are:
//   - [StringMultiSelectItems] (type "string")
//   - [TitledMultiSelectItems] (no type; has `anyOf`)
//   - [OtherMultiSelectItems] for custom and future types
type MultiSelectItems interface {
	isMultiSelectItems()
}

// OtherMultiSelectItems is a [MultiSelectItems] with a `type` that the
// pinned schema does not define. Raw is the complete JSON object.
type OtherMultiSelectItems struct {
	Type string
	Raw  jsontext.Value
}

func (*StringMultiSelectItems) isMultiSelectItems() {}
func (*TitledMultiSelectItems) isMultiSelectItems() {}
func (*OtherMultiSelectItems) isMultiSelectItems()  {}

func marshalMultiSelectItems(enc *jsontext.Encoder, pointer *MultiSelectItems) error {
	if err := checkVariant("MultiSelectItems", *pointer); err != nil {
		return err
	}
	switch value := (*pointer).(type) {
	case nil:
		return enc.WriteToken(jsontext.Null)
	case *StringMultiSelectItems:
		if err := value.validate(); err != nil {
			return err
		}
		return marshalVariant(enc, "type", "string", (*stringMultiSelectItemsWire)(value))
	case *TitledMultiSelectItems:
		if err := value.validate(); err != nil {
			return err
		}
		return marshalObject(enc, (*titledMultiSelectItemsWire)(value))
	case *OtherMultiSelectItems:
		return marshalOther(enc, "MultiSelectItems", "type", value.Type, value.Raw, []string{"string"}, nil)
	}
	return fmt.Errorf("acp: MultiSelectItems: unsupported variant type %T", *pointer)
}

func unmarshalMultiSelectItems(dec *jsontext.Decoder, value *MultiSelectItems) error {
	raw, err := dec.ReadValue()
	if err != nil {
		return err
	}
	if raw.Kind() == 'n' {
		*value = nil
		return nil
	}
	hasType, _, err := hasMembers(raw, "type", "")
	if err != nil {
		return fmt.Errorf("acp: MultiSelectItems: %w", err)
	}
	if !hasType {
		items := new(TitledMultiSelectItems)
		if err := json.Unmarshal(raw, items, dec.Options()); err != nil {
			return err
		}
		*value = items
		return nil
	}
	raw = raw.Clone()
	_, tag, err := readTagged(jsontext.NewDecoder(bytes.NewReader(raw)), "type")
	if err != nil {
		return fmt.Errorf("acp: MultiSelectItems: %w", err)
	}
	if tag != "string" {
		*value = &OtherMultiSelectItems{Type: tag, Raw: raw}
		return nil
	}
	items := new(StringMultiSelectItems)
	if err := json.Unmarshal(raw, items, dec.Options()); err != nil {
		return err
	}
	*value = items
	return nil
}

// hasMembers reports whether a JSON object has members named first and
// second. An empty name is never present.
func hasMembers(raw jsontext.Value, first, second string) (bool, bool, error) {
	hasFirst, hasSecond := false, false
	err := eachMember(raw, func(name string, _ jsontext.Value) error {
		hasFirst = hasFirst || (first != "" && name == first)
		hasSecond = hasSecond || (second != "" && name == second)
		return nil
	})
	return hasFirst, hasSecond, err
}

func manualMarshalers() []*json.Marshalers {
	return []*json.Marshalers{
		json.MarshalToFunc(marshalResourceContents),
		json.MarshalToFunc(marshalMultiSelectItems),
	}
}

func manualUnmarshalers() []*json.Unmarshalers {
	return []*json.Unmarshalers{
		json.UnmarshalFromFunc(unmarshalResourceContents),
		json.UnmarshalFromFunc(unmarshalMultiSelectItems),
	}
}

// direction says which side sends a method.
type direction int

const (
	directionClientToAgent direction = iota + 1
	directionAgentToClient
	directionBoth
	// directionProxy is a proxy chain method, sent between a conductor and
	// a proxy (the "proxy" side of the schema).
	directionProxy
)

// methodKey identifies a method of the schema: its name, its direction and
// whether it is a notification. One name can have several keys:
// mcp/message is a request from the Agent to the Client and a notification
// from the Client to the Agent, and proxy/successor is a request and a
// notification.
type methodKey struct {
	name         string
	direction    direction
	notification bool
}

// methodInfo describes one method of the schema.
type methodInfo struct {
	newParams func() any
	// newResult is nil for a notification.
	newResult func() any
	// unstable reports a method that only the unstable schema has.
	unstable bool
}
