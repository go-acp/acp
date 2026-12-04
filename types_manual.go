package acp

import (
	"bytes"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"fmt"
	"strconv"
)

type RequestID struct {
	number   int64
	text     string
	isString bool
	valid    bool
}

func NumberRequestID(number int64) RequestID {
	return RequestID{number: number, valid: true}
}

func StringRequestID(text string) RequestID {
	return RequestID{text: text, isString: true, valid: true}
}

func (id RequestID) IsZero() bool {
	return !id.valid
}

func (id RequestID) Number() (int64, bool) {
	return id.number, id.valid && !id.isString
}

func (id RequestID) Text() (string, bool) {
	return id.text, id.valid && id.isString
}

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

type Error struct {
	Code ErrorCode `json:"code"`

	Message string `json:"message"`

	Data jsontext.Value `json:"data,omitzero"`
}

func (e *Error) Error() string {
	return fmt.Sprintf("acp error %d: %s", e.Code, e.Message)
}

func (e *Error) Is(target error) bool {
	code, ok := target.(ErrorCode)
	return ok && e.Code == code
}

func (c ErrorCode) Error() string {
	return fmt.Sprintf("acp error code %d", int32(c))
}

func Text(text string) *TextContent {
	return &TextContent{Text: text}
}

func (r *RequestPermissionResponse) Selected() (PermissionOptionID, bool) {
	selected, ok := r.Outcome.(*SelectedPermissionOutcome)
	if !ok {
		return "", false
	}
	return selected.OptionID, true
}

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

func (e *Error) MarshalJSONTo(enc *jsontext.Encoder) error {
	if e == nil {
		return fmt.Errorf("acp: Error: nil value")
	}
	if err := checkErrorData(e, decodeOptions(true)); err != nil {
		return err
	}
	return marshalObject(enc, (*errorWire)(e))
}

func (e *Error) UnmarshalJSONFrom(dec *jsontext.Decoder) error {
	opts, _ := unmarshalOptions(dec.Options())
	if err := unmarshalObject(dec, (*errorWire)(e), &errorSpec); err != nil {
		return err
	}
	return checkErrorData(e, opts)
}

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

type SessionConfigSelectOptions struct {
	Options []SessionConfigSelectOption

	Groups []SessionConfigSelectGroup
}

func (o SessionConfigSelectOptions) IsZero() bool {
	return o.Options == nil && o.Groups == nil
}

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

type MultiSelectItems interface {
	isMultiSelectItems()
}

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

type direction int

const (
	directionClientToAgent direction = iota + 1
	directionAgentToClient
	directionBoth

	directionProxy
)

type methodKey struct {
	name         string
	direction    direction
	notification bool
}

type methodInfo struct {
	newParams func() any

	newResult func() any

	unstable bool
}
