package acp

import (
	"encoding/json/jsontext"
	"encoding/json/v2"
)

// Patch is a field of an upsert update. It has three states, which have
// different meanings when a Client applies the update to an entity it
// holds:
//
//   - absent (the zero value): the field is not sent, and the stored value
//     stays unchanged
//   - null: the field is sent as null, and the stored value is cleared
//   - set: the field is sent with a value, and the value replaces the
//     stored value
//
// A struct field of type Patch must have the omitzero option, so that the
// absent state is not written. All generated types do this.
type Patch[T any] struct {
	state patchState
	value T
}

type patchState uint8

const (
	patchAbsent patchState = iota
	patchNull
	patchSet
)

// PatchValue returns a Patch that sets the value.
func PatchValue[T any](value T) Patch[T] {
	return Patch[T]{state: patchSet, value: value}
}

// PatchNull returns a Patch that clears the stored value.
func PatchNull[T any]() Patch[T] {
	return Patch[T]{state: patchNull}
}

// Get returns the value and true when the Patch sets a value.
func (p Patch[T]) Get() (T, bool) {
	return p.value, p.state == patchSet
}

// IsSet reports whether the Patch sets a value.
func (p Patch[T]) IsSet() bool {
	return p.state == patchSet
}

// IsNull reports whether the Patch clears the stored value.
func (p Patch[T]) IsNull() bool {
	return p.state == patchNull
}

// IsZero reports whether the Patch is absent. It makes the omitzero option
// leave out an absent Patch.
func (p Patch[T]) IsZero() bool {
	return p.state == patchAbsent
}

// MarshalJSONTo implements [json.MarshalerTo]. An absent Patch is written as
// null; use the omitzero option to leave it out.
func (p Patch[T]) MarshalJSONTo(enc *jsontext.Encoder) error {
	if p.state != patchSet {
		return enc.WriteToken(jsontext.Null)
	}
	// Marshal through a pointer so that an interface type T (a union) keeps
	// its static type and gets its discriminator.
	return json.MarshalEncode(enc, &p.value)
}

// UnmarshalJSONFrom implements [json.UnmarshalerFrom].
func (p *Patch[T]) UnmarshalJSONFrom(dec *jsontext.Decoder) error {
	if dec.PeekKind() == 'n' {
		if _, err := dec.ReadToken(); err != nil {
			return err
		}
		var zero T
		p.state, p.value = patchNull, zero
		return nil
	}
	var value T
	if err := json.UnmarshalDecode(dec, &value); err != nil {
		return err
	}
	p.state, p.value = patchSet, value
	return nil
}

// Meta is the value of a `_meta` field: extension data keyed by a
// namespaced name, such as "com.example/requestId".
//
// On upsert updates, `_meta` is a patch: a key whose value is the JSON
// literal null removes that key from the stored metadata.
type Meta map[string]jsontext.Value
