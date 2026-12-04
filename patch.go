package acp

import (
	"encoding/json/jsontext"
	"encoding/json/v2"
)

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

func PatchValue[T any](value T) Patch[T] {
	return Patch[T]{state: patchSet, value: value}
}

func PatchNull[T any]() Patch[T] {
	return Patch[T]{state: patchNull}
}

func (p Patch[T]) Get() (T, bool) {
	return p.value, p.state == patchSet
}

func (p Patch[T]) IsSet() bool {
	return p.state == patchSet
}

func (p Patch[T]) IsNull() bool {
	return p.state == patchNull
}

func (p Patch[T]) IsZero() bool {
	return p.state == patchAbsent
}

func (p Patch[T]) MarshalJSONTo(enc *jsontext.Encoder) error {
	if p.state != patchSet {
		return enc.WriteToken(jsontext.Null)
	}

	return json.MarshalEncode(enc, &p.value)
}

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

type Meta map[string]jsontext.Value
