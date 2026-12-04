package main

import (
	"bytes"
	"encoding/json/jsontext"
	"fmt"
	"io"
	"strings"
)

// node is a JSON value that keeps the order of object members. The schema
// generator needs the order of "properties" to emit struct fields in schema
// order, which a Go map does not keep.
type node struct {
	kind    jsontext.Kind
	members []member
	items   []*node
	str     string
	raw     string
}

type member struct {
	name  string
	value *node
}

// parseNode parses one JSON value.
func parseNode(data []byte) (*node, error) {
	decoder := jsontext.NewDecoder(bytes.NewReader(data))
	root, err := readNode(decoder)
	if err != nil {
		return nil, err
	}
	if _, err := decoder.ReadToken(); err != io.EOF {
		return nil, fmt.Errorf("trailing data after schema: %v", err)
	}
	return root, nil
}

func readNode(decoder *jsontext.Decoder) (*node, error) {
	token, err := decoder.ReadToken()
	if err != nil {
		return nil, err
	}
	result := &node{kind: token.Kind()}
	switch token.Kind() {
	case '{':
		for decoder.PeekKind() != '}' {
			nameToken, err := decoder.ReadToken()
			if err != nil {
				return nil, err
			}
			name := nameToken.String()
			value, err := readNode(decoder)
			if err != nil {
				return nil, err
			}
			result.members = append(result.members, member{name: name, value: value})
		}
		if _, err := decoder.ReadToken(); err != nil {
			return nil, err
		}
	case '[':
		for decoder.PeekKind() != ']' {
			item, err := readNode(decoder)
			if err != nil {
				return nil, err
			}
			result.items = append(result.items, item)
		}
		if _, err := decoder.ReadToken(); err != nil {
			return nil, err
		}
	case '"':
		result.str = token.String()
	default:
		result.raw = token.String()
	}
	return result, nil
}

// get returns the member with the given name, or nil.
func (n *node) get(name string) *node {
	if n == nil || n.kind != '{' {
		return nil
	}
	for _, objectMember := range n.members {
		if objectMember.name == name {
			return objectMember.value
		}
	}
	return nil
}

func (n *node) has(name string) bool {
	return n.get(name) != nil
}

// keys returns the member names in order.
func (n *node) keys() []string {
	if n == nil {
		return nil
	}
	names := make([]string, 0, len(n.members))
	for _, objectMember := range n.members {
		names = append(names, objectMember.name)
	}
	return names
}

// stringValue returns the string value of a string node, or "".
func (n *node) stringValue() string {
	if n == nil || n.kind != '"' {
		return ""
	}
	return n.str
}

// isTrue reports whether the node is the JSON literal true.
func (n *node) isTrue() bool {
	return n != nil && n.kind == 't'
}

// list returns the items of an array node. It is nil-safe.
func (n *node) list() []*node {
	if n == nil {
		return nil
	}
	return n.items
}

// fields returns the members of an object node. It is nil-safe.
func (n *node) fields() []member {
	if n == nil {
		return nil
	}
	return n.members
}

// stringList returns the string items of an array node.
func (n *node) stringList() []string {
	if n == nil {
		return nil
	}
	values := make([]string, 0, len(n.items))
	for _, item := range n.items {
		values = append(values, item.stringValue())
	}
	return values
}

// typeNames returns the JSON Schema "type" keyword as a list.
func (n *node) typeNames() []string {
	typeNode := n.get("type")
	switch {
	case typeNode == nil:
		return nil
	case typeNode.kind == '"':
		return []string{typeNode.str}
	default:
		return typeNode.stringList()
	}
}

// refName returns the $defs name of a "$ref" node, or of an
// "allOf: [{$ref}]" wrapper.
func (n *node) refName() string {
	if ref := n.get("$ref").stringValue(); ref != "" {
		return strings.TrimPrefix(ref, "#/$defs/")
	}
	if allOf := n.get("allOf"); allOf != nil && len(allOf.items) == 1 {
		return allOf.items[0].refName()
	}
	return ""
}

// constValue returns the "const" of a node as raw JSON text, or "".
func (n *node) constValue() string {
	constNode := n.get("const")
	if constNode == nil {
		return ""
	}
	if constNode.kind == '"' {
		return constNode.str
	}
	return constNode.raw
}
