// Command acpgen generates the Go protocol types of package acp from the
// pinned ACP JSON schemas.
//
// The types come from the unstable schema (schema.unstable.json), which has
// everything that the stable schema (schema.json) has and more. A type,
// field, union variant, enum value or method that only the unstable schema
// has gets an "Unstable:" paragraph in its doc comment.
//
// It is a generator for the ACP schema, not for JSON Schema in general. It
// fails on any construct it does not know, so that a schema update cannot
// silently produce wrong code.
package main

import (
	"bufio"
	"bytes"
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintf(os.Stderr, "acpgen: %v\n", err)
		os.Exit(1)
	}
}

func run() error {
	schemaDir := flag.String("schema", "schema", "directory with schema.json, schema.unstable.json and VERSION")
	outputDir := flag.String("out", ".", "output directory")
	flag.Parse()

	version, err := readVersion(filepath.Join(*schemaDir, "VERSION"))
	if err != nil {
		return err
	}
	stableSchema, err := readSchema(filepath.Join(*schemaDir, "schema.json"))
	if err != nil {
		return err
	}
	unstableSchema, err := readSchema(filepath.Join(*schemaDir, "schema.unstable.json"))
	if err != nil {
		return err
	}
	stripUnstableNotes(unstableSchema)
	stableModel, err := buildModel(stableSchema, false)
	if err != nil {
		return fmt.Errorf("schema.json: %w", err)
	}
	protocolModel, err := buildModel(unstableSchema, true)
	if err != nil {
		return fmt.Errorf("schema.unstable.json: %w", err)
	}
	if err := markUnstable(protocolModel, stableModel); err != nil {
		return err
	}
	protocolModel.prune()
	types, err := emitTypes(protocolModel, version)
	if err != nil {
		return errors.Join(err, writeDebugOutput(types))
	}
	methods, err := emitMethods(protocolModel, version)
	if err != nil {
		return err
	}
	return errors.Join(
		writeFile(filepath.Join(*outputDir, "protocol.gen.go"), types),
		writeFile(filepath.Join(*outputDir, "methods.gen.go"), methods),
	)
}

func readSchema(path string) (*node, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	schema, err := parseNode(data)
	if err != nil {
		return nil, fmt.Errorf("parse %s: %w", path, err)
	}
	return schema, nil
}

func readVersion(path string) (string, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return "", err
	}
	scanner := bufio.NewScanner(bytes.NewReader(data))
	for scanner.Scan() {
		// A release pin has a tag line, a pin of an upstream commit a ref
		// line.
		for _, prefix := range []string{"tag: ", "ref: "} {
			if value, ok := strings.CutPrefix(scanner.Text(), prefix); ok {
				return strings.TrimSpace(value), nil
			}
		}
	}
	return "", fmt.Errorf("%s: no tag or ref line", path)
}

// writeDebugOutput writes the unformatted output of a failed run to a
// temporary file outside the repository, and prints its path.
func writeDebugOutput(data []byte) error {
	if len(data) == 0 {
		return nil
	}
	debugFile, err := os.CreateTemp("", "acpgen-protocol-*.go.broken")
	if err != nil {
		return err
	}
	_, writeErr := debugFile.Write(data)
	if err := errors.Join(writeErr, debugFile.Close()); err != nil {
		return err
	}
	fmt.Fprintf(os.Stderr, "acpgen: wrote the unformatted output to %s\n", debugFile.Name())
	return nil
}

func writeFile(path string, data []byte) error {
	existing, err := os.ReadFile(path)
	if err == nil && bytes.Equal(existing, data) {
		return nil
	}
	return os.WriteFile(path, data, 0o644)
}
