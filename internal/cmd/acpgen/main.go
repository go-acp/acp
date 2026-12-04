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
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintf(os.Stderr, "acpgen: %v\n", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	flags := flag.NewFlagSet(os.Args[0], flag.ExitOnError)
	schemaDir := flags.String("schema", "schema", "directory with schema.json, schema.unstable.json and VERSION")
	outputDir := flags.String("out", ".", "output directory")
	if err := flags.Parse(args); err != nil {
		return err
	}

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

		for _, prefix := range []string{"tag: ", "ref: "} {
			if value, ok := strings.CutPrefix(scanner.Text(), prefix); ok {
				return strings.TrimSpace(value), nil
			}
		}
	}
	return "", fmt.Errorf("%s: no tag or ref line", path)
}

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
