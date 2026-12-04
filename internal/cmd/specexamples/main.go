// Command specexamples extracts the JSON-RPC examples from the ACP v2 spec
// pages into a test fixture.
//
// It reads the ```json blocks of docs/protocol/v2/*.mdx (the stable pages,
// not draft/), keeps the ones that are JSON-RPC messages, and finds the
// method of each response from the request with the same ID earlier in the
// same page. The output is testdata/spec_examples.json.
package main

import (
	"bytes"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
)

type example struct {
	Page    string         `json:"page"`
	Index   int            `json:"index"`
	Method  string         `json:"method"`
	Kind    string         `json:"kind"`
	Message jsontext.Value `json:"message"`
}

var jsonBlock = regexp.MustCompile("(?s)```json[^\\n]*\\n(.*?)```")

func main() {
	if err := run(); err != nil {
		fmt.Fprintf(os.Stderr, "specexamples: %v\n", err)
		os.Exit(1)
	}
}

func run() error {
	docsDir := flag.String("docs", "", "path to docs/protocol/v2 of the spec repository")
	outputPath := flag.String("out", "testdata/spec_examples.json", "output file")
	flag.Parse()
	if *docsDir == "" {
		return fmt.Errorf("-docs is required")
	}
	pages, err := filepath.Glob(filepath.Join(*docsDir, "*.mdx"))
	if err != nil {
		return err
	}
	sort.Strings(pages)
	var examples []example
	for _, page := range pages {
		pageExamples, err := extract(page)
		if err != nil {
			return fmt.Errorf("%s: %w", page, err)
		}
		examples = append(examples, pageExamples...)
	}
	output, err := json.Marshal(examples, jsontext.Multiline(true), jsontext.WithIndent("  "))
	if err != nil {
		return err
	}
	return os.WriteFile(*outputPath, append(output, '\n'), 0o644)
}

type envelope struct {
	JSONRPC string         `json:"jsonrpc"`
	ID      jsontext.Value `json:"id"`
	Method  string         `json:"method"`
	Params  jsontext.Value `json:"params"`
	Result  jsontext.Value `json:"result"`
	Error   jsontext.Value `json:"error"`
}

func extract(page string) ([]example, error) {
	data, err := os.ReadFile(page)
	if err != nil {
		return nil, err
	}
	name := filepath.Base(page)
	methodByID := map[string]string{}
	var examples []example
	for index, match := range jsonBlock.FindAllSubmatch(data, -1) {
		block := bytes.TrimSpace(dedent(match[1]))
		var message envelope
		if err := json.Unmarshal(block, &message); err != nil {
			continue
		}
		if message.JSONRPC != "2.0" {
			// A bare session update, shown without its notification.
			var update struct {
				SessionUpdate string `json:"sessionUpdate"`
			}
			if json.Unmarshal(block, &update) == nil && update.SessionUpdate != "" {
				examples = append(examples, example{Page: name, Index: index, Kind: "update", Message: jsontext.Value(block)})
			}
			continue
		}
		current := example{Page: name, Index: index, Message: jsontext.Value(block)}
		switch {
		case message.Method != "" && len(message.ID) > 0:
			current.Kind, current.Method = "request", message.Method
			methodByID[string(message.ID)] = message.Method
		case message.Method != "":
			current.Kind, current.Method = "notification", message.Method
		case len(message.Result) > 0:
			current.Kind, current.Method = "result", methodByID[string(message.ID)]
			if current.Method == "" {
				current.Method = guessResultMethod(message.Result)
			}
		case len(message.Error) > 0:
			current.Kind, current.Method = "error", methodByID[string(message.ID)]
		}
		examples = append(examples, current)
	}
	return examples, nil
}

// guessResultMethod finds the method of a result whose request is on
// another page, from members that only one result type has.
func guessResultMethod(result jsontext.Value) string {
	var members map[string]jsontext.Value
	if json.Unmarshal(result, &members) != nil {
		return ""
	}
	switch {
	case members["protocolVersion"] != nil:
		return "initialize"
	case members["sessionId"] != nil:
		return "session/new"
	}
	return ""
}

// dedent removes the common leading whitespace of the lines of an indented
// code block in MDX.
func dedent(block []byte) []byte {
	lines := strings.Split(string(block), "\n")
	prefix := -1
	for _, line := range lines {
		if strings.TrimSpace(line) == "" {
			continue
		}
		indent := len(line) - len(strings.TrimLeft(line, " \t"))
		if prefix < 0 || indent < prefix {
			prefix = indent
		}
	}
	for index, line := range lines {
		if len(line) >= prefix && prefix > 0 {
			lines[index] = line[prefix:]
		}
	}
	return []byte(strings.Join(lines, "\n"))
}
