package acp

import (
	"encoding/json/v2"
	"strings"
	"testing"
)

// BenchmarkDecodeLargePrompt decodes a prompt with a 4 MiB embedded
// resource, the size of a large file that a Client attaches.
func BenchmarkDecodeLargePrompt(b *testing.B) {
	text := strings.Repeat("x", 4<<20)
	encoded, err := Marshal(&PromptRequest{
		SessionID: "s",
		Prompt:    []ContentBlock{&EmbeddedResource{Resource: &TextResourceContents{URI: "file:///a", Text: text}}},
	})
	if err != nil {
		b.Fatal(err)
	}
	for _, mode := range []struct {
		name   string
		strict bool
	}{{"strict", true}, {"lenient", false}} {
		b.Run(mode.name, func(b *testing.B) {
			b.SetBytes(int64(len(encoded)))
			for b.Loop() {
				var request PromptRequest
				if err := json.Unmarshal(encoded, &request, decodeOptions(mode.strict)); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
