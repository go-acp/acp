package state

import (
	"encoding/base64"
	"strings"
	"testing"

	"github.com/go-acp/acp"
)

// BenchmarkTerminalOutput applies 2,000 terminal chunks of 4 KiB (8 MiB of
// output) and reads the session after each 100 chunks, as a UI does. The
// cost must grow with the output, not with its square.
func BenchmarkTerminalOutput(b *testing.B) {
	chunk := &acp.TerminalOutputChunk{TerminalID: "t", Data: base64.StdEncoding.EncodeToString([]byte(strings.Repeat("x", 4096)))}
	for b.Loop() {
		var store Store
		for index := range 2000 {
			store.Apply("s", chunk)
			if index%100 == 0 {
				_ = store.Session("s")
			}
		}
	}
}
