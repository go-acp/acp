package state

import (
	"encoding/base64"
	"strings"
	"testing"

	"github.com/go-acp/acp"
)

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
