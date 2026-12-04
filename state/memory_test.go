package state

import (
	"encoding/base64"
	"runtime"
	"strings"
	"testing"

	"github.com/go-acp/acp"
)

// Plain text chunks join into one block. A block with annotations or
// metadata, or another kind of block, stays its own block and starts a new
// text after it. content.mdx: adjacent text blocks read as one text.
func TestTextChunksJoin(t *testing.T) {
	t.Parallel()
	var store Store
	session := apply(t, &store,
		`{"sessionUpdate":"agent_message_chunk","messageId":"m","content":{"type":"text","text":"a"}}`,
		`{"sessionUpdate":"agent_message_chunk","messageId":"m","content":{"type":"text","text":"b"}}`,
		`{"sessionUpdate":"agent_message_chunk","messageId":"m","content":{"type":"text","text":"c","annotations":{"priority":1}}}`,
		`{"sessionUpdate":"agent_message_chunk","messageId":"m","content":{"type":"text","text":"d"}}`,
		`{"sessionUpdate":"agent_message_chunk","messageId":"m","content":{"type":"text","text":"e","_meta":{"k":1}}}`,
		`{"sessionUpdate":"agent_message_chunk","messageId":"m","content":{"type":"text","text":"f"}}`,
		`{"sessionUpdate":"agent_message_chunk","messageId":"m","content":{"type":"text","text":"g"}}`,
		`{"sessionUpdate":"agent_thought_chunk","messageId":"m","content":{"type":"text","text":"x"}}`,
		`{"sessionUpdate":"agent_thought_chunk","messageId":"m","content":{"type":"text","text":"y"}}`,
		`{"sessionUpdate":"compaction_summary_chunk","compactionId":"k","content":{"type":"text","text":"s1"}}`,
		`{"sessionUpdate":"compaction_summary_chunk","compactionId":"k","content":{"type":"text","text":"s2"}}`,
	)
	if got := texts(session.AgentMessages["m"].Content); got != "ab,c,d,e,fg" {
		t.Errorf("message %q", got)
	}
	if got := texts(session.AgentThoughts["m"].Content); got != "xy" {
		t.Errorf("thought %q", got)
	}
	if got := texts(session.Compactions["k"].Summary); got != "s1s2" {
		t.Errorf("summary %q", got)
	}
}

// Regression: the Store kept the caller's block, so an Agent that reused
// one block for each chunk changed what the Store recorded.
func TestChunkBlockIsCopied(t *testing.T) {
	t.Parallel()
	var store Store
	block := acp.Text("first")
	store.Apply("s", &acp.AgentMessageChunk{MessageID: "m", Content: block})
	block.Text = "second"
	store.Apply("s", &acp.AgentMessageChunk{MessageID: "m", Content: block})
	block.Text = "changed"
	if got := texts(store.Session("s").AgentMessages["m"].Content); got != "firstsecond" {
		t.Errorf("message %q, want firstsecond", got)
	}
}

// A streamed message keeps about the size of its text, not one block per
// chunk. Before the join, 250,000 chunks of 4 bytes kept about 13 MiB.
func TestMessageChunkMemory(t *testing.T) {
	if testing.Short() {
		t.Skip("measures the heap")
	}
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	var store Store
	for range 250_000 {
		store.Apply("s", &acp.AgentMessageChunk{MessageID: "m", Content: acp.Text(strings.Clone("abcd"))})
	}
	runtime.GC()
	runtime.ReadMemStats(&after)
	kept := int64(after.HeapAlloc) - int64(before.HeapAlloc)
	if text := texts(store.Session("s").AgentMessages["m"].Content); len(text) != 1_000_000 {
		t.Fatalf("text length %d", len(text))
	}
	runtime.KeepAlive(&store)
	// The buffer of a growing text keeps at most about twice the text.
	if kept > 4<<20 {
		t.Errorf("the Store keeps %d bytes for 1 MB of text", kept)
	}
}

func TestMaxTerminalOutput(t *testing.T) {
	t.Parallel()
	store := Store{MaxTerminalOutput: 8}
	encode := func(text string) string { return base64.StdEncoding.EncodeToString([]byte(text)) }
	store.Apply("s", &acp.TerminalOutputChunk{TerminalID: "t", Data: encode("0123456")})
	before := store.Session("s")
	store.Apply("s", &acp.TerminalOutputChunk{TerminalID: "t", Data: encode("789abcdefghij")})
	terminal := store.Session("s").Terminals["t"]
	if string(terminal.Output) != "cdefghij" || terminal.DroppedOutput != 12 {
		t.Errorf("output %q, dropped %d; want cdefghij, 12", terminal.Output, terminal.DroppedOutput)
	}
	if got := string(before.Terminals["t"].Output); got != "0123456" {
		t.Errorf("the copy changed to %q", got)
	}
	// An output snapshot is bounded too, and restarts the count.
	store.Apply("s", &acp.TerminalUpdate{TerminalID: "t", Output: acp.PatchValue(acp.TerminalOutput{Data: encode("ABCDEFGHIJ")})})
	terminal = store.Session("s").Terminals["t"]
	if string(terminal.Output) != "CDEFGHIJ" || terminal.DroppedOutput != 2 {
		t.Errorf("output %q, dropped %d; want CDEFGHIJ, 2", terminal.Output, terminal.DroppedOutput)
	}
	// A replay sends at most the bound.
	for _, update := range store.History("s") {
		if update, ok := update.(*acp.TerminalUpdate); ok {
			if output, ok := update.Output.Get(); ok && output.Data != encode("CDEFGHIJ") {
				t.Errorf("history output %q", output.Data)
			}
		}
	}
	store.Apply("s", &acp.TerminalUpdate{TerminalID: "t", Output: acp.PatchNull[acp.TerminalOutput]()})
	if terminal := store.Session("s").Terminals["t"]; terminal.Output != nil || terminal.DroppedOutput != 0 {
		t.Errorf("after null: output %q, dropped %d", terminal.Output, terminal.DroppedOutput)
	}
}

// BenchmarkMessageChunks streams 100,000 text chunks into one message. The
// cost must grow with the text, not with its square.
func BenchmarkMessageChunks(b *testing.B) {
	for b.Loop() {
		var store Store
		for range 100_000 {
			store.Apply("s", &acp.AgentMessageChunk{MessageID: "m", Content: acp.Text("abcd")})
		}
	}
}

func TestMaxNotices(t *testing.T) {
	t.Parallel()
	titles := func(session *Session) string {
		var names []string
		for _, notice := range session.Notices {
			names = append(names, notice.Title)
		}
		return strings.Join(names, ",")
	}
	bounded := Store{MaxNotices: 2}
	for _, title := range []string{"a", "b"} {
		bounded.Apply("s", &acp.Notice{Title: title})
	}
	before := bounded.Session("s")
	for _, title := range []string{"c", "d", "e"} {
		bounded.Apply("s", &acp.Notice{Title: title})
	}
	if got := titles(bounded.Session("s")); got != "d,e" {
		t.Errorf("notices %q, want d,e", got)
	}
	if got := titles(before); got != "a,b" {
		t.Errorf("the copy changed to %q", got)
	}
	discarded := Store{MaxNotices: -1}
	discarded.Apply("s", &acp.Notice{Title: "a"})
	if got := discarded.Session("s").Notices; got != nil {
		t.Errorf("notices %v, want none", got)
	}
	var unbounded Store
	for range 3 {
		unbounded.Apply("s", &acp.Notice{Title: "a"})
	}
	if got := len(unbounded.Session("s").Notices); got != 3 {
		t.Errorf("%d notices, want 3", got)
	}
}

func TestCurrent(t *testing.T) {
	t.Parallel()
	var store Store
	if got := store.Current("s"); got != nil {
		t.Errorf("unknown session: %v", got)
	}
	store.Apply("s", &acp.SessionInfoUpdate{Title: acp.PatchValue("t"), Meta: acp.PatchValue(acp.Meta{"k": []byte(`1`)})})
	current := store.Current("s")
	if len(current) != 2 {
		t.Fatalf("got %d updates, want a meta reset and the info", len(current))
	}
	if reset, ok := current[0].(*acp.SessionInfoUpdate); !ok || !reset.Meta.IsNull() || reset.Title.IsSet() || reset.Title.IsNull() {
		t.Errorf("first update %+v, want only a meta reset", current[0])
	}
	info, ok := current[1].(*acp.SessionInfoUpdate)
	if title, _ := info.Title.Get(); !ok || title != "t" || !info.UpdatedAt.IsNull() {
		t.Errorf("info %+v, want title t and a null update time", current[1])
	}
}
