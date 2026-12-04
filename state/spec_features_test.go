package state

// Edge cases of the reducer for tool calls, terminals, plans, commands and
// permission subjects, from the v2 spec pages tool-calls.mdx,
// agent-plan.mdx and slash-commands.mdx.

import (
	"bufio"
	"context"
	"encoding/base64"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"io"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-acp/acp"
	"github.com/go-acp/acp/client"
	"github.com/go-acp/acp/transport"
)

// tool-calls.mdx: "A `tool_call_content_chunk` appends its `content` item
// to the current tool-call content. A later `tool_call_update` with
// `content` replaces all content currently stored for that tool call,
// including content accumulated from earlier chunks. Later chunks append
// to that replacement content. A `tool_call_update` with `content: []` or
// `content: null` clears the tool-call content."
func TestToolCallContentChunkAndReplace(t *testing.T) {
	t.Parallel()
	var store Store
	chunk := func(text string) string {
		return `{"sessionUpdate":"tool_call_content_chunk","toolCallId":"c","content":{"type":"content","content":{"type":"text","text":"` + text + `"}}}`
	}
	steps := []struct {
		update string
		want   string
	}{
		{chunk("A"), "A"},
		// Plain text chunks join into one block.
		{chunk("B"), "AB"},
		{`{"sessionUpdate":"tool_call_update","toolCallId":"c","status":"in_progress"}`, "AB"},
		// Text from an upsert stays its own block.
		{`{"sessionUpdate":"tool_call_update","toolCallId":"c","content":[{"type":"content","content":{"type":"text","text":"C"}}]}`, "C"},
		{chunk("D"), "C,D"},
		{`{"sessionUpdate":"tool_call_update","toolCallId":"c","content":null}`, ""},
		{chunk("E"), "E"},
		{`{"sessionUpdate":"tool_call_update","toolCallId":"c","content":[]}`, ""},
		{chunk("F"), "F"},
	}
	for index, step := range steps {
		session := apply(t, &store, step.update)
		var parts []string
		for _, item := range session.ToolCalls["c"].Content {
			if block, ok := item.(*acp.ToolCallContentBlock); ok {
				if text, ok := block.Content.(*acp.TextContent); ok {
					parts = append(parts, text.Text)
				}
			}
		}
		if got := strings.Join(parts, ","); got != step.want {
			t.Fatalf("step %d: content %q, want %q", index, got, step.want)
		}
	}
}

// tool-calls.mdx: "`rawInput` and `rawOutput` follow the same patch rule,
// even though `null` is also a valid arbitrary JSON value: omission leaves
// the stored value unchanged, `null` clears it, and any non-null JSON value
// replaces it." Falsy scalars are values, and History keeps them.
func TestToolCallRawValuePatches(t *testing.T) {
	t.Parallel()
	var store Store
	session := apply(t, &store,
		`{"sessionUpdate":"tool_call_update","toolCallId":"c","rawInput":{"a":1},"rawOutput":[1,2]}`,
		`{"sessionUpdate":"tool_call_update","toolCallId":"c","status":"completed"}`,
	)
	toolCall := session.ToolCalls["c"]
	if string(toolCall.RawInput) != `{"a":1}` || string(toolCall.RawOutput) != `[1,2]` {
		t.Fatalf("omitted raw values changed: %s %s", toolCall.RawInput, toolCall.RawOutput)
	}
	session = apply(t, &store, `{"sessionUpdate":"tool_call_update","toolCallId":"c","rawInput":false,"rawOutput":""}`)
	toolCall = session.ToolCalls["c"]
	if string(toolCall.RawInput) != `false` || string(toolCall.RawOutput) != `""` {
		t.Fatalf("falsy scalars must replace: %s %s", toolCall.RawInput, toolCall.RawOutput)
	}
	var rebuilt Store
	for _, update := range session.History() {
		encoded, err := acp.Marshal(update)
		if err != nil {
			t.Fatal(err)
		}
		rebuilt.Apply(sessionID, decode(t, string(encoded)))
	}
	replayed := rebuilt.Session(sessionID).ToolCalls["c"]
	if string(replayed.RawInput) != `false` || string(replayed.RawOutput) != `""` {
		t.Fatalf("History lost falsy raw values: %s %s", replayed.RawInput, replayed.RawOutput)
	}
	session = apply(t, &store, `{"sessionUpdate":"tool_call_update","toolCallId":"c","rawInput":null}`)
	toolCall = session.ToolCalls["c"]
	if toolCall.RawInput != nil || string(toolCall.RawOutput) != `""` {
		t.Fatalf("null clears only rawInput: %s %s", toolCall.RawInput, toolCall.RawOutput)
	}
}

// tool-calls.mdx: "`content` and `locations` are replaced as whole arrays.
// Send `[]` or `null` to clear them."
func TestToolCallLocationsReplace(t *testing.T) {
	t.Parallel()
	var store Store
	session := apply(t, &store,
		`{"sessionUpdate":"tool_call_update","toolCallId":"c","locations":[{"path":"/a","line":3},{"path":"/b"}]}`,
		`{"sessionUpdate":"tool_call_update","toolCallId":"c","locations":[{"path":"/c"}]}`,
	)
	locations := session.ToolCalls["c"].Locations
	if len(locations) != 1 || locations[0].Path != "/c" || locations[0].Line != nil {
		t.Fatalf("locations are replaced whole: %+v", locations)
	}
	session = apply(t, &store, `{"sessionUpdate":"tool_call_update","toolCallId":"c","title":"x"}`)
	if len(session.ToolCalls["c"].Locations) != 1 {
		t.Fatal("omitted locations changed")
	}
	session = apply(t, &store, `{"sessionUpdate":"tool_call_update","toolCallId":"c","locations":[]}`)
	if len(session.ToolCalls["c"].Locations) != 0 {
		t.Fatal("[] must clear locations")
	}
}

// tool-calls.mdx: "A `tool_call_content_chunk`'s `_meta`, when present, is
// chunk-scoped." and for terminal_output_chunk: "Optional nullable `_meta`
// is chunk-scoped."
func TestChunkMetaIsChunkScoped(t *testing.T) {
	t.Parallel()
	var store Store
	session := apply(t, &store,
		`{"sessionUpdate":"tool_call_update","toolCallId":"c","_meta":{"keep":1}}`,
		`{"sessionUpdate":"tool_call_content_chunk","toolCallId":"c","content":{"type":"content","content":{"type":"text","text":"x"}},"_meta":{"keep":null,"chunk":2}}`,
		`{"sessionUpdate":"terminal_output_chunk","terminalId":"t","data":"YQ==","_meta":{"chunk":3}}`,
	)
	if meta := session.ToolCalls["c"].Meta; len(meta) != 1 || string(meta["keep"]) != "1" {
		t.Fatalf("a chunk's _meta patched the tool call: %v", meta)
	}
	if meta := session.Terminals["t"].Meta; meta != nil {
		t.Fatalf("a chunk's _meta patched the terminal: %v", meta)
	}
}

// tool-calls.mdx, terminals: a first-seen chunk "creates the terminal with
// unknown fields and empty output, then appends to it"; "omission leaves the
// previous value unchanged, `null` clears it, and a concrete value replaces
// it"; Clients "decode each chunk separately and append the decoded bytes";
// "Clients still append output that arrives after" a concrete exitStatus.
func TestTerminalPatchSemantics(t *testing.T) {
	t.Parallel()
	var store Store
	encode := base64.StdEncoding.EncodeToString
	euro := []byte("€") // three bytes, split across two chunks
	session := apply(t, &store,
		`{"sessionUpdate":"terminal_output_chunk","terminalId":"t","data":"`+encode(euro[:1])+`"}`,
		`{"sessionUpdate":"terminal_output_chunk","terminalId":"t","data":"`+encode(euro[1:])+`"}`,
	)
	terminal := session.Terminals["t"]
	if terminal.Command != "" || terminal.Cwd != "" || terminal.ExitStatus != nil || string(terminal.Output) != "€" {
		t.Fatalf("first-seen terminal: %+v", terminal)
	}
	session = apply(t, &store,
		`{"sessionUpdate":"terminal_update","terminalId":"t","command":"make","cwd":"/w","size":{"cols":80,"rows":24},"capabilities":{"cancel":{}}}`,
		`{"sessionUpdate":"terminal_update","terminalId":"t","exitStatus":{"signal":"SIGTERM"},"capabilities":null}`,
		`{"sessionUpdate":"terminal_output_chunk","terminalId":"t","data":"`+encode([]byte("late"))+`"}`,
	)
	terminal = session.Terminals["t"]
	if terminal.Command != "make" || terminal.Cwd != "/w" || terminal.Size == nil || terminal.Size.Cols != 80 {
		t.Fatalf("omitted fields changed: %+v", terminal)
	}
	if terminal.ExitStatus == nil || terminal.ExitStatus.Signal != "SIGTERM" || terminal.Capabilities != nil {
		t.Fatalf("exit status or capabilities: %+v", terminal)
	}
	if string(terminal.Output) != "€late" {
		t.Fatalf("output after exit must be appended: %q", terminal.Output)
	}
	session = apply(t, &store, `{"sessionUpdate":"terminal_update","terminalId":"t","command":null,"size":null,"output":{"data":""}}`)
	terminal = session.Terminals["t"]
	if terminal.Command != "" || terminal.Size != nil || len(terminal.Output) != 0 || terminal.Cwd != "/w" {
		t.Fatalf("null clears, an empty snapshot replaces: %+v", terminal)
	}
	session = apply(t, &store, `{"sessionUpdate":"terminal_update","terminalId":"t","exitStatus":null}`)
	if session.Terminals["t"].ExitStatus != nil {
		t.Fatal("exitStatus null must clear it")
	}
}

// agent-plan.mdx: "Each `plan_update` replaces the whole plan with that
// `planId`", "An empty `entries` array empties the plan.", "Clients **MUST**
// ignore `plan_removed` for a `planId` they don't know."
func TestPlanReplaceAndRemove(t *testing.T) {
	t.Parallel()
	var store Store
	session := apply(t, &store,
		`{"sessionUpdate":"plan_update","plan":{"type":"items","planId":"p","entries":[{"content":"a","priority":"high","status":"pending"},{"content":"b","priority":"_custom","status":"_custom"}]}}`,
		`{"sessionUpdate":"plan_update","plan":{"type":"markdown","planId":"q","content":"# Q","path":"/w/PLAN.md"}}`,
		`{"sessionUpdate":"plan_update","plan":{"type":"items","planId":"p","entries":[{"content":"b","priority":"low","status":"completed"}]}}`,
	)
	items, ok := session.Plans["p"].(*acp.PlanItems)
	if !ok || len(items.Entries) != 1 || items.Entries[0].Content != "b" {
		t.Fatalf("a plan_update must replace the entries: %+v", session.Plans["p"])
	}
	session = apply(t, &store, `{"sessionUpdate":"plan_update","plan":{"type":"items","planId":"p","entries":[]}}`)
	items, ok = session.Plans["p"].(*acp.PlanItems)
	if !ok || len(items.Entries) != 0 {
		t.Fatalf("an empty entries list empties the plan but keeps it: %+v", session.Plans["p"])
	}
	before := len(session.Timeline)
	session = apply(t, &store, `{"sessionUpdate":"plan_removed","planId":"never"}`)
	if len(session.Timeline) != before || len(session.Plans) != 2 {
		t.Fatal("plan_removed for an unknown planId must be ignored")
	}
	session = apply(t, &store,
		`{"sessionUpdate":"plan_removed","planId":"p"}`,
		`{"sessionUpdate":"plan_update","plan":{"type":"items","planId":"p","entries":[]}}`,
	)
	last := session.Timeline[len(session.Timeline)-1]
	if last != (EntityRef{Kind: KindPlan, ID: "p"}) || len(session.Plans) != 2 {
		t.Fatalf("a plan reported again after removal is a new entity at the end: %v", session.Timeline)
	}
}

// slash-commands.mdx: "The notification's `availableCommands` array is the
// complete replacement list, not a delta. An empty array clears all
// advertised commands." and "Clients that don't understand a command type
// **SHOULD** preserve it when storing".
func TestAvailableCommandsReplaceAndPreserveUnknown(t *testing.T) {
	t.Parallel()
	var store Store
	session := apply(t, &store,
		`{"sessionUpdate":"available_commands_update","availableCommands":[{"type":"command","name":"web","description":"d","input":{"type":"_com.example/picker","choices":[1]}},{"type":"_com.example/macro","name":"m","description":"d","steps":3}]}`,
	)
	if len(session.AvailableCommands) != 2 {
		t.Fatalf("commands %+v", session.AvailableCommands)
	}
	command, ok := session.AvailableCommands[0].(*acp.Command)
	if !ok {
		t.Fatalf("first command %T", session.AvailableCommands[0])
	}
	if input, ok := command.Input.(*acp.OtherAvailableCommandInput); !ok || !strings.Contains(string(input.Raw), `"choices":[1]`) {
		t.Fatalf("an unknown input type must be preserved: %#v", command.Input)
	}
	if other, ok := session.AvailableCommands[1].(*acp.OtherAvailableCommand); !ok || !strings.Contains(string(other.Raw), `"steps":3`) {
		t.Fatalf("an unknown command type must be preserved: %#v", session.AvailableCommands[1])
	}
	session = apply(t, &store, `{"sessionUpdate":"available_commands_update","availableCommands":[{"type":"command","name":"test","description":"d"}]}`)
	if len(session.AvailableCommands) != 1 {
		t.Fatal("a notification replaces the list, it is not a delta")
	}
	session = apply(t, &store, `{"sessionUpdate":"available_commands_update","availableCommands":[]}`)
	if len(session.AvailableCommands) != 0 {
		t.Fatal("[] clears the commands")
	}
}

// Regression (spec review 2026-12-02). Before the fix: the Store keeps the caller's slices for available_commands_update and
// config_option_update, so a later change by the caller (for example a
// client.Handler that sees the same notification after the observer) changes
// the stored state. applySetup copies the lists of setup responses for this
// reason ("Copies: the caller of the request gets the same lists."), but
// apply does not.
//
// slash-commands.mdx: "The notification's `availableCommands` array is the
// complete replacement list" -- the stored list must be the list received,
// not a view of a buffer someone else owns.
func TestListUpdatesAreNotAliased(t *testing.T) {
	t.Parallel()
	var store Store
	commands := []acp.AvailableCommand{&acp.Command{Name: "web", Description: "d"}}
	options := []acp.SessionConfigOption{acp.BooleanConfigOption("brave", "Brave", true)}
	store.Apply(sessionID, &acp.AvailableCommandsUpdate{AvailableCommands: commands})
	store.Apply(sessionID, &acp.ConfigOptionUpdate{ConfigOptions: options})
	// The caller reuses its buffers.
	commands[0] = &acp.Command{Name: "changed", Description: "d"}
	options[0] = acp.BooleanConfigOption("changed", "Changed", false)
	session := store.Session(sessionID)
	if command := session.AvailableCommands[0].(*acp.Command); command.Name != "web" {
		t.Errorf("stored command changed with the caller's slice: %q", command.Name)
	}
	if session.ConfigOptions[0].ConfigID != "brave" {
		t.Errorf("stored config option changed with the caller's slice: %q", session.ConfigOptions[0].ConfigID)
	}
}

// TestEntityUpdatesAreNotAliased: the Store copies the slices, maps and
// bytes of plan, compaction and tool call updates, so that a caller that
// reuses its buffers does not change the stored state.
func TestEntityUpdatesAreNotAliased(t *testing.T) {
	t.Parallel()
	var store Store
	plan := &acp.PlanItems{
		PlanID:  "p",
		Entries: []acp.PlanEntry{{Content: "step", Meta: acp.Meta{"k": jsontext.Value(`1`)}}},
		Meta:    acp.Meta{"k": jsontext.Value(`1`)},
	}
	summary := []acp.ContentBlock{&acp.TextContent{Text: "summary"}}
	rawInput := jsontext.Value(`{"a":1}`)
	meta := acp.Meta{"k": jsontext.Value(`1`)}
	store.Apply(sessionID, &acp.PlanUpdate{Plan: plan})
	store.Apply(sessionID, &acp.CompactionUpdate{CompactionID: "c", Summary: acp.PatchValue(summary)})
	store.Apply(sessionID, &acp.ToolCallUpdate{ToolCallID: "t", RawInput: acp.PatchValue(rawInput), Meta: acp.PatchValue(meta)})
	// The caller reuses its buffers.
	plan.Entries[0].Content = "changed"
	plan.Entries[0].Meta["k"] = jsontext.Value(`2`)
	plan.Meta["k"] = jsontext.Value(`2`)
	summary[0] = &acp.TextContent{Text: "changed"}
	copy(rawInput, `{"b":2}`)
	copy(meta["k"], `2`)
	session := store.Session(sessionID)
	storedPlan := session.Plans["p"].(*acp.PlanItems)
	if storedPlan.Entries[0].Content != "step" || string(storedPlan.Entries[0].Meta["k"]) != "1" || string(storedPlan.Meta["k"]) != "1" {
		t.Errorf("stored plan changed with the caller's update: %+v", storedPlan)
	}
	if got := texts(session.Compactions["c"].Summary); got != "summary" {
		t.Errorf("stored compaction summary changed with the caller's slice: %q", got)
	}
	toolCall := session.ToolCalls["t"]
	if string(toolCall.RawInput) != `{"a":1}` {
		t.Errorf("stored raw input changed with the caller's bytes: %s", toolCall.RawInput)
	}
	if string(toolCall.Meta["k"]) != "1" {
		t.Errorf("stored metadata changed with the caller's bytes: %s", toolCall.Meta["k"])
	}
}

// tool-calls.mdx: for `type: "command"`, "The IDs only associate the
// permission with displayed state". Only a `tool_call` subject is applied
// like a tool_call_update; other subjects create no tool call.
func TestNonToolCallSubjectsCreateNoToolCall(t *testing.T) {
	t.Parallel()
	var store Store
	store.ObserveRequest(acp.MethodSessionRequestPermission, &acp.RequestPermissionRequest{
		SessionID: sessionID,
		Title:     "Run?",
		Subject:   &acp.CommandPermissionSubject{Command: "make", Cwd: "/w", ToolCallID: "c", TerminalID: "t"},
		Options:   []acp.PermissionOption{{OptionID: "a", Name: "Allow", Kind: acp.PermissionOptionKindAllowOnce}},
	})
	store.ObserveRequest(acp.MethodSessionRequestPermission, &acp.RequestPermissionRequest{
		SessionID: sessionID,
		Title:     "Custom?",
		Subject:   &acp.OtherRequestPermissionSubject{Type: "_com.example/x", Raw: jsontext.Value(`{"type":"_com.example/x","toolCall":{"toolCallId":"d"}}`)},
		Options:   []acp.PermissionOption{{OptionID: "a", Name: "Allow", Kind: acp.PermissionOptionKindAllowOnce}},
	})
	session := store.Session(sessionID)
	if session != nil && (len(session.ToolCalls) != 0 || len(session.Terminals) != 0) {
		t.Fatalf("non tool_call subjects created entities: %v", session.Timeline)
	}
}

// tool-calls.mdx: "Custom or future status values can be used" and
// "Custom tool kinds **MUST** begin with `_`." The Store keeps them, and
// History replays them unchanged.
func TestToolCallUnknownStatusAndKindPreserved(t *testing.T) {
	t.Parallel()
	var store Store
	session := apply(t, &store,
		`{"sessionUpdate":"tool_call_update","toolCallId":"c","kind":"_com.example/deploy","status":"_com.example/queued","content":[{"type":"_com.example/chart","series":[1]}]}`,
	)
	toolCall := session.ToolCalls["c"]
	if toolCall.Kind != "_com.example/deploy" || toolCall.Status != "_com.example/queued" {
		t.Fatalf("custom kind or status lost: %+v", toolCall)
	}
	var rebuilt Store
	for _, update := range session.History() {
		encoded, err := acp.Marshal(update)
		if err != nil {
			t.Fatal(err)
		}
		rebuilt.Apply(sessionID, decode(t, string(encoded)))
	}
	replayed := rebuilt.Session(sessionID).ToolCalls["c"]
	other, ok := replayed.Content[0].(*acp.OtherToolCallContent)
	if replayed.Status != "_com.example/queued" || !ok || !strings.Contains(string(other.Raw), `"series":[1]`) {
		t.Fatalf("History lost custom values: %+v", replayed)
	}
}

// rawAgentLines drives a client.Conn with raw lines from the Agent side.
type rawAgentLines struct {
	t       *testing.T
	writer  io.Writer
	scanner *bufio.Scanner
}

func (r *rawAgentLines) send(line string) {
	r.t.Helper()
	if _, err := io.WriteString(r.writer, line+"\n"); err != nil {
		r.t.Fatal(err)
	}
}

func (r *rawAgentLines) receive() string {
	r.t.Helper()
	lines := make(chan string, 1)
	go func() {
		if r.scanner.Scan() {
			lines <- r.scanner.Text()
		}
		close(lines)
	}()
	select {
	case line, ok := <-lines:
		if !ok {
			r.t.Fatalf("no message: %v", r.scanner.Err())
		}
		return line
	case <-time.After(10 * time.Second):
		r.t.Fatal("timed out")
		return ""
	}
}

// newRawAgentStore connects a client.Conn with a Store observer to raw
// lines, and completes initialize.
func newRawAgentStore(t *testing.T, handler client.Handler) (*Store, *rawAgentLines) {
	t.Helper()
	clientReader, agentWriter := io.Pipe()
	agentReader, clientWriter := io.Pipe()
	store := new(Store)
	client := client.New(transport.NewStream(&rawPipe{Reader: clientReader, Writer: clientWriter, closers: []io.Closer{clientReader, clientWriter}}, nil),
		handler, &client.Options{Observer: store, StrictDecoding: true})
	scanner := bufio.NewScanner(agentReader)
	scanner.Buffer(nil, 1<<20)
	raw := &rawAgentLines{t: t, writer: agentWriter, scanner: scanner}
	t.Cleanup(func() {
		_ = client.Close()
		_ = agentReader.Close()
		_ = agentWriter.Close()
	})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	initialized := make(chan error, 1)
	go func() {
		_, err := client.Initialize(ctx, &acp.InitializeRequest{Info: acp.Implementation{Name: "c", Version: "1"}})
		initialized <- err
	}()
	var request struct {
		ID jsontext.Value `json:"id"`
	}
	if err := json.Unmarshal([]byte(raw.receive()), &request); err != nil {
		t.Fatal(err)
	}
	raw.send(`{"jsonrpc":"2.0","id":` + string(request.ID) + `,"result":{"protocolVersion":2,"info":{"name":"a","version":"1"},"capabilities":{"session":{}}}}`)
	if err := <-initialized; err != nil {
		t.Fatal(err)
	}
	return store, raw
}

type rawPipe struct {
	io.Reader
	io.Writer
	closers []io.Closer
}

func (p *rawPipe) Close() error {
	var errs []error
	for _, closer := range p.closers {
		errs = append(errs, closer.Close())
	}
	return errors.Join(errs...)
}

// peekingHandler records the Store's tool call when a permission request
// reaches the handler.
type peekingHandler struct {
	store *Store
	mutex sync.Mutex
	// seen are the Store's tool calls when each request reached the
	// handler, in order.
	seen []ToolCall
}

func (*peekingHandler) SessionUpdate(context.Context, *acp.UpdateSessionNotification) {}

func (h *peekingHandler) RequestPermission(_ context.Context, request *acp.RequestPermissionRequest) (*acp.RequestPermissionResponse, error) {
	subject := request.Subject.(*acp.ToolCallPermissionSubject)
	session := h.store.Session(request.SessionID)
	h.mutex.Lock()
	defer h.mutex.Unlock()
	var toolCall ToolCall
	if stored := session.ToolCalls[subject.ToolCall.ToolCallID]; stored != nil {
		toolCall = *stored
	}
	h.seen = append(h.seen, toolCall)
	return &acp.RequestPermissionResponse{Outcome: &acp.SelectedPermissionOutcome{OptionID: "a"}}, nil
}

// tool-calls.mdx: "Clients apply a `tool_call` subject's `toolCall` to their
// stored tool call exactly like a `tool_call_update` notification, in the
// order it was received relative to `session/update` notifications and
// before showing the prompt. A first-seen `toolCallId` creates the tool
// call." This checks it end to end: the Store holds the merged tool call
// when the handler runs, and a later update applies after it.
func TestPermissionSubjectAppliedInReceiveOrder(t *testing.T) {
	t.Parallel()
	handler := new(peekingHandler)
	store, raw := newRawAgentStore(t, handler)
	handler.store = store
	raw.send(`{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"s1","update":{"sessionUpdate":"tool_call_update","toolCallId":"c","title":"Run","status":"in_progress","content":[{"type":"content","content":{"type":"text","text":"x"}}]}}}`)
	raw.send(`{"jsonrpc":"2.0","id":"p1","method":"session/request_permission","params":{"sessionId":"s1","title":"Allow?","subject":{"type":"tool_call","toolCall":{"toolCallId":"c","title":"Run tests?","rawInput":{"cmd":"go test"}}},"options":[{"optionId":"a","name":"Allow","kind":"allow_once"}]}}`)
	if got := raw.receive(); !strings.Contains(got, `"optionId":"a"`) {
		t.Fatalf("response %s", got)
	}
	raw.send(`{"jsonrpc":"2.0","id":"p2","method":"session/request_permission","params":{"sessionId":"s1","title":"Allow?","subject":{"type":"tool_call","toolCall":{"toolCallId":"new"}},"options":[{"optionId":"a","name":"Allow","kind":"allow_once"}]}}`)
	raw.receive()
	raw.send(`{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"s1","update":{"sessionUpdate":"tool_call_update","toolCallId":"c","status":"completed"}}}`)
	// A request after the update: its answer comes after the update was
	// applied, because both pass the ordered stage in order.
	raw.send(`{"jsonrpc":"2.0","id":"p3","method":"session/request_permission","params":{"sessionId":"s1","title":"Allow?","subject":{"type":"tool_call","toolCall":{"toolCallId":"c"}},"options":[{"optionId":"a","name":"Allow","kind":"allow_once"}]}}`)
	raw.receive()
	handler.mutex.Lock()
	defer handler.mutex.Unlock()
	if len(handler.seen) != 3 {
		t.Fatalf("handler saw %d requests", len(handler.seen))
	}
	merged := handler.seen[0]
	if merged.Title != "Run tests?" || string(merged.RawInput) != `{"cmd":"go test"}` || len(merged.Content) != 1 || merged.Status != acp.ToolCallStatusInProgress {
		t.Fatalf("the subject must be applied as a patch before the handler runs: %+v", merged)
	}
	if created := handler.seen[1]; created.ID != "new" || created.Status != acp.ToolCallStatusPending || created.Kind != acp.ToolKindOther {
		t.Fatalf("a first-seen toolCallId must create the tool call before the handler runs: %+v", created)
	}
	if later := handler.seen[2]; later.Status != acp.ToolCallStatusCompleted || later.Title != "Run tests?" {
		t.Fatalf("a later update must apply after the subject: %+v", later)
	}
	session := store.Session("s1")
	if len(session.Timeline) != 2 || session.Timeline[1] != (EntityRef{Kind: KindToolCall, ID: "new"}) {
		t.Fatalf("timeline %v", session.Timeline)
	}
}
