package state

import (
	"context"
	"encoding/base64"
	"encoding/json/v2"
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/go-acp/acp"
	"github.com/go-acp/acp/client"
)

const sessionID acp.SessionID = "s1"

func decode(t *testing.T, update string) acp.SessionUpdate {
	t.Helper()
	var decoded acp.SessionUpdate
	if err := acp.Unmarshal([]byte(update), &decoded); err != nil {
		t.Fatalf("decode %s: %v", update, err)
	}
	return decoded
}

// apply applies updates written as JSON and returns the session.
func apply(t *testing.T, store *Store, updates ...string) *Session {
	t.Helper()
	for _, update := range updates {
		store.Apply(sessionID, decode(t, update))
	}
	return store.Session(sessionID)
}

func texts(blocks []acp.ContentBlock) string {
	var parts []string
	for _, block := range blocks {
		if text, ok := block.(*acp.TextContent); ok {
			parts = append(parts, text.Text)
		}
	}
	return strings.Join(parts, ",")
}

// TestMessageContentRules follows the example in the prompt lifecycle
// page: [A] then chunk B is [A, B]; a later update [C] replaces it; chunks
// append to [C].
func TestMessageContentRules(t *testing.T) {
	t.Parallel()
	var store Store
	steps := []struct {
		update string
		want   string
	}{
		{`{"sessionUpdate":"agent_message","messageId":"m","content":[{"type":"text","text":"A"}]}`, "A"},
		{`{"sessionUpdate":"agent_message_chunk","messageId":"m","content":{"type":"text","text":"B"}}`, "A,B"},
		{`{"sessionUpdate":"agent_message","messageId":"m"}`, "A,B"},
		{`{"sessionUpdate":"agent_message","messageId":"m","content":[{"type":"text","text":"C"}]}`, "C"},
		{`{"sessionUpdate":"agent_message_chunk","messageId":"m","content":{"type":"text","text":"D"}}`, "C,D"},
		{`{"sessionUpdate":"agent_message","messageId":"m","content":null}`, ""},
		{`{"sessionUpdate":"agent_message_chunk","messageId":"m","content":{"type":"text","text":"E"}}`, "E"},
		{`{"sessionUpdate":"agent_message","messageId":"m","content":[]}`, ""},
	}
	for index, step := range steps {
		session := apply(t, &store, step.update)
		if got := texts(session.AgentMessages["m"].Content); got != step.want {
			t.Fatalf("step %d: content %q, want %q", index, got, step.want)
		}
	}
}

func TestEntitiesAreKeyedByKindAndID(t *testing.T) {
	t.Parallel()
	var store Store
	session := apply(t, &store,
		// A chunk before any update creates the entity.
		`{"sessionUpdate":"agent_thought_chunk","messageId":"same","content":{"type":"text","text":"thinking"}}`,
		`{"sessionUpdate":"agent_message","messageId":"same","content":[{"type":"text","text":"answer"}]}`,
		`{"sessionUpdate":"tool_call_update","toolCallId":"same"}`,
		`{"sessionUpdate":"agent_thought_chunk","messageId":"same","content":{"type":"text","text":" more"}}`,
	)
	if got := texts(session.AgentThoughts["same"].Content); got != "thinking more" {
		t.Errorf("thought %q", got)
	}
	if got := texts(session.AgentMessages["same"].Content); got != "answer" {
		t.Errorf("message %q", got)
	}
	// The first update of each entity fixes its timeline position; later
	// updates do not move it.
	want := []EntityRef{{KindAgentThought, "same"}, {KindAgentMessage, "same"}, {KindToolCall, "same"}}
	if !slices.Equal(session.Timeline, want) {
		t.Errorf("timeline %v, want %v", session.Timeline, want)
	}
}

// TestMetaPatch follows the example in the extensibility page.
func TestMetaPatch(t *testing.T) {
	t.Parallel()
	var store Store
	session := apply(t, &store,
		`{"sessionUpdate":"tool_call_update","toolCallId":"c","_meta":{"com.example/progress":{"percent":40},"org.example/review":{"state":"pending","reviewer":"ana"}}}`,
		`{"sessionUpdate":"tool_call_update","toolCallId":"c","_meta":{"com.example/progress":null,"org.example/review":{"reviewer":"sam"},"net.example/route":"edge"}}`,
	)
	got, err := json.Marshal(session.ToolCalls["c"].Meta, json.Deterministic(true))
	if err != nil {
		t.Fatal(err)
	}
	want := `{"net.example/route":"edge","org.example/review":{"reviewer":"sam"}}`
	if string(got) != want {
		t.Fatalf("meta %s, want %s", got, want)
	}
	session = apply(t, &store, `{"sessionUpdate":"tool_call_update","toolCallId":"c","_meta":{}}`)
	if len(session.ToolCalls["c"].Meta) != 2 {
		t.Fatal("an empty _meta object changed the metadata")
	}
	session = apply(t, &store, `{"sessionUpdate":"tool_call_update","toolCallId":"c","_meta":null}`)
	if session.ToolCalls["c"].Meta != nil {
		t.Fatal("_meta null did not clear the metadata")
	}
}

func TestToolCallDefaultsAndPatches(t *testing.T) {
	t.Parallel()
	var store Store
	session := apply(t, &store, `{"sessionUpdate":"tool_call_content_chunk","toolCallId":"c","content":{"type":"content","content":{"type":"text","text":"x"}}}`)
	toolCall := session.ToolCalls["c"]
	if toolCall.Status != acp.ToolCallStatusPending || toolCall.Kind != acp.ToolKindOther || len(toolCall.Content) != 1 {
		t.Fatalf("new tool call: %+v", toolCall)
	}
	session = apply(t, &store,
		`{"sessionUpdate":"tool_call_update","toolCallId":"c","title":"Read","kind":"read","status":"in_progress","capabilities":{"cancel":{}}}`,
		`{"sessionUpdate":"tool_call_update","toolCallId":"c","kind":null,"status":null,"title":null}`,
	)
	toolCall = session.ToolCalls["c"]
	if toolCall.Kind != acp.ToolKindOther || toolCall.Status != acp.ToolCallStatusPending || toolCall.Title != "" {
		t.Fatalf("null resets: %+v", toolCall)
	}
	if toolCall.Capabilities == nil || toolCall.Capabilities.Cancel == nil {
		t.Fatal("omitted capabilities changed")
	}
	session = apply(t, &store, `{"sessionUpdate":"tool_call_update","toolCallId":"c","capabilities":{}}`)
	if session.ToolCalls["c"].Capabilities.Cancel != nil {
		t.Fatal("capabilities are replaced whole, not merged")
	}
}

func TestTerminalOutput(t *testing.T) {
	t.Parallel()
	var store Store
	encode := base64.StdEncoding.EncodeToString
	session := apply(t, &store,
		`{"sessionUpdate":"terminal_output_chunk","terminalId":"t","data":"`+encode([]byte("ab"))+`"}`,
		`{"sessionUpdate":"terminal_output_chunk","terminalId":"t","data":"`+encode([]byte("cd"))+`"}`,
	)
	if string(session.Terminals["t"].Output) != "abcd" {
		t.Fatalf("output %q", session.Terminals["t"].Output)
	}
	session = apply(t, &store, `{"sessionUpdate":"terminal_update","terminalId":"t","output":{"data":"`+encode([]byte("snapshot"))+`"},"exitStatus":{"exitCode":0}}`)
	terminal := session.Terminals["t"]
	if string(terminal.Output) != "snapshot" || terminal.ExitStatus == nil || *terminal.ExitStatus.ExitCode != 0 {
		t.Fatalf("snapshot: %+v", terminal)
	}
}

func TestPlans(t *testing.T) {
	t.Parallel()
	var store Store
	session := apply(t, &store,
		`{"sessionUpdate":"plan_removed","planId":"unknown"}`,
		`{"sessionUpdate":"plan_update","plan":{"type":"items","planId":"p","entries":[{"content":"a","priority":"high","status":"pending"}]}}`,
		`{"sessionUpdate":"plan_update","plan":{"type":"markdown","planId":"p","content":"# Plan"}}`,
		`{"sessionUpdate":"plan_update","plan":{"type":"_com.example/graph","planId":"g"}}`,
	)
	if _, ok := session.Plans["p"].(*acp.PlanMarkdown); !ok {
		t.Fatalf("a plan_update replaces the whole plan: %T", session.Plans["p"])
	}
	if _, ok := session.Plans["g"].(*acp.OtherPlanUpdateContent); !ok {
		t.Fatalf("a plan of an unknown type is kept: %T", session.Plans["g"])
	}
	session = apply(t, &store, `{"sessionUpdate":"plan_removed","planId":"p"}`)
	if _, ok := session.Plans["p"]; ok || slices.Contains(session.Timeline, EntityRef{KindPlan, "p"}) {
		t.Fatal("plan_removed did not remove the plan")
	}
}

func TestStateSnapshots(t *testing.T) {
	t.Parallel()
	var store Store
	session := apply(t, &store,
		`{"sessionUpdate":"state_update","state":"idle"}`,
		`{"sessionUpdate":"state_update","state":"running","background":[]}`,
		`{"sessionUpdate":"state_update","state":"idle","stopReason":"end_turn","background":[{"type":"terminal","terminalId":"t"}]}`,
		`{"sessionUpdate":"state_update","state":"idle","stopReason":"end_turn","background":[]}`,
	)
	if session.Completions != 1 || session.LastStopReason != acp.StopReasonEndTurn {
		t.Fatalf("a repeated idle counted as a completion: %d", session.Completions)
	}
	if !session.IsQuiet() {
		t.Fatal("idle with an empty background list is quiet")
	}
	session = apply(t, &store, `{"sessionUpdate":"state_update","state":"idle"}`)
	if session.BackgroundReported || session.IsQuiet() {
		t.Fatal("an omitted background list means not reported, not empty")
	}
	session = apply(t, &store, `{"sessionUpdate":"state_update","state":"_com.example/paused"}`)
	if _, idle := session.State.(*acp.IdleStateUpdate); idle {
		t.Fatal("an unknown state is not idle")
	}
	session = apply(t, &store,
		`{"sessionUpdate":"state_update","state":"requires_action"}`,
		`{"sessionUpdate":"state_update","state":"idle","stopReason":"cancelled"}`,
	)
	if session.Completions != 2 || session.LastStopReason != acp.StopReasonCancelled {
		t.Fatalf("completions %d, last %q", session.Completions, session.LastStopReason)
	}
}

func TestCompaction(t *testing.T) {
	t.Parallel()
	var store Store
	session := apply(t, &store,
		`{"sessionUpdate":"compaction_summary_chunk","compactionId":"k","content":{"type":"text","text":"a"}}`,
		`{"sessionUpdate":"compaction_update","compactionId":"k","status":"completed"}`,
	)
	compaction := session.Compactions["k"]
	if compaction.Status != acp.CompactionStatusCompleted || texts(compaction.Summary) != "a" {
		t.Fatalf("%+v", compaction)
	}
	session = apply(t, &store, `{"sessionUpdate":"compaction_update","compactionId":"k","status":null,"summary":[]}`)
	compaction = session.Compactions["k"]
	if compaction.Status != acp.CompactionStatusInProgress || len(compaction.Summary) != 0 {
		t.Fatalf("null resets status to in_progress, [] clears the summary: %+v", compaction)
	}
}

func TestChildren(t *testing.T) {
	t.Parallel()
	var store Store
	session := apply(t, &store,
		`{"sessionUpdate":"subagent_update","sessionId":"c","title":"Researcher","capabilities":{"cancel":{}},"state":{"state":"running"}}`,
		`{"sessionUpdate":"subagent_update","sessionId":"c","state":{"state":"idle","stopReason":"end_turn"}}`,
	)
	child := session.Children["c"]
	if child.Title != "Researcher" || child.Capabilities == nil || child.Parent != sessionID {
		t.Fatalf("%+v", child)
	}
	if idle, ok := child.State.(*acp.IdleStateUpdate); !ok || idle.StopReason != acp.StopReasonEndTurn {
		t.Fatalf("state %+v", child.State)
	}
	store.beginResume(sessionID, resumeOptions{})
	child = store.Session(sessionID).Children["c"]
	if child.Capabilities != nil || child.State != nil {
		t.Fatal("resume must discard the children's capabilities and state")
	}
}

func TestSetupResponseReplacesLists(t *testing.T) {
	t.Parallel()
	var store Store
	apply(t, &store,
		`{"sessionUpdate":"state_update","state":"running"}`,
		`{"sessionUpdate":"available_commands_update","availableCommands":[{"type":"command","name":"old","description":"x"}]}`,
	)
	store.applyNewSession(&acp.NewSessionResponse{SessionID: sessionID})
	session := store.Session(sessionID)
	if session.AvailableCommands != nil {
		t.Fatal("the response replaces the lists; omitted means none")
	}
	if !session.IsActive() {
		t.Fatal("the response must not overwrite an already-reported state")
	}
}

func TestReplayStates(t *testing.T) {
	t.Parallel()
	var store Store
	store.beginResume(sessionID, resumeOptions{Replay: true, DiscardHistory: true})
	apply(t, &store, `{"sessionUpdate":"replay_complete"}`)
	store.applyResumeSession(sessionID, nil, &acp.ResumeSessionResponse{})
	if got := store.Session(sessionID).Replay; got != ReplayComplete {
		t.Fatalf("replay %v", got)
	}
	store.beginResume(sessionID, resumeOptions{Replay: true})
	store.failResume(sessionID, nil)
	if got := store.Session(sessionID).Replay; got != ReplayTruncated {
		t.Fatalf("replay %v, want truncated", got)
	}
}

func TestSnapshotsDoNotChange(t *testing.T) {
	t.Parallel()
	var store Store
	before := apply(t, &store,
		`{"sessionUpdate":"agent_message","messageId":"m","content":[{"type":"text","text":"A"}],"_meta":{"k":1}}`,
	)
	apply(t, &store,
		`{"sessionUpdate":"agent_message_chunk","messageId":"m","content":{"type":"text","text":"B"}}`,
		`{"sessionUpdate":"agent_message","messageId":"m","_meta":{"k":2}}`,
	)
	if texts(before.AgentMessages["m"].Content) != "A" || string(before.AgentMessages["m"].Meta["k"]) != "1" {
		t.Fatal("a snapshot changed after later updates")
	}
}

func TestWait(t *testing.T) {
	t.Parallel()
	var store Store
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	done := make(chan *Session, 1)
	go func() {
		session, err := store.Wait(ctx, sessionID, func(session *Session) bool { return session.Completions == 1 })
		if err != nil {
			t.Error(err)
		}
		done <- session
	}()
	apply(t, &store,
		`{"sessionUpdate":"state_update","state":"running"}`,
		`{"sessionUpdate":"state_update","state":"idle","stopReason":"end_turn"}`,
	)
	if session := <-done; session == nil || session.Completions != 1 {
		t.Fatal("Wait did not return the completed session")
	}
}

// stateRule is one x-state rule of the schema, for a session update.
type stateRule struct {
	Action string `json:"action"`
	Target string `json:"target"`
	ID     string `json:"id"`
	Field  string `json:"field"`
	Value  string `json:"value"`
}

// implementedRules are the x-state rules this package implements, and an
// update for each that the tests apply. TestStateRulesAreImplemented fails
// when the schema adds, removes, or changes a rule.
var implementedRules = map[string]struct {
	rules   []stateRule
	example string
	check   func(*Session) bool
}{
	"user_message_chunk":        {[]stateRule{{Action: "append", Target: "userMessage", ID: "messageId", Field: "content", Value: "content"}}, `{"sessionUpdate":"user_message_chunk","messageId":"x","content":{"type":"text","text":"t"}}`, func(s *Session) bool { return len(s.UserMessages["x"].Content) == 1 }},
	"user_message":              {[]stateRule{{Action: "upsert", Target: "userMessage", ID: "messageId"}}, `{"sessionUpdate":"user_message","messageId":"x","content":[]}`, func(s *Session) bool { return s.UserMessages["x"] != nil }},
	"agent_message_chunk":       {[]stateRule{{Action: "append", Target: "agentMessage", ID: "messageId", Field: "content", Value: "content"}}, `{"sessionUpdate":"agent_message_chunk","messageId":"x","content":{"type":"text","text":"t"}}`, func(s *Session) bool { return len(s.AgentMessages["x"].Content) == 1 }},
	"agent_message":             {[]stateRule{{Action: "upsert", Target: "agentMessage", ID: "messageId"}}, `{"sessionUpdate":"agent_message","messageId":"x"}`, func(s *Session) bool { return s.AgentMessages["x"] != nil }},
	"agent_thought_chunk":       {[]stateRule{{Action: "append", Target: "agentThought", ID: "messageId", Field: "content", Value: "content"}}, `{"sessionUpdate":"agent_thought_chunk","messageId":"x","content":{"type":"text","text":"t"}}`, func(s *Session) bool { return len(s.AgentThoughts["x"].Content) == 1 }},
	"agent_thought":             {[]stateRule{{Action: "upsert", Target: "agentThought", ID: "messageId"}}, `{"sessionUpdate":"agent_thought","messageId":"x"}`, func(s *Session) bool { return s.AgentThoughts["x"] != nil }},
	"session_message":           {[]stateRule{{Action: "upsert", Target: "sessionMessage", ID: "messageId"}}, `{"sessionUpdate":"session_message","messageId":"x","senderSessionId":"p"}`, func(s *Session) bool { return s.SessionMessages["x"].SenderSessionID == "p" }},
	"session_message_chunk":     {[]stateRule{{Action: "append", Target: "sessionMessage", ID: "messageId", Field: "content", Value: "content"}}, `{"sessionUpdate":"session_message_chunk","messageId":"x","content":{"type":"text","text":"t"}}`, func(s *Session) bool { return len(s.SessionMessages["x"].Content) == 1 }},
	"state_update":              {[]stateRule{{Action: "replace", Target: "state"}}, `{"sessionUpdate":"state_update","state":"running"}`, func(s *Session) bool { return s.IsActive() }},
	"tool_call_content_chunk":   {[]stateRule{{Action: "append", Target: "toolCall", ID: "toolCallId", Field: "content", Value: "content"}}, `{"sessionUpdate":"tool_call_content_chunk","toolCallId":"x","content":{"type":"terminal","terminalId":"t"}}`, func(s *Session) bool { return len(s.ToolCalls["x"].Content) == 1 }},
	"tool_call_update":          {[]stateRule{{Action: "upsert", Target: "toolCall", ID: "toolCallId"}}, `{"sessionUpdate":"tool_call_update","toolCallId":"x","status":"completed"}`, func(s *Session) bool { return s.ToolCalls["x"].Status == acp.ToolCallStatusCompleted }},
	"terminal_update":           {[]stateRule{{Action: "upsert", Target: "terminal", ID: "terminalId"}}, `{"sessionUpdate":"terminal_update","terminalId":"x","command":"ls"}`, func(s *Session) bool { return s.Terminals["x"].Command == "ls" }},
	"terminal_output_chunk":     {[]stateRule{{Action: "append", Target: "terminal", ID: "terminalId", Field: "output.data", Value: "data"}}, `{"sessionUpdate":"terminal_output_chunk","terminalId":"x","data":"aGk="}`, func(s *Session) bool { return string(s.Terminals["x"].Output) == "hi" }},
	"plan_update":               {[]stateRule{{Action: "replace", Target: "plan", ID: "plan.planId", Value: "plan"}}, `{"sessionUpdate":"plan_update","plan":{"type":"markdown","planId":"x","content":"c"}}`, func(s *Session) bool { return s.Plans["x"] != nil }},
	"plan_removed":              {[]stateRule{{Action: "remove", Target: "plan", ID: "planId"}}, `{"sessionUpdate":"plan_removed","planId":"x"}`, func(s *Session) bool { return true }},
	"available_commands_update": {[]stateRule{{Action: "replace", Target: "availableCommands", Value: "availableCommands"}}, `{"sessionUpdate":"available_commands_update","availableCommands":[{"type":"command","name":"x","description":"d"}]}`, func(s *Session) bool { return len(s.AvailableCommands) == 1 }},
	"config_option_update":      {[]stateRule{{Action: "replace", Target: "configOptions", Value: "configOptions"}}, `{"sessionUpdate":"config_option_update","configOptions":[{"type":"boolean","configId":"x","name":"n","currentValue":true}]}`, func(s *Session) bool { return len(s.ConfigOptions) == 1 }},
	"session_info_update":       {[]stateRule{{Action: "upsert", Target: "sessionInfo"}}, `{"sessionUpdate":"session_info_update","title":"x"}`, func(s *Session) bool { return s.Title == "x" }},
	"usage_update":              {[]stateRule{{Action: "upsert", Target: "usage"}}, `{"sessionUpdate":"usage_update","used":1,"size":2}`, func(s *Session) bool { return s.Usage != nil && s.Usage.Size == 2 }},
	"notice":                    {nil, `{"sessionUpdate":"notice","severity":"info","title":"x"}`, func(s *Session) bool { return len(s.Notices) == 1 }},
	"compaction_update":         {[]stateRule{{Action: "upsert", Target: "compaction", ID: "compactionId"}}, `{"sessionUpdate":"compaction_update","compactionId":"x","status":"failed"}`, func(s *Session) bool { return s.Compactions["x"].Status == acp.CompactionStatusFailed }},
	"compaction_summary_chunk":  {[]stateRule{{Action: "append", Target: "compaction", ID: "compactionId", Field: "summary", Value: "content"}}, `{"sessionUpdate":"compaction_summary_chunk","compactionId":"x","content":{"type":"text","text":"t"}}`, func(s *Session) bool { return len(s.Compactions["x"].Summary) == 1 }},
	"replay_complete":           {nil, `{"sessionUpdate":"replay_complete"}`, func(s *Session) bool { return true }},
	"subagent_update":           {[]stateRule{{Action: "upsert", Target: "subagent", ID: "sessionId"}}, `{"sessionUpdate":"subagent_update","sessionId":"x","title":"t"}`, func(s *Session) bool { return s.Children["x"].Title == "t" }},
}

// TestStateRulesAreImplemented compares the x-state rules of the pinned
// schema with implementedRules, and applies the example of each.
func TestStateRulesAreImplemented(t *testing.T) {
	t.Parallel()
	data, err := os.ReadFile("../schema/schema.json")
	if err != nil {
		t.Fatal(err)
	}
	var schema struct {
		Defs map[string]struct {
			AnyOf []struct {
				Properties map[string]struct {
					Const string `json:"const"`
				} `json:"properties"`
				XState *struct {
					Session []stateRule `json:"session"`
				} `json:"x-state"`
			} `json:"anyOf"`
		} `json:"$defs"`
	}
	if err := json.Unmarshal(data, &schema); err != nil {
		t.Fatal(err)
	}
	seen := map[string]bool{}
	for _, variant := range schema.Defs["SessionUpdate"].AnyOf {
		tag := variant.Properties["sessionUpdate"].Const
		if tag == "" {
			continue
		}
		seen[tag] = true
		implemented, ok := implementedRules[tag]
		if !ok {
			t.Errorf("session update %q is not implemented", tag)
			continue
		}
		var rules []stateRule
		if variant.XState != nil {
			rules = variant.XState.Session
		}
		if fmt.Sprint(rules) != fmt.Sprint(implemented.rules) {
			t.Errorf("%s: schema rules %+v, implemented %+v", tag, rules, implemented.rules)
		}
		var store Store
		session := apply(t, &store, implemented.example)
		if !implemented.check(session) {
			t.Errorf("%s: applying the example did not have the expected effect", tag)
		}
	}
	for tag := range implementedRules {
		if !seen[tag] {
			t.Errorf("implemented update %q is not in the schema", tag)
		}
	}
}

func TestPermissionSubjectIsApplied(t *testing.T) {
	t.Parallel()
	var store Store
	request := &acp.RequestPermissionRequest{
		SessionID: sessionID,
		Subject: &acp.ToolCallPermissionSubject{ToolCall: acp.ToolCallUpdate{
			ToolCallID: "c",
			Title:      acp.PatchValue("Run"),
		}},
	}
	store.ObserveRequest(acp.MethodSessionRequestPermission, request)
	if got := store.Session(sessionID).ToolCalls["c"]; got == nil || got.Title != "Run" {
		t.Fatalf("tool call %+v", got)
	}
}

// TestObserverThroughConnection runs a Store as the observer of a real
// connection: setup responses, replay, and updates.
var _ client.Observer = (*Store)(nil)

// TestHistoryRebuildsTheSession applies a session's History to a new Store
// and checks that the entities match.
func TestHistoryRebuildsTheSession(t *testing.T) {
	t.Parallel()
	var live Store
	original := apply(t, &live,
		`{"sessionUpdate":"subagent_update","sessionId":"child","title":"Researcher"}`,
		`{"sessionUpdate":"user_message","messageId":"u","content":[{"type":"text","text":"hi"}]}`,
		`{"sessionUpdate":"agent_thought_chunk","messageId":"t","content":{"type":"text","text":"hmm"}}`,
		`{"sessionUpdate":"tool_call_update","toolCallId":"c","title":"Run","status":"pending","rawInput":{"command":"ls"},"_meta":{"k":1}}`,
		`{"sessionUpdate":"terminal_output_chunk","terminalId":"term","data":"YWI="}`,
		`{"sessionUpdate":"tool_call_update","toolCallId":"c","status":"completed","content":[{"type":"terminal","terminalId":"term"}]}`,
		`{"sessionUpdate":"agent_message_chunk","messageId":"a","content":{"type":"text","text":"he"}}`,
		`{"sessionUpdate":"agent_message_chunk","messageId":"a","content":{"type":"text","text":"llo"}}`,
		`{"sessionUpdate":"plan_update","plan":{"type":"markdown","planId":"p","content":"# Plan"}}`,
		`{"sessionUpdate":"_com.example/marker","n":1}`,
		`{"sessionUpdate":"state_update","state":"idle"}`,
	)
	var rebuilt Store
	for _, update := range original.History() {
		// Each update survives the wire.
		encoded, err := acp.Marshal(update)
		if err != nil {
			t.Fatal(err)
		}
		rebuilt.Apply(sessionID, decode(t, string(encoded)))
	}
	got := rebuilt.Session(sessionID)
	if !slices.Equal(got.Timeline, original.Timeline) {
		t.Fatalf("timeline\ngot:  %v\nwant: %v", got.Timeline, original.Timeline)
	}
	if texts(got.AgentMessages["a"].Content) != "hello" || texts(got.AgentThoughts["t"].Content) != "hmm" {
		t.Fatal("message content differs")
	}
	toolCall := got.ToolCalls["c"]
	if toolCall.Status != acp.ToolCallStatusCompleted || toolCall.Title != "Run" || len(toolCall.Content) != 1 || string(toolCall.Meta["k"]) != "1" {
		t.Fatalf("tool call %+v", toolCall)
	}
	if string(got.Terminals["term"].Output) != "ab" {
		t.Fatalf("terminal output %q", got.Terminals["term"].Output)
	}
	if got.Children["child"].Title != "Researcher" || len(got.Unknown) != 1 || got.Plans["p"] == nil {
		t.Fatal("children, unknown updates or plans differ")
	}
	if got.State != nil {
		t.Fatal("History replayed a state update")
	}
}

// TestHistoryClearsStaleValues applies a History to a Store that holds
// older values for the same entities: unset fields and metadata keys that
// the Agent no longer holds are cleared, and child directories survive.
func TestHistoryClearsStaleValues(t *testing.T) {
	t.Parallel()
	var live Store
	original := apply(t, &live,
		`{"sessionUpdate":"subagent_update","sessionId":"child","cwd":"/w/child","additionalDirectories":["/w/extra"],"_meta":{"k":1}}`,
		`{"sessionUpdate":"tool_call_update","toolCallId":"c","title":"Run","rawInput":{"a":1},"_meta":{"k":1}}`,
		`{"sessionUpdate":"tool_call_update","toolCallId":"c","title":null,"rawInput":null}`,
	)
	var client Store
	apply(t, &client,
		`{"sessionUpdate":"subagent_update","sessionId":"child","title":"Stale","_meta":{"old":1}}`,
		`{"sessionUpdate":"tool_call_update","toolCallId":"c","title":"Stale","rawInput":{"old":1},"_meta":{"old":1}}`,
	)
	for _, update := range original.History() {
		encoded, err := acp.Marshal(update)
		if err != nil {
			t.Fatal(err)
		}
		client.Apply(sessionID, decode(t, string(encoded)))
	}
	got := client.Session(sessionID)
	toolCall := got.ToolCalls["c"]
	if toolCall.Title != "" || toolCall.RawInput != nil || len(toolCall.Meta) != 1 || string(toolCall.Meta["k"]) != "1" {
		t.Fatalf("tool call: title %q, meta %v", toolCall.Title, toolCall.Meta)
	}
	child := got.Children["child"]
	if child.Title != "" || child.Cwd != "/w/child" || !slices.Equal(child.AdditionalDirectories, []acp.AbsolutePath{"/w/extra"}) {
		t.Fatalf("child %+v", child)
	}
	if len(child.Meta) != 1 || string(child.Meta["k"]) != "1" {
		t.Fatalf("child meta %v", child.Meta)
	}
}

// TestResumeChildBoundaries: during a resume with replay, a child
// announced before its parent's replay_complete gets no current
// capabilities or state, each announced child has its own replay, and a
// failed resume discards the child state it received.
func TestResumeChildBoundaries(t *testing.T) {
	t.Parallel()
	const cancel = `"capabilities":{"cancel":{}},"state":{"state":"running"}`
	var store Store
	apply(t, &store, `{"sessionUpdate":"subagent_update","sessionId":"child",`+cancel+`}`)
	store.Apply("child", decode(t, `{"sessionUpdate":"subagent_update","sessionId":"grandchild",`+cancel+`}`))

	store.beginResume(sessionID, resumeOptions{Replay: true})
	if store.Session("child").Children["grandchild"].Capabilities != nil {
		t.Fatal("beginResume kept the capabilities of a grandchild")
	}
	// Replayed announcements: historical.
	apply(t, &store, `{"sessionUpdate":"subagent_update","sessionId":"child",`+cancel+`}`)
	store.Apply("child", decode(t, `{"sessionUpdate":"subagent_update","sessionId":"grandchild",`+cancel+`}`))
	store.Apply("grandchild", decode(t, `{"sessionUpdate":"replay_complete"}`))
	if got := store.Session(sessionID).Children["child"]; got.Capabilities != nil || got.State != nil {
		t.Fatal("a replayed announcement set current capabilities or state")
	}
	if got := store.Session("child").Replay; got != ReplayInProgress {
		t.Fatalf("child replay %v, want in progress", got)
	}
	if got := store.Session("grandchild").Replay; got != ReplayMarked {
		t.Fatalf("grandchild replay %v, want marked", got)
	}
	// After the root's marker, an announcement is current.
	apply(t, &store, `{"sessionUpdate":"replay_complete"}`, `{"sessionUpdate":"subagent_update","sessionId":"child",`+cancel+`}`)
	if store.Session(sessionID).Children["child"].Capabilities == nil {
		t.Fatal("a current announcement did not set capabilities")
	}
	store.failResume(sessionID, nil)
	if store.Session(sessionID).Children["child"].Capabilities != nil {
		t.Fatal("a failed resume kept the capabilities it received")
	}
	if got := store.Session("child").Replay; got != ReplayTruncated {
		t.Fatalf("child replay %v, want truncated", got)
	}
	if got := store.Session("grandchild").Replay; got != ReplayComplete {
		t.Fatalf("grandchild replay %v, want complete", got)
	}
}

// TestLateOutcomeOfReplacedResume: the late outcome of a resume that a
// retry replaced does not end the tracking of the retry.
func TestLateOutcomeOfReplacedResume(t *testing.T) {
	t.Parallel()
	const cancel = `"capabilities":{"cancel":{}},"state":{"state":"running"}`
	var store Store
	first := &acp.ResumeSessionRequest{SessionID: sessionID, ReplayFrom: &acp.ReplayFromStart{}}
	second := &acp.ResumeSessionRequest{SessionID: sessionID, ReplayFrom: &acp.ReplayFromStart{}}
	store.ObserveCall(acp.MethodSessionResume, first)
	store.ObserveCall(acp.MethodSessionResume, second)
	store.ObserveResult(acp.MethodSessionResume, first, nil, acp.NewError(acp.ErrorCodeRequestCancelled, "cancelled"))
	if got := store.Session(sessionID).Replay; got != ReplayInProgress {
		t.Fatalf("replay %v after the late outcome, want in progress", got)
	}
	apply(t, &store, `{"sessionUpdate":"subagent_update","sessionId":"child",`+cancel+`}`)
	if child := store.Session(sessionID).Children["child"]; child.Capabilities != nil || child.State != nil {
		t.Fatalf("a replayed announcement set current capabilities or state: %+v", child)
	}
}

// TestDiscardHistoryResetsChildren: with DiscardHistoryOnReplay, a child
// that the replay announces starts again from its replayed history.
func TestDiscardHistoryResetsChildren(t *testing.T) {
	t.Parallel()
	store := Store{DiscardHistoryOnReplay: true}
	apply(t, &store, `{"sessionUpdate":"subagent_update","sessionId":"child"}`)
	store.Apply("child", decode(t, `{"sessionUpdate":"agent_message_chunk","messageId":"live-child","content":{"type":"text","text":"A"}}`))
	store.ObserveCall(acp.MethodSessionResume, &acp.ResumeSessionRequest{SessionID: sessionID, ReplayFrom: &acp.ReplayFromStart{}})
	apply(t, &store, `{"sessionUpdate":"subagent_update","sessionId":"child"}`)
	store.Apply("child", decode(t, `{"sessionUpdate":"agent_message","messageId":"replayed-child","content":[{"type":"text","text":"A"}]}`))
	if got := store.Session("child").AgentMessages; len(got) != 1 || got["replayed-child"] == nil {
		t.Fatalf("child messages %v, want only the replayed one", got)
	}
}

// TestResumeUnconfirmsChildState: a resume makes the state of a child
// session unconfirmed, not idle, until a new state_update.
func TestResumeUnconfirmsChildState(t *testing.T) {
	t.Parallel()
	var store Store
	apply(t, &store, `{"sessionUpdate":"subagent_update","sessionId":"child"}`)
	store.Apply("child", decode(t, `{"sessionUpdate":"state_update","state":"running","background":[]}`))
	store.ObserveCall(acp.MethodSessionResume, &acp.ResumeSessionRequest{SessionID: sessionID})
	child := store.Session("child")
	if !child.StateUnconfirmed || child.IsActive() || child.IsQuiet() {
		t.Fatalf("child state %+v: want unconfirmed, neither active nor quiet", child.State)
	}
	store.Apply("child", decode(t, `{"sessionUpdate":"state_update","state":"idle","background":[]}`))
	if child := store.Session("child"); child.StateUnconfirmed || !child.IsQuiet() {
		t.Fatal("a new state_update did not confirm the state")
	}
}

// TestLateOutcomeAfterRetryEnded: the outcome of a replaced resume that
// arrives after the retry ended changes nothing.
func TestLateOutcomeAfterRetryEnded(t *testing.T) {
	t.Parallel()
	var store Store
	first := &acp.ResumeSessionRequest{SessionID: sessionID}
	second := &acp.ResumeSessionRequest{SessionID: sessionID}
	store.ObserveCall(acp.MethodSessionResume, first)
	store.ObserveCall(acp.MethodSessionResume, second)
	apply(t, &store, `{"sessionUpdate":"subagent_update","sessionId":"child","capabilities":{"cancel":{}}}`)
	store.ObserveResult(acp.MethodSessionResume, second, &acp.ResumeSessionResponse{ConfigOptions: []acp.SessionConfigOption{acp.BooleanConfigOption("brave", "Brave", true)}}, nil)
	store.ObserveResult(acp.MethodSessionResume, first, nil, acp.NewError(acp.ErrorCodeRequestCancelled, "cancelled"))
	store.ObserveResult(acp.MethodSessionResume, first, &acp.ResumeSessionResponse{}, nil)
	current := store.Session(sessionID)
	if current.Children["child"].Capabilities == nil {
		t.Fatal("the late failure of the replaced resume discarded current child capabilities")
	}
	if len(current.ConfigOptions) != 1 {
		t.Fatal("the late success of the replaced resume replaced the config options")
	}
}

// A copy from Store.Session keeps its content when the Store appends more
// chunks, and an append to the copy does not change the Store. The Store
// appends in place, so this guards the clipping of copies.
func TestSessionCopyIsStableAcrossAppends(t *testing.T) {
	t.Parallel()
	var store Store
	encode := func(text string) string { return base64.StdEncoding.EncodeToString([]byte(text)) }
	store.Apply("s", &acp.TerminalOutputChunk{TerminalID: "t", Data: encode("ab")})
	store.Apply("s", &acp.AgentMessageChunk{MessageID: "m", Content: acp.Text("one")})
	store.Apply("s", &acp.ToolCallContentChunk{ToolCallID: "c", Content: &acp.ToolCallContentBlock{Content: acp.Text("x")}})
	before := store.Session("s")
	store.Apply("s", &acp.TerminalOutputChunk{TerminalID: "t", Data: encode("cd")})
	store.Apply("s", &acp.AgentMessageChunk{MessageID: "m", Content: acp.Text("two")})
	if got := string(before.Terminals["t"].Output); got != "ab" {
		t.Errorf("copy output changed to %q", got)
	}
	if got := texts(before.AgentMessages["m"].Content); got != "one" {
		t.Errorf("copy message changed to %q", got)
	}
	before.Terminals["t"].Output = append(before.Terminals["t"].Output, "zz"...)
	before.AgentMessages["m"].Content = append(before.AgentMessages["m"].Content, acp.Text("caller"))
	before.ToolCalls["c"].Content = append(before.ToolCalls["c"].Content, &acp.ToolCallContentBlock{Content: acp.Text("caller")})
	store.Apply("s", &acp.TerminalOutputChunk{TerminalID: "t", Data: encode("ef")})
	store.Apply("s", &acp.ToolCallContentChunk{ToolCallID: "c", Content: &acp.ToolCallContentBlock{Content: acp.Text("y")}})
	after := store.Session("s")
	if got := string(after.Terminals["t"].Output); got != "abcdef" {
		t.Errorf("store output %q, want abcdef", got)
	}
	// The text chunks joined, and the appends to the copy did not reach
	// the Store.
	if got := texts(after.AgentMessages["m"].Content); got != "onetwo" {
		t.Errorf("store message %q, want onetwo", got)
	}
	if got := len(after.ToolCalls["c"].Content); got != 1 {
		t.Errorf("store tool call has %d content items, want 1", got)
	}
}

// Regression (API review 2026-12-02). Before the fix: Wait on an unknown
// session creates it, so Session returns a non-nil session for an ID that
// the Store never saw.
func TestWaitDoesNotCreateSession(t *testing.T) {
	t.Parallel()
	var store Store
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	if _, err := store.Wait(ctx, "unknown", func(session *Session) bool { return session.Completions > 0 }); err == nil {
		t.Fatal("Wait returned without a completion")
	}
	if store.Session("unknown") != nil {
		t.Fatal("Wait created the session")
	}
}

// A child has one state. Before the fix, a subagent_update mirror set only
// Child.State and a state_update of the child set only its Session, so the
// two copies differed (decision D16).
func TestChildHasOneState(t *testing.T) {
	t.Parallel()
	child := func(store *Store) (*Child, *Session) {
		return store.Session(sessionID).Children["c"], store.Session("c")
	}
	check := func(t *testing.T, store *Store, want Activity) {
		t.Helper()
		entry, session := child(store)
		if entry.Activity() != want || session.Activity() != want {
			t.Fatalf("child entry %v, child session %v, want %v", entry.Activity(), session.Activity(), want)
		}
	}
	t.Run("announced without a state", func(t *testing.T) {
		t.Parallel()
		var store Store
		apply(t, &store, `{"sessionUpdate":"subagent_update","sessionId":"c"}`)
		check(t, &store, ActivityUnconfirmed)
		if _, session := child(&store); session.IsActive() || session.IsQuiet() {
			t.Fatal("an unconfirmed child is active or quiet")
		}
		store.Apply("c", decode(t, `{"sessionUpdate":"state_update","state":"running"}`))
		check(t, &store, ActivityRunning)
	})
	t.Run("a mirror changes the child session", func(t *testing.T) {
		t.Parallel()
		var store Store
		apply(t, &store, `{"sessionUpdate":"subagent_update","sessionId":"c","state":{"state":"requires_action"}}`)
		check(t, &store, ActivityRequiresAction)
		apply(t, &store, `{"sessionUpdate":"subagent_update","sessionId":"c","state":null}`)
		check(t, &store, ActivityUnconfirmed)
	})
	t.Run("one completion for the state and its mirror", func(t *testing.T) {
		t.Parallel()
		var store Store
		apply(t, &store, `{"sessionUpdate":"subagent_update","sessionId":"c","state":{"state":"running"}}`)
		store.Apply("c", decode(t, `{"sessionUpdate":"state_update","state":"running","background":[{"type":"terminal","terminalId":"t1"}]}`))
		store.Apply("c", decode(t, `{"sessionUpdate":"state_update","state":"idle","stopReason":"end_turn","background":[{"type":"terminal","terminalId":"t1"}]}`))
		apply(t, &store, `{"sessionUpdate":"subagent_update","sessionId":"c","state":{"state":"idle","stopReason":"end_turn"}}`)
		check(t, &store, ActivityIdle)
		_, session := child(&store)
		if session.Completions != 1 {
			t.Fatalf("completions %d, want 1", session.Completions)
		}
		// The mirror has no background list, so the child keeps its own.
		if !session.BackgroundReported || len(session.Background) != 1 {
			t.Fatalf("background %v, reported %v", session.Background, session.BackgroundReported)
		}
	})
	t.Run("a child session made after a discard", func(t *testing.T) {
		t.Parallel()
		var store Store
		apply(t, &store, `{"sessionUpdate":"subagent_update","sessionId":"c","state":{"state":"running"}}`)
		store.Forget("c")
		store.beginResume(sessionID, resumeOptions{})
		check(t, &store, ActivityUnconfirmed)
	})
	t.Run("announced during a replay", func(t *testing.T) {
		t.Parallel()
		var store Store
		store.beginResume(sessionID, resumeOptions{Replay: true})
		// Before replay_complete, the mirrored state is historical.
		apply(t, &store, `{"sessionUpdate":"subagent_update","sessionId":"c","state":{"state":"running"}}`)
		check(t, &store, ActivityUnconfirmed)
	})
	t.Run("close of the parent", func(t *testing.T) {
		t.Parallel()
		var store Store
		apply(t, &store, `{"sessionUpdate":"subagent_update","sessionId":"c","state":{"state":"running"}}`)
		store.closeSession(sessionID, false)
		check(t, &store, ActivityUnconfirmed)
	})
}

func TestActivityAndLifecycleStrings(t *testing.T) {
	t.Parallel()
	if got := ActivityRequiresAction.String(); got != "requires action" {
		t.Errorf("ActivityRequiresAction: %q", got)
	}
	if got := Activity(0).String(); got != "Activity(0)" {
		t.Errorf("Activity(0): %q", got)
	}
	if got := LifecycleDeleted.String(); got != "deleted" {
		t.Errorf("LifecycleDeleted: %q", got)
	}
}

// A child announced again by another parent, after its first parent was
// forgotten, takes its state to the new parent's entry.
func TestChildStateFollowsTheCurrentParent(t *testing.T) {
	t.Parallel()
	var store Store
	store.Apply("p1", decode(t, `{"sessionUpdate":"subagent_update","sessionId":"c"}`))
	store.Forget("p1")
	store.Apply("p2", decode(t, `{"sessionUpdate":"subagent_update","sessionId":"c"}`))
	store.Apply("c", decode(t, `{"sessionUpdate":"state_update","state":"running"}`))
	if got := store.Session("p2").Children["c"].Activity(); got != ActivityRunning {
		t.Fatalf("the entry of the new parent: %v", got)
	}
}
