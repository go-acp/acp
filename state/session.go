package state

import (
	"encoding/base64"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/go-acp/acp"
)

// EntityKind is the type of a timeline entity. An entity is identified by
// its kind and its ID together.
type EntityKind int

// The entity kinds.
const (
	KindUserMessage EntityKind = iota + 1
	KindAgentMessage
	KindAgentThought
	KindSessionMessage
	KindToolCall
	KindTerminal
	KindPlan
	KindCompaction
	KindUnknown // an update that the pinned schema does not define
)

// EntityRef is one entry of the timeline.
type EntityRef struct {
	Kind EntityKind
	// ID is the entity's ID. For KindUnknown it is the index in
	// Session.Unknown.
	ID string
}

// Cursor is a session cursor.
//
// Unstable: session cursors are only in the unstable schema.
type Cursor struct {
	ID acp.CursorID
	// Anchor is where the cursor is. The first update fixes it. It is nil
	// when the first update had none: a Client must not place such a
	// cursor.
	Anchor acp.CursorAnchor
	// Capabilities are the methods that accept the cursor, replaced whole.
	// Nil means that no method accepts it.
	Capabilities *acp.CursorCapabilities
	Meta         acp.Meta
}

// Entity returns the timeline entity that the cursor is anchored to, and
// on which side of it the cursor is. It returns false for a cursor without
// an anchor, or with an anchor of a custom or future type.
func (c *Cursor) Entity() (EntityRef, acp.CursorAnchorPosition, bool) {
	switch anchor := c.Anchor.(type) {
	case *acp.CursorUserMessageAnchor:
		return EntityRef{Kind: KindUserMessage, ID: string(anchor.MessageID)}, anchor.Position, true
	case *acp.CursorAgentMessageAnchor:
		return EntityRef{Kind: KindAgentMessage, ID: string(anchor.MessageID)}, anchor.Position, true
	case *acp.CursorAgentThoughtAnchor:
		return EntityRef{Kind: KindAgentThought, ID: string(anchor.MessageID)}, anchor.Position, true
	case *acp.CursorSessionMessageAnchor:
		return EntityRef{Kind: KindSessionMessage, ID: string(anchor.MessageID)}, anchor.Position, true
	case *acp.CursorToolCallAnchor:
		return EntityRef{Kind: KindToolCall, ID: string(anchor.ToolCallID)}, anchor.Position, true
	case *acp.CursorCompactionAnchor:
		return EntityRef{Kind: KindCompaction, ID: string(anchor.CompactionID)}, anchor.Position, true
	}
	return EntityRef{}, "", false
}

// ReplayState says what the Store knows about a history replay.
type ReplayState int

// The replay states.
const (
	ReplayNone       ReplayState = iota // no replay was requested
	ReplayInProgress                    // resume with replay sent; replay_complete not seen
	ReplayMarked                        // replay_complete seen; the response is pending
	ReplayComplete                      // the replay finished
	ReplayTruncated                     // the resume failed before replay_complete
)

// Lifecycle is what the Client knows about whether a session is open on
// the connection. It is not about foreground work: see
// [Session.IsActive].
type Lifecycle int

const (
	// LifecycleUnknown is the zero value: the Store saw no setup, close or
	// delete outcome for the session. A child session, and a session in a
	// Store on the Agent side, stay unknown until such an outcome.
	LifecycleUnknown Lifecycle = iota
	// LifecycleOpen: a session/new or session/resume of the session
	// succeeded, and no close or delete followed.
	LifecycleOpen
	// LifecycleClosed: a session/close of the session or of an ancestor
	// succeeded, or was answered with -32002. A resume can open it again.
	LifecycleClosed
	// LifecycleDeleted: a session/delete of the session succeeded, or was
	// answered with -32002. A deleted session cannot be resumed.
	LifecycleDeleted
)

// Activity is the foreground activity of a session, from its latest state.
// It joins State and StateUnconfirmed into one value for a UI.
type Activity int

// The activities.
const (
	// ActivityUnconfirmed: the state was discarded, by a resume of the
	// session's root or by the close of an ancestor, or a child was
	// announced without a state, and no state followed.
	ActivityUnconfirmed Activity = iota + 1
	// ActivityIdle: no foreground work. Also the default before the first
	// state_update of a session that is not a child.
	ActivityIdle
	// ActivityRunning: foreground work runs.
	ActivityRunning
	// ActivityRequiresAction: foreground work waits for the user.
	ActivityRequiresAction
	// ActivityUnknown: the Agent sent the "unknown" state.
	ActivityUnknown
	// ActivityCustom: a state that the pinned schema does not define. The
	// spec says to show it as busy.
	ActivityCustom
)

// String returns a short lowercase label, such as "requires action". For
// ActivityCustom, the name of the custom state is the Type of the
// *acp.OtherStateUpdate in State.
func (a Activity) String() string {
	switch a {
	case ActivityUnconfirmed:
		return "unconfirmed"
	case ActivityIdle:
		return "idle"
	case ActivityRunning:
		return "running"
	case ActivityRequiresAction:
		return "requires action"
	case ActivityUnknown:
		return "unknown"
	case ActivityCustom:
		return "custom"
	}
	return fmt.Sprintf("Activity(%d)", int(a))
}

// String returns a short lowercase label, such as "open".
func (l Lifecycle) String() string {
	switch l {
	case LifecycleUnknown:
		return "unknown"
	case LifecycleOpen:
		return "open"
	case LifecycleClosed:
		return "closed"
	case LifecycleDeleted:
		return "deleted"
	}
	return fmt.Sprintf("Lifecycle(%d)", int(l))
}

func activityOf(state acp.StateUpdate, unconfirmed bool) Activity {
	switch state.(type) {
	case nil:
		if unconfirmed {
			return ActivityUnconfirmed
		}
		return ActivityIdle
	case *acp.IdleStateUpdate:
		return ActivityIdle
	case *acp.RunningStateUpdate:
		return ActivityRunning
	case *acp.RequiresActionStateUpdate:
		return ActivityRequiresAction
	case *acp.UnknownStateUpdate:
		return ActivityUnknown
	}
	return ActivityCustom
}

// Message is a user message, Agent message, Agent thought, or
// session-directed message.
type Message struct {
	ID      acp.MessageID
	Content []acp.ContentBlock
	Meta    acp.Meta
	// The participants of a session-directed message.
	SenderSessionID    acp.SessionID
	RecipientSessionID acp.SessionID
	SenderMessageID    acp.MessageID
	RecipientMessageID acp.MessageID
}

// ToolCall is the state of one tool call.
type ToolCall struct {
	ID           acp.ToolCallID
	Name         string
	Title        string
	Kind         acp.ToolKind       // "other" until reported
	Status       acp.ToolCallStatus // "pending" until reported
	Content      []acp.ToolCallContent
	Locations    []acp.ToolCallLocation
	RawInput     jsontext.Value
	RawOutput    jsontext.Value
	Capabilities *acp.ToolCallCapabilities
	Meta         acp.Meta
}

// Terminal is the state of one display-only terminal.
type Terminal struct {
	ID      acp.TerminalID
	Command string
	Cwd     acp.AbsolutePath
	// Output is the decoded output bytes. Each chunk is decoded before it
	// is appended, as the spec requires. With Store.MaxTerminalOutput, it
	// is the last bytes of the output.
	Output []byte
	// DroppedOutput is the number of bytes before Output that the Store
	// dropped for Store.MaxTerminalOutput since the last output snapshot.
	// The offset of Output in the whole output is DroppedOutput.
	DroppedOutput int64
	ExitStatus    *acp.TerminalExitStatus
	Size          *acp.TerminalSize
	Capabilities  *acp.TerminalCapabilities
	Meta          acp.Meta
}

// Compaction is the state of one context compaction.
type Compaction struct {
	ID      acp.CompactionID
	Status  acp.CompactionStatus // "in_progress" until reported
	Summary []acp.ContentBlock
	Error   string
	Meta    acp.Meta
}

// Child is a child session that the Agent announced with subagent_update.
type Child struct {
	ID                    acp.SessionID
	Parent                acp.SessionID
	Title                 string
	Description           string
	Cwd                   acp.AbsolutePath   // empty: inherited from the parent
	AdditionalDirectories []acp.AbsolutePath // nil: inherited from the parent
	// Capabilities are replaced whole. Nil permits nothing.
	Capabilities *acp.SubagentSessionCapabilities
	// State and StateUnconfirmed are a copy of the fields of the child's
	// own Session. The child has one state: a state_update of the child
	// and a state mirrored in subagent_update both change it.
	State            acp.StateUpdate
	StateUnconfirmed bool
	Meta             acp.Meta
}

// Activity returns the child's activity. See [Session.Activity].
func (c *Child) Activity() Activity {
	return activityOf(c.State, c.StateUnconfirmed)
}

// Usage is the latest usage_update.
type Usage struct {
	Used uint64
	Size uint64
	Cost *acp.Cost
	Meta acp.Meta
}

// Session is the state of one session.
type Session struct {
	ID acp.SessionID

	// Timeline lists the entities in the order they were first seen.
	Timeline        []EntityRef
	UserMessages    map[acp.MessageID]*Message
	AgentMessages   map[acp.MessageID]*Message
	AgentThoughts   map[acp.MessageID]*Message
	SessionMessages map[acp.MessageID]*Message
	ToolCalls       map[acp.ToolCallID]*ToolCall
	Terminals       map[acp.TerminalID]*Terminal
	Plans           map[acp.PlanID]acp.PlanUpdateContent
	Compactions     map[acp.CompactionID]*Compaction
	// Unknown are updates that the pinned schema does not define, kept with
	// their raw JSON.
	Unknown []*acp.OtherSessionUpdate

	Children map[acp.SessionID]*Child

	// State is the latest state snapshot. Nil means the default: idle,
	// unless StateUnconfirmed is set.
	State acp.StateUpdate
	// StateUnconfirmed is set when a resume of the session's root
	// discarded its state, as the spec requires for child sessions: its
	// activity is unknown until the next state_update. IsActive and
	// IsQuiet both report false meanwhile.
	StateUnconfirmed bool
	// Completions counts the idle transitions that ended foreground work:
	// an idle after running, requires_action or a custom state. A custom
	// (unrecognized) state counts as busy, as the spec requires, so an idle
	// after it counts also when no running came before it. A repeated idle
	// snapshot does not count. An idle after the unknown state, or after a
	// discarded (unconfirmed) state, does not count either: it restores a
	// known state and does not tell that work ended.
	Completions int
	// LastStopReason is the stop reason of the latest completion.
	LastStopReason acp.StopReason
	// Background is the latest reported background list. It is only
	// meaningful when BackgroundReported is set.
	Background         []acp.BackgroundWork
	BackgroundReported bool

	ConfigOptions     []acp.SessionConfigOption
	AvailableCommands []acp.AvailableCommand
	Title             string
	UpdatedAt         string
	InfoMeta          acp.Meta
	Usage             *Usage
	// Notices are the live notices received, which are not history.
	// Store.MaxNotices bounds them.
	Notices []*acp.Notice

	// Cursors are the session cursors, by ID: positions in the timeline
	// that methods such as session/fork accept. A full replay discards
	// them, and the replay announces them again.
	//
	// Unstable: session cursors are only in the unstable schema.
	Cursors map[acp.CursorID]*Cursor
	// PromptSuggestions are the prompts that the Agent predicts the user
	// sends next, most likely first. Each update replaces the list. They
	// are not history.
	//
	// Unstable: prompt suggestions are only in the unstable schema.
	PromptSuggestions []acp.PromptSuggestion

	// Replay is the state of the latest replay of this session: for a
	// child, the replay of a resume of its root.
	Replay ReplayState

	// Lifecycle tells whether the session is open on the connection, from
	// the outcomes of session/new, session/resume, session/close and
	// session/delete.
	Lifecycle Lifecycle

	// tails are the text buffers of the text blocks that the Store built
	// from chunks, by entity (see appendText).
	tails map[EntityRef]*textTail
	// maxTerminalOutput is Store.MaxTerminalOutput.
	maxTerminalOutput int
	// maxNotices is Store.MaxNotices.
	maxNotices int
}

func newSession(sessionID acp.SessionID) *Session {
	session := &Session{ID: sessionID, Children: map[acp.SessionID]*Child{}}
	session.resetEntities()
	return session
}

func (s *Session) resetEntities() {
	s.Timeline = nil
	s.UserMessages = map[acp.MessageID]*Message{}
	s.AgentMessages = map[acp.MessageID]*Message{}
	s.AgentThoughts = map[acp.MessageID]*Message{}
	s.SessionMessages = map[acp.MessageID]*Message{}
	s.ToolCalls = map[acp.ToolCallID]*ToolCall{}
	s.Terminals = map[acp.TerminalID]*Terminal{}
	s.Plans = map[acp.PlanID]acp.PlanUpdateContent{}
	s.Compactions = map[acp.CompactionID]*Compaction{}
	s.Unknown = nil
	s.tails = nil
	s.Cursors = map[acp.CursorID]*Cursor{}
}

// Activity returns the session's foreground activity.
func (s *Session) Activity() Activity {
	return activityOf(s.State, s.StateUnconfirmed)
}

// IsActive reports whether foreground work is running or waiting for the
// user, as far as the latest snapshot says. A custom (unrecognized) state
// is active: the spec says to show it as busy until a known state arrives.
// The unknown state is not active.
func (s *Session) IsActive() bool {
	switch s.State.(type) {
	case *acp.RunningStateUpdate, *acp.RequiresActionStateUpdate, *acp.OtherStateUpdate:
		return true
	}
	return false
}

// IsQuiet reports whether nothing runs: the session is idle and the
// reported background list is empty.
func (s *Session) IsQuiet() bool {
	switch s.State.(type) {
	case nil, *acp.IdleStateUpdate:
		return s.BackgroundReported && len(s.Background) == 0
	}
	return false
}

func (s *Session) apply(update acp.SessionUpdate) {
	switch update := update.(type) {
	case *acp.UserMessage:
		upsertMessage(s.message(KindUserMessage, s.UserMessages, update.MessageID), update.Content, update.Meta)
	case *acp.AgentMessage:
		upsertMessage(s.message(KindAgentMessage, s.AgentMessages, update.MessageID), update.Content, update.Meta)
	case *acp.AgentThought:
		upsertMessage(s.message(KindAgentThought, s.AgentThoughts, update.MessageID), update.Content, update.Meta)
	case *acp.SessionMessage:
		message := s.message(KindSessionMessage, s.SessionMessages, update.MessageID)
		upsertMessage(message, update.Content, update.Meta)
		patchValue(&message.SenderSessionID, update.SenderSessionID)
		patchValue(&message.RecipientSessionID, update.RecipientSessionID)
		patchValue(&message.SenderMessageID, update.SenderMessageID)
		patchValue(&message.RecipientMessageID, update.RecipientMessageID)
	case *acp.UserMessageChunk:
		s.appendMessageChunk(KindUserMessage, s.UserMessages, update.MessageID, update.Content)
	case *acp.AgentMessageChunk:
		s.appendMessageChunk(KindAgentMessage, s.AgentMessages, update.MessageID, update.Content)
	case *acp.AgentThoughtChunk:
		s.appendMessageChunk(KindAgentThought, s.AgentThoughts, update.MessageID, update.Content)
	case *acp.SessionMessageChunk:
		s.appendMessageChunk(KindSessionMessage, s.SessionMessages, update.MessageID, update.Content)
	case *acp.ToolCallUpdate:
		s.applyToolCall(update)
	case *acp.ToolCallContentChunk:
		toolCall := s.toolCall(update.ToolCallID)
		toolCall.Content = s.appendToolCallContent(toolCall, update.Content)
	case *acp.TerminalUpdate:
		s.applyTerminal(update)
	case *acp.TerminalOutputChunk:
		terminal := s.terminal(update.TerminalID)
		if data, err := base64.StdEncoding.DecodeString(update.Data); err == nil {
			terminal.Output = append(terminal.Output, data...)
			s.boundOutput(terminal)
		}
	case *acp.PlanUpdate:
		if planID := planID(update.Plan); planID != "" {
			if _, known := s.Plans[planID]; !known {
				s.Timeline = append(s.Timeline, EntityRef{Kind: KindPlan, ID: string(planID)})
			}
			// A plan_update replaces the whole plan, even of an unknown type.
			s.Plans[planID] = clonePlan(update.Plan)
		}
	case *acp.PlanRemoved:
		// A plan_removed for an unknown planId is ignored.
		if _, known := s.Plans[update.PlanID]; known {
			delete(s.Plans, update.PlanID)
			s.Timeline = slices.DeleteFunc(s.Timeline, func(ref EntityRef) bool {
				return ref.Kind == KindPlan && ref.ID == string(update.PlanID)
			})
		}
	case *acp.CompactionUpdate:
		compaction := s.compaction(update.CompactionID)
		switch {
		case update.Status.IsNull():
			compaction.Status = acp.CompactionStatusInProgress
		case update.Status.IsSet():
			compaction.Status, _ = update.Status.Get()
		}
		if update.Summary.IsSet() || update.Summary.IsNull() {
			summary, _ := update.Summary.Get()
			compaction.Summary = slices.Clone(summary)
		}
		patchValue(&compaction.Error, update.Error)
		patchMeta(&compaction.Meta, update.Meta)
	case *acp.CompactionSummaryChunk:
		compaction := s.compaction(update.CompactionID)
		compaction.Summary = s.appendText(EntityRef{Kind: KindCompaction, ID: string(update.CompactionID)}, compaction.Summary, update.Content)
	case *acp.SubagentUpdate:
		s.applySubagent(update)
	case acp.StateUpdate:
		s.applyState(update)
	// Copies: the caller may reuse the lists of an update.
	case *acp.AvailableCommandsUpdate:
		s.AvailableCommands = slices.Clone(update.AvailableCommands)
	case *acp.ConfigOptionUpdate:
		s.ConfigOptions = slices.Clone(update.ConfigOptions)
	case *acp.SessionInfoUpdate:
		patchValue(&s.Title, update.Title)
		patchValue(&s.UpdatedAt, update.UpdatedAt)
		patchMeta(&s.InfoMeta, update.Meta)
	case *acp.UsageUpdate:
		if s.Usage == nil {
			s.Usage = &Usage{}
		}
		s.Usage.Used, s.Usage.Size = update.Used, update.Size
		switch {
		case update.Cost.IsNull():
			s.Usage.Cost = nil
		case update.Cost.IsSet():
			cost, _ := update.Cost.Get()
			s.Usage.Cost = &cost
		}
		patchMeta(&s.Usage.Meta, update.Meta)
	case *acp.Notice:
		s.appendNotice(update)
	case *acp.CursorUpdate:
		cursor := s.Cursors[update.CursorID]
		if cursor == nil {
			cursor = &Cursor{ID: update.CursorID}
			s.Cursors[update.CursorID] = cursor
		}
		// The first anchor is fixed.
		if anchor, ok := update.Anchor.Get(); ok && cursor.Anchor == nil {
			cursor.Anchor = anchor
		}
		patchPointer(&cursor.Capabilities, update.Capabilities)
		patchMeta(&cursor.Meta, update.Meta)
	case *acp.PromptSuggestionsUpdate:
		s.PromptSuggestions = slices.Clone(update.Suggestions)
	case *acp.ReplayComplete:
		if s.Replay == ReplayInProgress {
			s.Replay = ReplayMarked
		}
	case *acp.OtherSessionUpdate:
		s.Timeline = append(s.Timeline, EntityRef{Kind: KindUnknown, ID: itoa(len(s.Unknown))})
		s.Unknown = append(s.Unknown, update)
	}
}

func (s *Session) message(kind EntityKind, messages map[acp.MessageID]*Message, messageID acp.MessageID) *Message {
	message := messages[messageID]
	if message == nil {
		message = &Message{ID: messageID}
		messages[messageID] = message
		s.Timeline = append(s.Timeline, EntityRef{Kind: kind, ID: string(messageID)})
	}
	return message
}

func upsertMessage(message *Message, content acp.Patch[[]acp.ContentBlock], meta acp.Patch[acp.Meta]) {
	// A concrete content replaces everything, including chunks; null and
	// [] clear it; omitted leaves it.
	if content.IsSet() || content.IsNull() {
		replacement, _ := content.Get()
		message.Content = slices.Clone(replacement)
	}
	patchMeta(&message.Meta, meta)
}

func (s *Session) appendMessageChunk(kind EntityKind, messages map[acp.MessageID]*Message, messageID acp.MessageID, block acp.ContentBlock) {
	message := s.message(kind, messages, messageID)
	message.Content = s.appendText(EntityRef{Kind: kind, ID: string(messageID)}, message.Content, block)
}

// textTail is the text of the last block of an entity's content, when the
// Store built that block from chunks.
type textTail struct {
	text strings.Builder
	// block is the block that holds the text now. The tail applies only
	// while it is the last block of the content: an upsert or another
	// block ends it.
	block *acp.TextContent
}

// mergeable reports whether a chunk's block can join the text before it:
// plain text, with no annotations and no metadata. The spec reads adjacent
// text blocks as one text.
func mergeable(block acp.ContentBlock) (*acp.TextContent, bool) {
	text, ok := block.(*acp.TextContent)
	if !ok || text == nil || text.Annotations != nil || len(text.Meta) > 0 {
		return nil, false
	}
	return text, true
}

// joinText applies a chunk's plain text block to an entity whose last
// block is previous. It returns the block to store, and whether that block
// replaces previous (the text joins it) or follows it. A text joins only a
// block that the Store built from earlier chunks. The text grows in a
// buffer, so the cost stays linear, and each change makes a new block: a
// snapshot may share the old one. The new block is the Store's own, also
// when the caller reuses its block.
func (s *Session) joinText(ref EntityRef, previous acp.ContentBlock, text *acp.TextContent) (*acp.TextContent, bool) {
	tail := s.tails[ref]
	if tail != nil && previous != nil && previous == acp.ContentBlock(tail.block) {
		tail.text.WriteString(text.Text)
		tail.block = &acp.TextContent{Text: tail.text.String()}
		return tail.block, true
	}
	tail = &textTail{}
	tail.text.WriteString(text.Text)
	tail.block = &acp.TextContent{Text: tail.text.String()}
	if s.tails == nil {
		s.tails = map[EntityRef]*textTail{}
	}
	s.tails[ref] = tail
	return tail.block, false
}

// appendText appends a chunk's block to content and returns the content.
// Plain text joins the text before it (see joinText), so a streamed
// message keeps one block, not one block per chunk. Other blocks are
// appended as they are.
func (s *Session) appendText(ref EntityRef, content []acp.ContentBlock, block acp.ContentBlock) []acp.ContentBlock {
	text, ok := mergeable(block)
	if !ok {
		delete(s.tails, ref)
		return append(content, block)
	}
	var previous acp.ContentBlock
	if len(content) > 0 {
		previous = content[len(content)-1]
	}
	joined, replaces := s.joinText(ref, previous, text)
	if !replaces {
		return append(content, joined)
	}
	// A new slice: a snapshot may share the old array.
	replaced := slices.Clone(content)
	replaced[len(replaced)-1] = joined
	return replaced
}

// appendToolCallContent appends a tool_call_content_chunk. Plain text in
// a content block joins the text before it, as in appendText.
func (s *Session) appendToolCallContent(toolCall *ToolCall, content acp.ToolCallContent) []acp.ToolCallContent {
	ref := EntityRef{Kind: KindToolCall, ID: string(toolCall.ID)}
	wrapper, ok := content.(*acp.ToolCallContentBlock)
	var text *acp.TextContent
	if ok && wrapper != nil && len(wrapper.Meta) == 0 {
		text, ok = mergeable(wrapper.Content)
	} else {
		ok = false
	}
	if !ok {
		delete(s.tails, ref)
		return append(toolCall.Content, content)
	}
	var previous acp.ContentBlock
	if count := len(toolCall.Content); count > 0 {
		if block, isBlock := toolCall.Content[count-1].(*acp.ToolCallContentBlock); isBlock && len(block.Meta) == 0 {
			previous = block.Content
		}
	}
	joined, replaces := s.joinText(ref, previous, text)
	block := &acp.ToolCallContentBlock{Content: joined}
	if !replaces {
		return append(toolCall.Content, block)
	}
	replaced := slices.Clone(toolCall.Content)
	replaced[len(replaced)-1] = block
	return replaced
}

// boundOutput drops the oldest output bytes over the Store's bound. The
// bytes before Output stay in the array until the next append moves it,
// so the memory stays near twice the bound, and a snapshot never sees a
// change: the bytes in its range do not change.
func (s *Session) boundOutput(terminal *Terminal) {
	if s.maxTerminalOutput <= 0 || len(terminal.Output) <= s.maxTerminalOutput {
		return
	}
	drop := len(terminal.Output) - s.maxTerminalOutput
	terminal.Output = terminal.Output[drop:]
	terminal.DroppedOutput += int64(drop)
}

// appendNotice keeps notice within the Store's bound. As in boundOutput,
// the dropped notices stay in the array until the next append moves it.
func (s *Session) appendNotice(notice *acp.Notice) {
	if s.maxNotices < 0 {
		return
	}
	s.Notices = append(s.Notices, notice)
	if s.maxNotices > 0 && len(s.Notices) > s.maxNotices {
		s.Notices = s.Notices[len(s.Notices)-s.maxNotices:]
	}
}

func (s *Session) toolCall(toolCallID acp.ToolCallID) *ToolCall {
	toolCall := s.ToolCalls[toolCallID]
	if toolCall == nil {
		toolCall = &ToolCall{ID: toolCallID, Kind: acp.ToolKindOther, Status: acp.ToolCallStatusPending}
		s.ToolCalls[toolCallID] = toolCall
		s.Timeline = append(s.Timeline, EntityRef{Kind: KindToolCall, ID: string(toolCallID)})
	}
	return toolCall
}

func (s *Session) applyToolCall(update *acp.ToolCallUpdate) {
	toolCall := s.toolCall(update.ToolCallID)
	patchValue(&toolCall.Name, update.Name)
	patchValue(&toolCall.Title, update.Title)
	switch {
	case update.Kind.IsNull():
		toolCall.Kind = acp.ToolKindOther
	case update.Kind.IsSet():
		toolCall.Kind, _ = update.Kind.Get()
	}
	switch {
	case update.Status.IsNull():
		toolCall.Status = acp.ToolCallStatusPending
	case update.Status.IsSet():
		toolCall.Status, _ = update.Status.Get()
	}
	if update.Content.IsSet() || update.Content.IsNull() {
		content, _ := update.Content.Get()
		toolCall.Content = slices.Clone(content)
	}
	if update.Locations.IsSet() || update.Locations.IsNull() {
		locations, _ := update.Locations.Get()
		toolCall.Locations = slices.Clone(locations)
	}
	patchValue(&toolCall.RawInput, update.RawInput)
	patchValue(&toolCall.RawOutput, update.RawOutput)
	// Copies: the caller may reuse the bytes of an update.
	toolCall.RawInput = slices.Clone(toolCall.RawInput)
	toolCall.RawOutput = slices.Clone(toolCall.RawOutput)
	patchPointer(&toolCall.Capabilities, update.Capabilities)
	patchMeta(&toolCall.Meta, update.Meta)
}

func (s *Session) terminal(terminalID acp.TerminalID) *Terminal {
	terminal := s.Terminals[terminalID]
	if terminal == nil {
		terminal = &Terminal{ID: terminalID}
		s.Terminals[terminalID] = terminal
		s.Timeline = append(s.Timeline, EntityRef{Kind: KindTerminal, ID: string(terminalID)})
	}
	return terminal
}

func (s *Session) applyTerminal(update *acp.TerminalUpdate) {
	terminal := s.terminal(update.TerminalID)
	patchValue(&terminal.Command, update.Command)
	patchValue(&terminal.Cwd, update.Cwd)
	switch {
	case update.Output.IsNull():
		terminal.Output = nil
		terminal.DroppedOutput = 0
	case update.Output.IsSet():
		// An output snapshot replaces the bytes; it is not merged.
		output, _ := update.Output.Get()
		if data, err := base64.StdEncoding.DecodeString(output.Data); err == nil {
			terminal.Output = data
			terminal.DroppedOutput = 0
			s.boundOutput(terminal)
		}
	}
	patchPointer(&terminal.ExitStatus, update.ExitStatus)
	patchPointer(&terminal.Size, update.Size)
	patchPointer(&terminal.Capabilities, update.Capabilities)
	patchMeta(&terminal.Meta, update.Meta)
}

func (s *Session) compaction(compactionID acp.CompactionID) *Compaction {
	compaction := s.Compactions[compactionID]
	if compaction == nil {
		compaction = &Compaction{ID: compactionID, Status: acp.CompactionStatusInProgress}
		s.Compactions[compactionID] = compaction
		s.Timeline = append(s.Timeline, EntityRef{Kind: KindCompaction, ID: string(compactionID)})
	}
	return compaction
}

func (s *Session) applySubagent(update *acp.SubagentUpdate) {
	child := s.Children[update.SessionID]
	if child == nil {
		child = &Child{ID: update.SessionID, Parent: s.ID}
		s.Children[update.SessionID] = child
	}
	patchValue(&child.Title, update.Title)
	patchValue(&child.Description, update.Description)
	patchValue(&child.Cwd, update.Cwd)
	if update.AdditionalDirectories.IsSet() || update.AdditionalDirectories.IsNull() {
		directories, _ := update.AdditionalDirectories.Get()
		child.AdditionalDirectories = slices.Clone(directories)
	}
	// Capabilities are replaced whole. The Store applies the state to the
	// child's own Session.
	patchPointer(&child.Capabilities, update.Capabilities)
	patchMeta(&child.Meta, update.Meta)
}

// discardState makes the session's state unconfirmed, without an outcome.
func (s *Session) discardState() {
	s.State = nil
	s.Background = nil
	s.BackgroundReported = false
	s.StateUnconfirmed = true
}

// stopBackground applies the end of the session's listed background work
// after a successful session/close. Every listed tool call, and every tool
// call that references a listed terminal, becomes cancelled unless it has
// a final status. Every listed terminal without an exit status becomes
// exited with no known exit status. Items that the Store has not seen are
// not created.
func (s *Session) stopBackground() {
	listedTerminals := map[acp.TerminalID]bool{}
	for _, item := range s.Background {
		switch item := item.(type) {
		case *acp.BackgroundToolCall:
			if toolCall := s.ToolCalls[item.ToolCallID]; toolCall != nil {
				cancelToolCall(toolCall)
			}
		case *acp.BackgroundTerminal:
			listedTerminals[item.TerminalID] = true
			if terminal := s.Terminals[item.TerminalID]; terminal != nil && terminal.ExitStatus == nil {
				terminal.ExitStatus = &acp.TerminalExitStatus{}
			}
		}
	}
	if len(listedTerminals) == 0 {
		return
	}
	for _, toolCall := range s.ToolCalls {
		for _, content := range toolCall.Content {
			reference, ok := content.(*acp.TerminalReference)
			if ok && listedTerminals[reference.TerminalID] {
				cancelToolCall(toolCall)
				break
			}
		}
	}
}

// cancelToolCall marks a tool call cancelled unless it has a final status.
func cancelToolCall(toolCall *ToolCall) {
	switch toolCall.Status {
	case acp.ToolCallStatusCompleted, acp.ToolCallStatusFailed, acp.ToolCallStatusCancelled:
		return
	}
	toolCall.Status = acp.ToolCallStatusCancelled
}

// applyMirror applies a state that a subagent_update mirrors for this
// session. A mirror without a background list keeps the list that the
// session reported.
func (s *Session) applyMirror(update acp.StateUpdate) {
	background, reported := s.Background, s.BackgroundReported
	s.applyState(update)
	if backgroundOf(update) == nil {
		s.Background, s.BackgroundReported = background, reported
	}
}

// backgroundOf returns the background list of a known state, or nil.
func backgroundOf(update acp.StateUpdate) []acp.BackgroundWork {
	switch update := update.(type) {
	case *acp.IdleStateUpdate:
		return update.Background
	case *acp.RunningStateUpdate:
		return update.Background
	case *acp.RequiresActionStateUpdate:
		return update.Background
	case *acp.UnknownStateUpdate:
		return update.Background
	}
	return nil
}

func (s *Session) applyState(update acp.StateUpdate) {
	wasActive := s.IsActive()
	s.State = update
	s.StateUnconfirmed = false
	var background []acp.BackgroundWork
	switch update := update.(type) {
	case *acp.IdleStateUpdate:
		background = update.Background
		// Only a transition from active work ends work. A repeated idle is
		// a snapshot, not another completion.
		if wasActive {
			s.Completions++
			s.LastStopReason = update.StopReason
		}
	case *acp.RunningStateUpdate:
		background = update.Background
	case *acp.RequiresActionStateUpdate:
		background = update.Background
	case *acp.UnknownStateUpdate:
		background = update.Background
	default:
		// An unrecognized state is not idle; treat it as busy. Its
		// background list is not known.
		s.BackgroundReported = false
		return
	}
	// A concrete list replaces the previous one; omitted or null means the
	// list is not reported.
	s.Background = slices.Clone(background)
	s.BackgroundReported = background != nil
}

// clonePlan copies a plan, so that the Store does not share the entries,
// metadata or raw JSON of the caller's update.
func clonePlan(plan acp.PlanUpdateContent) acp.PlanUpdateContent {
	switch plan := plan.(type) {
	case *acp.PlanItems:
		copied := *plan
		copied.Entries = slices.Clone(plan.Entries)
		for index := range copied.Entries {
			copied.Entries[index].Meta = cloneMeta(copied.Entries[index].Meta)
		}
		copied.Meta = cloneMeta(plan.Meta)
		return &copied
	case *acp.PlanMarkdown:
		copied := *plan
		copied.Meta = cloneMeta(plan.Meta)
		return &copied
	case *acp.OtherPlanUpdateContent:
		copied := *plan
		copied.Raw = slices.Clone(plan.Raw)
		return &copied
	}
	return plan
}

// cloneMeta copies metadata and the bytes of its values.
func cloneMeta(meta acp.Meta) acp.Meta {
	if meta == nil {
		return nil
	}
	copied := make(acp.Meta, len(meta))
	for key, value := range meta {
		copied[key] = slices.Clone(value)
	}
	return copied
}

func planID(plan acp.PlanUpdateContent) acp.PlanID {
	switch plan := plan.(type) {
	case *acp.PlanItems:
		return plan.PlanID
	case *acp.PlanMarkdown:
		return plan.PlanID
	case *acp.OtherPlanUpdateContent:
		var members struct {
			PlanID acp.PlanID `json:"planId"`
		}
		if json.Unmarshal(plan.Raw, &members) == nil {
			return members.PlanID
		}
	}
	return ""
}

// patchValue applies a patch to a value: null clears it, a value replaces
// it, absent leaves it.
func patchValue[T any](target *T, patch acp.Patch[T]) {
	switch {
	case patch.IsNull():
		var zero T
		*target = zero
	case patch.IsSet():
		*target, _ = patch.Get()
	}
}

// patchPointer applies a patch to an optional struct.
func patchPointer[T any](target **T, patch acp.Patch[T]) {
	switch {
	case patch.IsNull():
		*target = nil
	case patch.IsSet():
		value, _ := patch.Get()
		*target = &value
	}
}

// patchMeta applies a `_meta` patch: null clears all keys; an object patches
// one top-level key at a time, and a key set to null is removed.
func patchMeta(target *acp.Meta, patch acp.Patch[acp.Meta]) {
	switch {
	case patch.IsNull():
		*target = nil
	case patch.IsSet():
		// Copy before changing: a snapshot may share the old map.
		patched := maps.Clone(*target)
		meta, _ := patch.Get()
		for key, value := range meta {
			if value.Kind() == 'n' || len(value) == 0 {
				delete(patched, key)
				continue
			}
			if patched == nil {
				patched = acp.Meta{}
			}
			// A copy: the caller may reuse the bytes of an update.
			patched[key] = slices.Clone(value)
		}
		if len(patched) == 0 {
			patched = nil
		}
		*target = patched
	}
}

func itoa(value int) string {
	encoded, _ := json.Marshal(value)
	return string(encoded)
}

// clone returns a copy that the Store does not change later.
func (s *Session) clone() *Session {
	copied := *s
	copied.tails = nil
	copied.Timeline = slices.Clone(s.Timeline)
	copied.UserMessages = cloneMap(s.UserMessages)
	copied.AgentMessages = cloneMap(s.AgentMessages)
	copied.AgentThoughts = cloneMap(s.AgentThoughts)
	copied.SessionMessages = cloneMap(s.SessionMessages)
	copied.ToolCalls = cloneMap(s.ToolCalls)
	copied.Terminals = cloneMap(s.Terminals)
	copied.Plans = maps.Clone(s.Plans)
	copied.Compactions = cloneMap(s.Compactions)
	copied.Cursors = cloneMap(s.Cursors)
	copied.PromptSuggestions = slices.Clone(s.PromptSuggestions)
	copied.Children = cloneMap(s.Children)
	// The Store appends chunks in place, after the length of every copy.
	// Clipped, a copy never sees those appends, and an append to a copy
	// does not write into the Store's array.
	for _, messages := range []map[acp.MessageID]*Message{copied.UserMessages, copied.AgentMessages, copied.AgentThoughts, copied.SessionMessages} {
		for _, message := range messages {
			message.Content = slices.Clip(message.Content)
		}
	}
	for _, toolCall := range copied.ToolCalls {
		toolCall.Content = slices.Clip(toolCall.Content)
	}
	for _, terminal := range copied.Terminals {
		terminal.Output = slices.Clip(terminal.Output)
	}
	for _, compaction := range copied.Compactions {
		compaction.Summary = slices.Clip(compaction.Summary)
	}
	copied.Unknown = slices.Clone(s.Unknown)
	copied.Notices = slices.Clone(s.Notices)
	copied.Background = slices.Clone(s.Background)
	copied.ConfigOptions = slices.Clone(s.ConfigOptions)
	copied.AvailableCommands = slices.Clone(s.AvailableCommands)
	copied.InfoMeta = maps.Clone(s.InfoMeta)
	if s.Usage != nil {
		usage := *s.Usage
		copied.Usage = &usage
	}
	return &copied
}

// cloneMap copies a map of pointers and the values they point to. Slices
// inside the values are shared. The Store changes them only after their
// length (see clone) or replaces them.
func cloneMap[K comparable, V any](source map[K]*V) map[K]*V {
	copied := make(map[K]*V, len(source))
	for key, value := range source {
		valueCopy := *value
		copied[key] = &valueCopy
	}
	return copied
}

// History returns the session's retained history as session updates, one
// upsert per entity, in timeline order, for an Agent that replays it on
// session/resume: child session announcements first, then messages, tool
// calls, terminals, plans, compactions and unknown updates, each followed
// by the cursors anchored to it that have capabilities. It leaves out
// what the spec does not replay: state, usage, session info, prompt
// suggestions, config options, commands, notices, and the capabilities
// and state of children.
// Every update carries its entity's whole content, so the replay sends no
// chunks.
//
// The Client may hold values from earlier, so every field the Store holds
// is sent, with null for a field that is unset. Metadata is a patch per
// key: an entity with metadata is sent twice, first with `_meta: null` to
// remove keys the Client may hold, then with its metadata.
func (s *Session) History() []acp.SessionUpdate {
	var history []acp.SessionUpdate
	// add appends an update, after a reset of its metadata when it has
	// some.
	add := func(meta acp.Meta, reset, update acp.SessionUpdate) {
		if len(meta) > 0 {
			history = append(history, reset)
		}
		history = append(history, update)
	}
	childIDs := slices.Sorted(maps.Keys(s.Children))
	for _, childID := range childIDs {
		child := s.Children[childID]
		directories := acp.PatchNull[[]acp.AbsolutePath]()
		if child.AdditionalDirectories != nil {
			directories = acp.PatchValue(child.AdditionalDirectories)
		}
		add(child.Meta, &acp.SubagentUpdate{SessionID: child.ID, Meta: acp.PatchNull[acp.Meta]()}, &acp.SubagentUpdate{
			SessionID:             child.ID,
			Title:                 nullableString(child.Title),
			Description:           nullableString(child.Description),
			Cwd:                   nullableString(child.Cwd),
			AdditionalDirectories: directories,
			Meta:                  metaPatch(child.Meta),
		})
	}
	cursors := s.cursorsByEntity()
	for _, ref := range s.Timeline {
		switch ref.Kind {
		case KindUserMessage:
			message := s.UserMessages[acp.MessageID(ref.ID)]
			add(message.Meta, &acp.UserMessage{MessageID: message.ID, Meta: acp.PatchNull[acp.Meta]()},
				&acp.UserMessage{MessageID: message.ID, Content: acp.PatchValue(nonNil(message.Content)), Meta: metaPatch(message.Meta)})
		case KindAgentMessage:
			message := s.AgentMessages[acp.MessageID(ref.ID)]
			add(message.Meta, &acp.AgentMessage{MessageID: message.ID, Meta: acp.PatchNull[acp.Meta]()},
				&acp.AgentMessage{MessageID: message.ID, Content: acp.PatchValue(nonNil(message.Content)), Meta: metaPatch(message.Meta)})
		case KindAgentThought:
			message := s.AgentThoughts[acp.MessageID(ref.ID)]
			add(message.Meta, &acp.AgentThought{MessageID: message.ID, Meta: acp.PatchNull[acp.Meta]()},
				&acp.AgentThought{MessageID: message.ID, Content: acp.PatchValue(nonNil(message.Content)), Meta: metaPatch(message.Meta)})
		case KindSessionMessage:
			message := s.SessionMessages[acp.MessageID(ref.ID)]
			add(message.Meta, &acp.SessionMessage{MessageID: message.ID, Meta: acp.PatchNull[acp.Meta]()}, &acp.SessionMessage{
				MessageID:          message.ID,
				SenderSessionID:    nullableString(message.SenderSessionID),
				RecipientSessionID: nullableString(message.RecipientSessionID),
				SenderMessageID:    nullableString(message.SenderMessageID),
				RecipientMessageID: nullableString(message.RecipientMessageID),
				Content:            acp.PatchValue(nonNil(message.Content)),
				Meta:               metaPatch(message.Meta),
			})
		case KindToolCall:
			toolCall := s.ToolCalls[acp.ToolCallID(ref.ID)]
			update := &acp.ToolCallUpdate{
				ToolCallID:   toolCall.ID,
				Name:         nullableString(toolCall.Name),
				Title:        nullableString(toolCall.Title),
				Kind:         acp.PatchValue(toolCall.Kind),
				Status:       acp.PatchValue(toolCall.Status),
				Content:      acp.PatchValue(nonNil(toolCall.Content)),
				Locations:    acp.PatchValue(nonNil(toolCall.Locations)),
				Capabilities: nullablePointer(toolCall.Capabilities),
				Meta:         metaPatch(toolCall.Meta),
			}
			// null clears rawInput and rawOutput too.
			update.RawInput = acp.PatchNull[jsontext.Value]()
			if toolCall.RawInput != nil {
				update.RawInput = acp.PatchValue(toolCall.RawInput)
			}
			update.RawOutput = acp.PatchNull[jsontext.Value]()
			if toolCall.RawOutput != nil {
				update.RawOutput = acp.PatchValue(toolCall.RawOutput)
			}
			add(toolCall.Meta, &acp.ToolCallUpdate{ToolCallID: toolCall.ID, Meta: acp.PatchNull[acp.Meta]()}, update)
		case KindTerminal:
			terminal := s.Terminals[acp.TerminalID(ref.ID)]
			add(terminal.Meta, &acp.TerminalUpdate{TerminalID: terminal.ID, Meta: acp.PatchNull[acp.Meta]()}, &acp.TerminalUpdate{
				TerminalID:   terminal.ID,
				Command:      nullableString(terminal.Command),
				Cwd:          nullableString(terminal.Cwd),
				Output:       acp.PatchValue(acp.TerminalOutput{Data: base64.StdEncoding.EncodeToString(terminal.Output)}),
				ExitStatus:   nullablePointer(terminal.ExitStatus),
				Size:         nullablePointer(terminal.Size),
				Capabilities: nullablePointer(terminal.Capabilities),
				Meta:         metaPatch(terminal.Meta),
			})
		case KindPlan:
			history = append(history, &acp.PlanUpdate{Plan: s.Plans[acp.PlanID(ref.ID)]})
		case KindCompaction:
			compaction := s.Compactions[acp.CompactionID(ref.ID)]
			add(compaction.Meta, &acp.CompactionUpdate{CompactionID: compaction.ID, Meta: acp.PatchNull[acp.Meta]()}, &acp.CompactionUpdate{
				CompactionID: compaction.ID,
				Status:       acp.PatchValue(compaction.Status),
				Summary:      acp.PatchValue(nonNil(compaction.Summary)),
				Error:        nullableString(compaction.Error),
				Meta:         metaPatch(compaction.Meta),
			})
		case KindUnknown:
			var index int
			if json.Unmarshal([]byte(ref.ID), &index) == nil && index < len(s.Unknown) {
				history = append(history, s.Unknown[index])
			}
		}
		// The cursors anchored to the entity follow it.
		history = append(history, cursors[ref]...)
	}
	return history
}

// cursorsByEntity returns the replay updates of the cursors that a method
// accepts, by their entity, in cursor ID order. A cursor whose entity the
// Store does not hold is left out: a Client could not place it.
func (s *Session) cursorsByEntity() map[EntityRef][]acp.SessionUpdate {
	updates := map[EntityRef][]acp.SessionUpdate{}
	for _, cursorID := range slices.Sorted(maps.Keys(s.Cursors)) {
		cursor := s.Cursors[cursorID]
		ref, _, ok := cursor.Entity()
		if !ok || cursor.Capabilities == nil {
			continue
		}
		update := &acp.CursorUpdate{
			CursorID:     cursor.ID,
			Capabilities: acp.PatchValue(*cursor.Capabilities),
			Anchor:       acp.PatchValue(cursor.Anchor),
			Meta:         metaPatch(cursor.Meta),
		}
		if len(cursor.Meta) > 0 {
			// The first update of a cursor carries its anchor.
			updates[ref] = append(updates[ref], &acp.CursorUpdate{CursorID: cursor.ID, Anchor: acp.PatchValue(cursor.Anchor), Meta: acp.PatchNull[acp.Meta]()})
		}
		updates[ref] = append(updates[ref], update)
	}
	return updates
}

// nullableString returns null for an unset value.
func nullableString[T ~string](value T) acp.Patch[T] {
	if value == "" {
		return acp.PatchNull[T]()
	}
	return acp.PatchValue(value)
}

// Current returns the session's current values that a resume sends again
// after any replay, and that History leaves out: a session_info_update,
// and a usage_update when usage was reported. The session info is a full
// snapshot: a title or update time that is unset is null, so that it
// clears a value the Client may hold. Metadata is reset first, as in
// History.
func (s *Session) Current() []acp.SessionUpdate {
	var current []acp.SessionUpdate
	info := &acp.SessionInfoUpdate{Title: nullableString(s.Title), UpdatedAt: nullableString(s.UpdatedAt)}
	if len(s.InfoMeta) > 0 {
		current = append(current, &acp.SessionInfoUpdate{Meta: acp.PatchNull[acp.Meta]()})
		info.Meta = acp.PatchValue(s.InfoMeta)
	}
	current = append(current, info)
	if s.Usage != nil {
		usage := &acp.UsageUpdate{Used: s.Usage.Used, Size: s.Usage.Size, Cost: nullablePointer(s.Usage.Cost)}
		if len(s.Usage.Meta) > 0 {
			current = append(current, &acp.UsageUpdate{Used: s.Usage.Used, Size: s.Usage.Size, Meta: acp.PatchNull[acp.Meta]()})
			usage.Meta = acp.PatchValue(s.Usage.Meta)
		}
		current = append(current, usage)
	}
	return current
}

// nullablePointer returns null for nil.
func nullablePointer[T any](value *T) acp.Patch[T] {
	if value == nil {
		return acp.PatchNull[T]()
	}
	return acp.PatchValue(*value)
}

// metaPatch returns null for no metadata.
func metaPatch(meta acp.Meta) acp.Patch[acp.Meta] {
	if len(meta) == 0 {
		return acp.PatchNull[acp.Meta]()
	}
	return acp.PatchValue(meta)
}

// nonNil returns an empty slice for nil, so that a replayed entity sets its
// content to [] rather than leaving content the Client may hold.
func nonNil[T any](values []T) []T {
	if values == nil {
		return []T{}
	}
	return slices.Clip(values)
}
