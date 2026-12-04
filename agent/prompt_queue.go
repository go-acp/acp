package agent

import (
	"context"
	"errors"
	"maps"
	"slices"
	"sync"

	"github.com/go-acp/acp"
	"github.com/go-acp/acp/internal/acprpc"
)

// ErrWithdrawn is returned when a prompt is answered already: the SDK
// withdrew it because the Client cancelled it, cancelled the session's
// work, or closed the session, or an earlier Insert or Reject answered it.
// [QueuedPrompt] and [PromptCall] methods return it.
var ErrWithdrawn = errors.New("acp: the prompt was withdrawn")

// PromptQueue holds the prompts of each session in receive order until the
// Agent inserts them. It implements the rules of the spec that every
// Agent needs:
//
//   - Held prompts are inserted in receive order: the Agent takes them with
//     Next, one at a time.
//   - session/cancel and session/close withdraw the held prompts received
//     before them and answer them with -32800. $/cancel_request withdraws
//     one prompt.
//   - A retry with an idempotency key that is already inserted gets the
//     same messageId, without a second insertion. A retry of a prompt that
//     is still held shares the outcome of the first request.
//
// Use it from an Agent:
//
//	func (a *agent) Prompt(ctx context.Context, call *agent.PromptCall) { a.queue.Add(call) }
//	func (a *agent) Cancel(ctx context.Context, n *acp.CancelSessionNotification) {
//		a.queue.Cancel(n.SessionID)
//		a.stopForegroundWork(n.SessionID)
//	}
//
// and take prompts in one goroutine per session:
//
//	for {
//		prompt, err := a.queue.Next(ctx, sessionID)
//		if err != nil {
//			return err
//		}
//		messageID := newMessageID()
//		if err := prompt.Insert(ctx, messageID); err != nil {
//			continue // withdrawn
//		}
//		a.runTurn(ctx, prompt.Request(), messageID) // running ... idle
//	}
//
// The zero value is ready to use.
type PromptQueue struct {
	// LookupKey finds a message that the Agent inserted with an
	// idempotency key earlier, for example before a restart, in its own
	// message store. It runs in receive order and must be fast. When it is
	// nil, keys are recognized only while the PromptQueue holds them, which
	// is the minimum the spec requires for messages that are not retained.
	LookupKey func(ctx context.Context, sessionID acp.SessionID, key acp.IdempotencyKey) (acp.MessageID, bool, error)
	// NoUserMessage turns off the user_message update that Insert sends.
	// Set it when the Agent reports the user message itself, for example
	// as its runtime recorded it.
	NoUserMessage bool

	mutex    sync.Mutex
	sessions map[acp.SessionID]*promptInbox
}

type promptInbox struct {
	queue []*QueuedPrompt
	// unanswered are all prompts that are not answered, whether queued or
	// taken with Next, with or without a key.
	unanswered map[*QueuedPrompt]struct{}
	keys       map[acp.IdempotencyKey]*keyEntry
	closed     bool
	// wake is closed and replaced when the queue changes.
	wake chan struct{}
}

type keyEntry struct {
	messageID acp.MessageID // set once inserted
	pending   *QueuedPrompt // the held prompt, until it is answered
}

// QueuedPrompt is a prompt that the Agent took from a PromptQueue.
type QueuedPrompt struct {
	queue   *PromptQueue
	inbox   *promptInbox
	session acp.SessionID
	call    *PromptCall
	// retries are later requests with the same key, answered together.
	retries   []*PromptCall
	committed bool
	answered  bool
}

// Request returns the prompt request.
func (p *QueuedPrompt) Request() *acp.PromptRequest {
	return p.call.request
}

// Session returns the session of the prompt.
func (p *QueuedPrompt) Session() Session {
	return p.call.session
}

// Context returns the context of the first request: it ends when the
// Client withdraws that request with $/cancel_request, when the prompt is
// answered, or when the connection ends. Answer the prompt through the
// QueuedPrompt, not its requests, so that retries share the outcome.
func (p *QueuedPrompt) Context() context.Context {
	return p.call.Context()
}

func (q *PromptQueue) inbox(sessionID acp.SessionID) *promptInbox {
	if q.sessions == nil {
		q.sessions = map[acp.SessionID]*promptInbox{}
	}
	inbox := q.sessions[sessionID]
	if inbox == nil {
		inbox = &promptInbox{
			unanswered: map[*QueuedPrompt]struct{}{},
			keys:       map[acp.IdempotencyKey]*keyEntry{},
			wake:       make(chan struct{}),
		}
		q.sessions[sessionID] = inbox
	}
	return inbox
}

func (inbox *promptInbox) signal() {
	close(inbox.wake)
	inbox.wake = make(chan struct{})
}

// Add holds a prompt. Call it from [PromptHandler.Prompt].
func (q *PromptQueue) Add(call *PromptCall) {
	sessionID := call.request.SessionID
	key := call.request.IdempotencyKey
	if key != "" && q.LookupKey != nil {
		q.mutex.Lock()
		_, known := q.inbox(sessionID).keys[key]
		q.mutex.Unlock()
		if !known {
			messageID, found, err := q.LookupKey(call.Context(), sessionID, key)
			if err != nil {
				_ = call.Reject(err)
				return
			}
			if found {
				// An earlier insertion: no new turn.
				_ = call.answer(&acp.PromptResponse{MessageID: messageID}, nil)
				return
			}
		}
	}
	q.mutex.Lock()
	inbox := q.inbox(sessionID)
	if inbox.closed {
		q.mutex.Unlock()
		_ = call.Reject(acprpc.ErrRequestCancelled)
		return
	}
	if key != "" {
		if entry := inbox.keys[key]; entry != nil {
			if entry.messageID != "" {
				q.mutex.Unlock()
				// A retry of an inserted prompt: same messageId, no insertion.
				_ = call.answer(&acp.PromptResponse{MessageID: entry.messageID}, nil)
				return
			}
			// A retry of a held prompt: answered with the same outcome.
			entry.pending.retries = append(entry.pending.retries, call)
			if entry.pending.committed {
				_ = call.Commit()
			}
			q.mutex.Unlock()
			q.watch(call, entry.pending)
			return
		}
	}
	prompt := &QueuedPrompt{queue: q, inbox: inbox, session: sessionID, call: call}
	if key != "" {
		inbox.keys[key] = &keyEntry{pending: prompt}
	}
	inbox.queue = append(inbox.queue, prompt)
	inbox.unanswered[prompt] = struct{}{}
	inbox.signal()
	q.mutex.Unlock()
	q.watch(call, prompt)
}

// watch withdraws the prompt when the request's context ends before an
// answer: $/cancel_request, or the end of the connection.
func (q *PromptQueue) watch(call *PromptCall, prompt *QueuedPrompt) {
	context.AfterFunc(call.Context(), func() {
		q.mutex.Lock()
		defer q.mutex.Unlock()
		if prompt.answered || prompt.committed || call.Answered() {
			return
		}
		q.withdrawLocked(prompt)
	})
}

// Next waits for the next held prompt of the session, in receive order. It
// returns ErrSessionClosed after Close for the session.
func (q *PromptQueue) Next(ctx context.Context, sessionID acp.SessionID) (*QueuedPrompt, error) {
	for {
		q.mutex.Lock()
		inbox := q.inbox(sessionID)
		if inbox.closed {
			q.mutex.Unlock()
			return nil, ErrSessionClosed
		}
		if len(inbox.queue) > 0 {
			prompt := inbox.queue[0]
			inbox.queue = inbox.queue[1:]
			q.mutex.Unlock()
			return prompt, nil
		}
		wake := inbox.wake
		q.mutex.Unlock()
		select {
		case <-wake:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

// TryNext returns the next held prompt of the session without waiting. An
// Agent that steers its current work with new input uses it.
func (q *PromptQueue) TryNext(sessionID acp.SessionID) (*QueuedPrompt, bool) {
	q.mutex.Lock()
	defer q.mutex.Unlock()
	inbox := q.inbox(sessionID)
	if inbox.closed || len(inbox.queue) == 0 {
		return nil, false
	}
	prompt := inbox.queue[0]
	inbox.queue = inbox.queue[1:]
	return prompt, true
}

// Len returns the number of held prompts of the session.
func (q *PromptQueue) Len(sessionID acp.SessionID) int {
	q.mutex.Lock()
	defer q.mutex.Unlock()
	return len(q.inbox(sessionID).queue)
}

// Cancel withdraws the session's prompts that are not committed, including
// prompts the Agent took with Next and did not insert yet, and answers
// them with -32800. Call it from [PromptHandler.Cancel]: it then covers exactly
// the prompts received before session/cancel.
func (q *PromptQueue) Cancel(sessionID acp.SessionID) {
	q.mutex.Lock()
	defer q.mutex.Unlock()
	q.cancelLocked(q.inbox(sessionID))
}

// Close withdraws the session's prompts like Cancel and closes the
// session's queue: Next returns ErrSessionClosed and Add answers -32800.
// Call it from [Agent.CloseSession]. A later session/resume can use the
// session again after Reopen.
func (q *PromptQueue) Close(sessionID acp.SessionID) {
	q.mutex.Lock()
	defer q.mutex.Unlock()
	inbox := q.inbox(sessionID)
	q.cancelLocked(inbox)
	inbox.closed = true
	inbox.signal()
}

// Reopen opens a session's queue again after Close, for a resumed
// session. Keys of inserted prompts are kept.
func (q *PromptQueue) Reopen(sessionID acp.SessionID) {
	q.mutex.Lock()
	defer q.mutex.Unlock()
	inbox := q.inbox(sessionID)
	inbox.closed = false
	inbox.signal()
}

// Forget drops everything the queue holds for a session, including the
// keys of inserted prompts. Call it when the Agent discards the session.
func (q *PromptQueue) Forget(sessionID acp.SessionID) {
	q.mutex.Lock()
	defer q.mutex.Unlock()
	if inbox := q.sessions[sessionID]; inbox != nil {
		q.cancelLocked(inbox)
		inbox.closed = true
		inbox.signal()
		delete(q.sessions, sessionID)
	}
}

func (q *PromptQueue) cancelLocked(inbox *promptInbox) {
	// Withdraw from a copy: withdrawing changes the queue and the set.
	for prompt := range maps.Clone(inbox.unanswered) {
		if !prompt.committed {
			q.withdrawLocked(prompt)
		}
	}
	inbox.signal()
}

// withdrawLocked answers a prompt and its retries with -32800 and frees
// its key. The mutex must be held.
func (q *PromptQueue) withdrawLocked(prompt *QueuedPrompt) {
	if prompt.answered {
		return
	}
	prompt.forgetLocked()
	for _, call := range append([]*PromptCall{prompt.call}, prompt.retries...) {
		_ = call.Reject(acprpc.ErrRequestCancelled)
	}
}

// forgetLocked marks the prompt answered and removes it from the inbox.
// The key entry is removed too; Insert records it again as inserted. The
// mutex must be held.
func (p *QueuedPrompt) forgetLocked() {
	p.answered = true
	p.inbox.queue = slices.DeleteFunc(p.inbox.queue, func(queued *QueuedPrompt) bool { return queued == p })
	delete(p.inbox.unanswered, p)
	if key := p.call.request.IdempotencyKey; key != "" {
		if entry := p.inbox.keys[key]; entry != nil && entry.pending == p {
			delete(p.inbox.keys, key)
		}
	}
}

// Commit marks the point after which the prompt is not withdrawn, by the
// queue or by the SDK on session/close. Call it before a step that inserts
// the message and cannot be undone, such as handing it to a runtime. After
// Commit, call Insert or Reject.
func (p *QueuedPrompt) Commit() error {
	p.queue.mutex.Lock()
	defer p.queue.mutex.Unlock()
	if p.answered {
		return ErrWithdrawn
	}
	if err := p.call.Commit(); err != nil {
		// The SDK already answered the call, for example on session/close.
		p.forgetLocked()
		return err
	}
	p.committed = true
	for _, retry := range p.retries {
		_ = retry.Commit()
	}
	return nil
}

// Insert reports that the message was inserted with messageID: it answers
// the request and its retries, records the idempotency key, and sends the
// user_message update with the prompt content (unless NoUserMessage). The
// answer and the update are queued together, so a session/close cannot
// come between them. It returns ErrWithdrawn for a withdrawn prompt.
func (p *QueuedPrompt) Insert(ctx context.Context, messageID acp.MessageID) error {
	if messageID == "" {
		return errors.New("acp: Insert needs a messageId")
	}
	// The number comes before the insertion: a session/cancel after this
	// point cancels the prompt's turn.
	number := p.call.insertionNumber()
	p.queue.mutex.Lock()
	if p.answered {
		p.queue.mutex.Unlock()
		return ErrWithdrawn
	}
	p.forgetLocked()
	var wait func(context.Context) error
	var err error
	if p.queue.NoUserMessage {
		err = p.call.Insert(messageID)
	} else {
		wait, err = p.call.insertAndReport(messageID, &acp.UserMessage{
			MessageID: messageID,
			Content:   acp.PatchValue(p.call.request.Prompt),
		})
	}
	if err == nil {
		// Record the key only for an inserted message: a retry gets its
		// messageId.
		if key := p.call.request.IdempotencyKey; key != "" {
			p.inbox.keys[key] = &keyEntry{messageID: messageID}
		}
	}
	for _, retry := range p.retries {
		// A retry shares the insertion of the first request.
		retry.number.Store(number)
		_ = retry.Insert(messageID)
	}
	p.queue.mutex.Unlock()
	if err != nil {
		return err
	}
	if wait == nil {
		return nil
	}
	return waitQueued(ctx, wait)
}

// Reject answers the request and its retries with an error: the message
// was not inserted, and the idempotency key stays unused.
func (p *QueuedPrompt) Reject(err error) error {
	if err == nil {
		return errors.New("acp: Reject needs an error")
	}
	p.queue.mutex.Lock()
	defer p.queue.mutex.Unlock()
	if p.answered {
		return ErrWithdrawn
	}
	p.forgetLocked()
	rejectErr := p.call.Reject(err)
	for _, retry := range p.retries {
		_ = retry.Reject(err)
	}
	return rejectErr
}
