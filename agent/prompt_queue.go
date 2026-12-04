package agent

import (
	"cmp"
	"context"
	"errors"
	"maps"
	"slices"
	"sync"

	"github.com/go-acp/acp"
	"github.com/go-acp/acp/internal/acprpc"
)

var ErrWithdrawn = errors.New("acp: the prompt was withdrawn")

type PromptQueue struct {
	LookupKey func(ctx context.Context, sessionID acp.SessionID, key acp.IdempotencyKey) (acp.MessageID, bool, error)

	NoUserMessage bool

	mutex    sync.Mutex
	sessions map[acp.SessionID]*promptInbox
}

type promptInbox struct {
	queue []*QueuedPrompt

	unanswered map[*QueuedPrompt]struct{}
	keys       map[acp.IdempotencyKey]*keyEntry
	closed     bool
	failed     bool

	wake chan struct{}
}

type keyEntry struct {
	messageID acp.MessageID
	pending   *QueuedPrompt
}

type QueuedPrompt struct {
	queue   *PromptQueue
	inbox   *promptInbox
	session acp.SessionID
	call    *PromptCall

	retries   []*PromptCall
	committed bool
	answered  bool
	settling  bool
	settled   chan struct{}
}

func (p *QueuedPrompt) Request() *acp.PromptRequest {
	return p.call.request
}

func (p *QueuedPrompt) Session() Session {
	return p.call.session
}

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

				_ = call.answer(&acp.PromptResponse{MessageID: entry.messageID}, nil)
				return
			}

			entry.pending.retries = append(entry.pending.retries, call)
			if entry.pending.committed {
				_ = call.Commit()
			}
			q.mutex.Unlock()
			q.watch(call, entry.pending)
			return
		}
	}
	if inbox.failed {
		q.mutex.Unlock()
		_ = call.Reject(errLoopEnded)
		return
	}
	prompt := &QueuedPrompt{queue: q, inbox: inbox, session: sessionID, call: call, settled: make(chan struct{})}
	if key != "" {
		inbox.keys[key] = &keyEntry{pending: prompt}
	}
	inbox.queue = append(inbox.queue, prompt)
	inbox.unanswered[prompt] = struct{}{}
	inbox.signal()
	q.mutex.Unlock()
	q.watch(call, prompt)
}

func (q *PromptQueue) watch(call *PromptCall, prompt *QueuedPrompt) {
	context.AfterFunc(call.Context(), func() {
		q.mutex.Lock()
		defer q.mutex.Unlock()
		if prompt.answered || prompt.committed || call.Answered() {
			return
		}
		q.rejectLocked(prompt, acprpc.ErrRequestCancelled)
	})
}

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

func (q *PromptQueue) Len(sessionID acp.SessionID) int {
	q.mutex.Lock()
	defer q.mutex.Unlock()
	return len(q.inbox(sessionID).queue)
}

func (q *PromptQueue) Cancel(sessionID acp.SessionID) {
	q.mutex.Lock()
	defer q.mutex.Unlock()
	q.cancelLocked(q.inbox(sessionID))
}

func (q *PromptQueue) Close(sessionID acp.SessionID) {
	q.mutex.Lock()
	defer q.mutex.Unlock()
	inbox := q.inbox(sessionID)
	q.cancelLocked(inbox)
	inbox.closed = true
	inbox.signal()
}

func (q *PromptQueue) Reopen(sessionID acp.SessionID) {
	q.mutex.Lock()
	defer q.mutex.Unlock()
	inbox := q.inbox(sessionID)
	inbox.closed, inbox.failed = false, false
	inbox.signal()
}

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

	q.rejectUncommittedLocked(inbox, acprpc.ErrRequestCancelled)
	inbox.signal()
}

func (q *PromptQueue) rejectUncommittedLocked(inbox *promptInbox, rejection error) {
	for prompt := range maps.Clone(inbox.unanswered) {
		if !prompt.committed {
			q.rejectLocked(prompt, rejection)
		}
	}
}

func (q *PromptQueue) rejectLocked(prompt *QueuedPrompt, rejection error) {
	if prompt.answered {
		return
	}
	prompt.forgetLocked()
	for _, call := range append([]*PromptCall{prompt.call}, prompt.retries...) {
		_ = call.Reject(rejection)
	}
}

func (q *PromptQueue) fail(sessionID acp.SessionID) {
	q.mutex.Lock()
	defer q.mutex.Unlock()
	inbox := q.inbox(sessionID)
	inbox.failed = true
	q.rejectUncommittedLocked(inbox, errLoopEnded)
	inbox.signal()
}

func (q *PromptQueue) takeCommitted(sessionID acp.SessionID) []*QueuedPrompt {
	q.mutex.Lock()
	defer q.mutex.Unlock()
	inbox := q.sessions[sessionID]
	if inbox == nil {
		return nil
	}
	var prompts []*QueuedPrompt
	for prompt := range inbox.unanswered {
		if prompt.committed && !prompt.settling {
			prompt.settling = true
			prompts = append(prompts, prompt)
		}
	}
	slices.SortFunc(prompts, func(a, b *QueuedPrompt) int {
		return cmp.Compare(a.call.number.Load(), b.call.number.Load())
	})
	return prompts
}

func (p *QueuedPrompt) forgetLocked() {
	if !p.answered {
		close(p.settled)
	}
	p.answered = true
	p.inbox.queue = slices.DeleteFunc(p.inbox.queue, func(queued *QueuedPrompt) bool { return queued == p })
	delete(p.inbox.unanswered, p)
	if key := p.call.request.IdempotencyKey; key != "" {
		if entry := p.inbox.keys[key]; entry != nil && entry.pending == p {
			delete(p.inbox.keys, key)
		}
	}
}

func (p *QueuedPrompt) Commit() error {
	p.queue.mutex.Lock()
	defer p.queue.mutex.Unlock()
	if p.answered {
		return ErrWithdrawn
	}
	if err := p.call.Commit(); err != nil {

		p.forgetLocked()
		return err
	}
	p.committed = true
	for _, retry := range p.retries {
		_ = retry.Commit()
	}
	return nil
}

func (p *QueuedPrompt) Insert(ctx context.Context, messageID acp.MessageID) error {
	if messageID == "" {
		return errors.New("acp: Insert needs a messageId")
	}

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

		if key := p.call.request.IdempotencyKey; key != "" {
			p.inbox.keys[key] = &keyEntry{messageID: messageID}
		}
	}
	for _, retry := range p.retries {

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
