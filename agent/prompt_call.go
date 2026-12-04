package agent

import (
	"context"
	"errors"
	"sync/atomic"

	"github.com/go-acp/acp"
	"github.com/go-acp/acp/internal/acprpc"
	"github.com/go-acp/acp/internal/jsonrpc"
)

// PromptCall is one session/prompt request that the Agent must answer
// exactly once: with Insert when it inserted the user message, or with
// Reject before insertion.
type PromptCall struct {
	request *acp.PromptRequest

	session *agentSession
	ctx     context.Context
	reply   jsonrpc.Reply
	// state moves from promptPending to promptCommitted or promptAnswered,
	// and from promptCommitted to promptAnswered, with one atomic step each,
	// so that Commit and the close sweep cannot both win.
	state atomic.Int32
	// number is the insertion number of the prompt in its session, given
	// by Commit or Insert before the insertion, so that a session/cancel
	// after it cancels the prompt's turn. Zero means none yet.
	number atomic.Uint64
}

const (
	promptPending int32 = iota
	promptCommitted
	promptAnswered
)

// Commit marks the point after which the SDK does not answer the call with
// -32800 on session/close: the Agent started an insertion that it cannot
// undo, and will answer with Insert. Call it before such a step.
//
// It returns ErrWithdrawn when the call was already answered, for example
// with -32800 by session/close; then the Agent must not insert.
func (p *PromptCall) Commit() error {
	if p.state.CompareAndSwap(promptPending, promptCommitted) || p.state.Load() == promptCommitted {
		// The insertion can start now: a session/cancel from here on
		// covers it.
		p.insertionNumber()
		return nil
	}
	return ErrWithdrawn
}

// insertionNumber returns the prompt's insertion number, and gives it one
// when it has none.
func (p *PromptCall) insertionNumber() uint64 {
	if number := p.number.Load(); number != 0 {
		return number
	}
	p.number.CompareAndSwap(0, p.session.beginInsert())
	return p.number.Load()
}

// markAnswered moves the call to the answered state, and reports whether
// this call did it.
func (p *PromptCall) markAnswered() bool {
	for {
		current := p.state.Load()
		if current == promptAnswered {
			return false
		}
		if p.state.CompareAndSwap(current, promptAnswered) {
			return true
		}
	}
}

// Request returns the decoded request. The SDK already checked that the
// session is active, that the prompt is not empty, that its content types
// are baseline or advertised, and that the idempotency key has 1 to 255
// characters. Do not change it.
func (p *PromptCall) Request() *acp.PromptRequest {
	return p.request
}

// Session returns the session of the prompt.
func (p *PromptCall) Session() Session {
	return p.session
}

// Context returns a context that ends when the Client withdraws the
// request with $/cancel_request, when the call is answered, or when the
// connection ends.
func (p *PromptCall) Context() context.Context {
	return p.ctx
}

// Answered reports whether the call was answered.
func (p *PromptCall) Answered() bool {
	return p.state.Load() == promptAnswered
}

// Insert answers the request with the messageId of the inserted user
// message. Call it only after insertion, and do not report the user
// message before insertion. It returns [ErrWithdrawn] when the call was
// already answered.
func (p *PromptCall) Insert(messageID acp.MessageID) error {
	if messageID == "" {
		return errors.New("acp: Insert needs a messageId")
	}
	number := p.insertionNumber()
	if err := p.answer(&acp.PromptResponse{MessageID: messageID}, nil); err != nil {
		return err
	}
	p.session.finishInsert(number)
	return nil
}

// insertAndReport answers the call with messageID and queues the
// user_message update, both under the lock that orders them with the close
// response. It returns a function that waits until the update is written.
func (p *PromptCall) insertAndReport(messageID acp.MessageID, update acp.SessionUpdate) (func(context.Context) error, error) {
	if messageID == "" {
		return nil, errors.New("acp: Insert needs a messageId")
	}
	encoded, err := acprpc.EncodeValue(&acp.UpdateSessionNotification{SessionID: p.session.id, Update: update})
	if err != nil {
		return nil, err
	}
	number := p.insertionNumber()
	conn := p.session.conn
	conn.mutex.Lock()
	if !p.markAnswered() {
		conn.mutex.Unlock()
		return nil, ErrWithdrawn
	}
	if record := conn.sessions[p.session.id]; record != nil {
		delete(record.prompts, p)
	}
	wait := func(context.Context) error { return nil }
	if queued, err := p.session.queueUpdateLocked(encoded, update, false); err == nil {
		wait = queued
	}
	err = acprpc.ReplyWith(p.reply, &acp.PromptResponse{MessageID: messageID}, nil)
	conn.mutex.Unlock()
	p.session.finishInsert(number)
	return wait, err
}

// Reject answers the request with an error: the message was not inserted.
// An *Error is sent as it is. A bare [ErrorCode], such as
// ErrorCodeRequestCancelled for a withdrawn prompt, is sent with its
// standard message. Any other error is sent as -32603. It returns
// [ErrWithdrawn] when the call was already answered.
func (p *PromptCall) Reject(err error) error {
	if err == nil {
		return errors.New("acp: Reject needs an error")
	}
	return p.answer(nil, err)
}

func (p *PromptCall) answer(response *acp.PromptResponse, rejection error) error {
	conn := p.session.conn
	conn.mutex.Lock()
	defer conn.mutex.Unlock()
	if !p.markAnswered() {
		return ErrWithdrawn
	}
	if record := conn.sessions[p.session.id]; record != nil {
		delete(record.prompts, p)
	}
	if rejection != nil {
		return acprpc.ReplyWith(p.reply, nil, rejection)
	}
	return acprpc.ReplyWith(p.reply, response, nil)
}
