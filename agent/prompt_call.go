package agent

import (
	"context"
	"errors"
	"sync/atomic"

	"github.com/go-acp/acp"
	"github.com/go-acp/acp/internal/acprpc"
	"github.com/go-acp/acp/internal/jsonrpc"
)

type PromptCall struct {
	request *acp.PromptRequest

	session *agentSession
	ctx     context.Context
	reply   jsonrpc.Reply

	state atomic.Int32

	number atomic.Uint64
}

const (
	promptPending int32 = iota
	promptCommitted
	promptAnswered
)

func (p *PromptCall) Commit() error {
	if p.state.CompareAndSwap(promptPending, promptCommitted) || p.state.Load() == promptCommitted {

		p.insertionNumber()
		return nil
	}
	return ErrWithdrawn
}

func (p *PromptCall) insertionNumber() uint64 {
	if number := p.number.Load(); number != 0 {
		return number
	}
	p.number.CompareAndSwap(0, p.session.beginInsert())
	return p.number.Load()
}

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

func (p *PromptCall) Request() *acp.PromptRequest {
	return p.request
}

func (p *PromptCall) Session() Session {
	return p.session
}

func (p *PromptCall) Context() context.Context {
	return p.ctx
}

func (p *PromptCall) Answered() bool {
	return p.state.Load() == promptAnswered
}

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
