package client

import (
	"context"
	"encoding/json/jsontext"
	"errors"
	"slices"
	"sync"
	"time"

	"github.com/go-acp/acp"
)

var ErrElicitationNotPending = errors.New("acp: the elicitation is not pending")

type ElicitationQueue struct {
	mutex   sync.Mutex
	lastID  uint64
	pending []*pendingElicitation

	awaiting []PendingElicitation

	changed chan struct{}
}

type PendingElicitation struct {
	ID uint64

	Request *acp.CreateElicitationRequest

	Received time.Time
}

type pendingElicitation struct {
	PendingElicitation

	answer chan *acp.CreateElicitationResponse
}

func (q *ElicitationQueue) CreateElicitation(ctx context.Context, request *acp.CreateElicitationRequest) (*acp.CreateElicitationResponse, error) {
	q.mutex.Lock()
	q.lastID++
	entry := &pendingElicitation{
		PendingElicitation: PendingElicitation{ID: q.lastID, Request: request, Received: time.Now()},
		answer:             make(chan *acp.CreateElicitationResponse, 1),
	}
	q.pending = append(q.pending, entry)
	q.notifyLocked()
	q.mutex.Unlock()
	select {
	case response := <-entry.answer:
		return response, nil
	case <-ctx.Done():
		q.mutex.Lock()
		removed := q.removeLocked(entry.ID)
		q.mutex.Unlock()
		if removed == nil {

			return <-entry.answer, nil
		}
		return nil, ctx.Err()
	}
}

func (q *ElicitationQueue) CompleteElicitation(_ context.Context, notification *acp.CompleteElicitationNotification) {
	q.Forget(notification.ElicitationID)
}

func (q *ElicitationQueue) Pending() []PendingElicitation {
	q.mutex.Lock()
	defer q.mutex.Unlock()
	pending := make([]PendingElicitation, 0, len(q.pending))
	for _, entry := range q.pending {
		pending = append(pending, entry.PendingElicitation)
	}
	return pending
}

func (q *ElicitationQueue) Awaiting() []PendingElicitation {
	q.mutex.Lock()
	defer q.mutex.Unlock()
	return slices.Clone(q.awaiting)
}

func (q *ElicitationQueue) Accept(id uint64, content map[string]jsontext.Value) error {
	q.mutex.Lock()
	defer q.mutex.Unlock()
	index := q.indexLocked(id)
	if index < 0 {
		return ErrElicitationNotPending
	}
	entry := q.pending[index]
	if entry.Request.Mode == acp.ElicitationModeForm {
		if err := acp.ValidateElicitationContent(entry.Request.RequestedSchema, content); err != nil {
			return err
		}
	}
	q.removeLocked(id)
	if entry.Request.Mode == acp.ElicitationModeURL && entry.Request.ElicitationID != "" {
		q.awaiting = append(q.awaiting, entry.PendingElicitation)
	}
	entry.answer <- &acp.CreateElicitationResponse{Action: acp.ElicitationActionAccept, Content: content}
	return nil
}

func (q *ElicitationQueue) Decline(id uint64) error {
	return q.answer(id, acp.ElicitationActionDecline)
}

func (q *ElicitationQueue) Cancel(id uint64) error {
	return q.answer(id, acp.ElicitationActionCancel)
}

func (q *ElicitationQueue) answer(id uint64, action acp.ElicitationAction) error {
	q.mutex.Lock()
	defer q.mutex.Unlock()
	entry := q.removeLocked(id)
	if entry == nil {
		return ErrElicitationNotPending
	}
	entry.answer <- &acp.CreateElicitationResponse{Action: action}
	return nil
}

func (q *ElicitationQueue) Forget(elicitationID acp.ElicitationID) {
	q.removeAwaiting(func(entry PendingElicitation) bool { return entry.Request.ElicitationID == elicitationID })
}

func (q *ElicitationQueue) ForgetSession(sessionID acp.SessionID) {
	q.removeAwaiting(func(entry PendingElicitation) bool { return entry.Request.SessionID == sessionID })
}

func (q *ElicitationQueue) removeAwaiting(match func(PendingElicitation) bool) {
	q.mutex.Lock()
	defer q.mutex.Unlock()
	count := len(q.awaiting)
	q.awaiting = slices.DeleteFunc(slices.Clone(q.awaiting), match)
	if len(q.awaiting) != count {
		q.notifyLocked()
	}
}

func (q *ElicitationQueue) Changed() <-chan struct{} {
	q.mutex.Lock()
	defer q.mutex.Unlock()
	if q.changed == nil {
		q.changed = make(chan struct{})
	}
	return q.changed
}

func (q *ElicitationQueue) indexLocked(id uint64) int {
	return slices.IndexFunc(q.pending, func(entry *pendingElicitation) bool { return entry.ID == id })
}

func (q *ElicitationQueue) removeLocked(id uint64) *pendingElicitation {
	index := q.indexLocked(id)
	if index < 0 {
		return nil
	}
	entry := q.pending[index]
	q.pending = slices.Delete(q.pending, index, index+1)
	q.notifyLocked()
	return entry
}

func (q *ElicitationQueue) notifyLocked() {
	if q.changed != nil {
		close(q.changed)
	}
	q.changed = make(chan struct{})
}
