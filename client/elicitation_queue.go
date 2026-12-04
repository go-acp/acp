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

// ErrElicitationNotPending is returned by the answers of an
// [ElicitationQueue] for an elicitation that is not pending: it was
// answered, or the Agent withdrew it.
var ErrElicitationNotPending = errors.New("acp: the elicitation is not pending")

// ElicitationQueue holds the elicitations of an interactive Client until
// the user answers them. It implements [ElicitationHandler] and the rules
// of the spec that every such Client needs:
//
//   - An elicitation stays pending until the user accepts, declines or
//     cancels it, or the Agent withdraws it with $/cancel_request. A
//     withdrawn elicitation leaves the queue at once, and the SDK answers
//     it with the cancel action.
//   - An elicitation is answered once. The content of an accepted form is
//     checked with [acp.ValidateElicitationContent].
//   - An accepted URL elicitation waits in [ElicitationQueue.Awaiting]
//     until the Agent sends elicitation/complete for its elicitationId.
//     Unknown and completed IDs are ignored. The Agent may never send it,
//     so the user can give up with [ElicitationQueue.Forget], and a Client
//     calls [ElicitationQueue.ForgetSession] after a session closes.
//
// Use it as the Handler's elicitation methods:
//
//	func (h *handler) CreateElicitation(ctx context.Context, r *acp.CreateElicitationRequest) (*acp.CreateElicitationResponse, error) {
//		return h.elicitations.CreateElicitation(ctx, r)
//	}
//
//	func (h *handler) CompleteElicitation(ctx context.Context, n *acp.CompleteElicitationNotification) {
//		h.elicitations.CompleteElicitation(ctx, n)
//	}
//
// The zero value is ready to use. It is safe for concurrent use.
type ElicitationQueue struct {
	mutex   sync.Mutex
	lastID  uint64
	pending []*pendingElicitation
	// awaiting are the accepted URL elicitations.
	awaiting []PendingElicitation
	// changed is closed and replaced on every change.
	changed chan struct{}
}

// PendingElicitation is an elicitation that waits for the user, or an
// accepted URL elicitation that waits for elicitation/complete.
type PendingElicitation struct {
	// ID identifies the elicitation in its queue. IDs increase and are not
	// reused.
	ID uint64
	// Request is the request as received. Do not change it.
	Request *acp.CreateElicitationRequest
	// Received is when the request entered the queue.
	Received time.Time
}

type pendingElicitation struct {
	PendingElicitation
	// answer receives the one answer. It has room for it, so the answer
	// never waits for CreateElicitation.
	answer chan *acp.CreateElicitationResponse
}

// CreateElicitation adds request to the queue and waits until it is
// answered or ctx ends. It implements [ElicitationHandler]: when the
// Agent withdraws the request, ctx ends, the request leaves the queue,
// and CreateElicitation returns ctx.Err(), which the SDK answers with the
// cancel action.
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
			// Answered at the same time: the answer wins, as it was taken
			// from the queue first.
			return <-entry.answer, nil
		}
		return nil, ctx.Err()
	}
}

// CompleteElicitation implements [ElicitationHandler]: it removes the
// accepted URL elicitation with the notification's elicitationId. It
// ignores an unknown or completed ID, as the spec requires.
func (q *ElicitationQueue) CompleteElicitation(_ context.Context, notification *acp.CompleteElicitationNotification) {
	q.Forget(notification.ElicitationID)
}

// Pending returns the elicitations that wait for the user, in the order
// of their calls to CreateElicitation.
func (q *ElicitationQueue) Pending() []PendingElicitation {
	q.mutex.Lock()
	defer q.mutex.Unlock()
	pending := make([]PendingElicitation, 0, len(q.pending))
	for _, entry := range q.pending {
		pending = append(pending, entry.PendingElicitation)
	}
	return pending
}

// Awaiting returns the accepted URL elicitations that wait for
// elicitation/complete, in the order of their acceptance.
func (q *ElicitationQueue) Awaiting() []PendingElicitation {
	q.mutex.Lock()
	defer q.mutex.Unlock()
	return slices.Clone(q.awaiting)
}

// Accept answers the elicitation with the accept action. For a form,
// content holds the answered properties, and it must pass
// [acp.ValidateElicitationContent]; an invalid content leaves the
// elicitation pending. For a URL elicitation, accept means consent to
// open the URL, content is usually nil, and the elicitation moves to
// [ElicitationQueue.Awaiting].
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

// Decline answers the elicitation with the decline action: the user
// refused.
func (q *ElicitationQueue) Decline(id uint64) error {
	return q.answer(id, acp.ElicitationActionDecline)
}

// Cancel answers the elicitation with the cancel action: the user
// dismissed it without a choice.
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

// Forget removes an accepted URL elicitation from Awaiting, for a user who
// gives up on it. Unknown IDs are ignored.
func (q *ElicitationQueue) Forget(elicitationID acp.ElicitationID) {
	q.removeAwaiting(func(entry PendingElicitation) bool { return entry.Request.ElicitationID == elicitationID })
}

// ForgetSession removes the accepted URL elicitations of a session, for a
// session that closed: the spec asks a Client to dismiss elicitation UI
// for a closed session. The Agent withdraws the pending ones itself.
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

// Changed returns a channel that is closed at the next change of Pending
// or Awaiting. Follow it as [PermissionQueue.Changed] shows.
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

// removeLocked removes the pending elicitation and returns it, or returns
// nil when it is not pending.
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
