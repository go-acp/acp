package client

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/go-acp/acp"
)

// ErrPermissionNotPending is returned by [PermissionQueue.Select] and
// [PermissionQueue.Dismiss] for a request that is not pending: it was
// answered, or the Agent withdrew it.
var ErrPermissionNotPending = errors.New("acp: the permission request is not pending")

// PermissionQueue holds the permission requests of an interactive Client
// until the user answers them. It implements the rules of the spec that
// every such Client needs:
//
//   - A request stays pending until the user selects one of its options,
//     the Client dismisses it, or the Agent withdraws it with
//     $/cancel_request. A withdrawn request leaves the queue at once, and
//     the SDK answers it with the cancelled outcome.
//   - An answer must name an option of the request, and a request is
//     answered once.
//
// Use it from a Handler, and show [PermissionQueue.Pending] in the
// UI:
//
//	func (h *handler) RequestPermission(ctx context.Context, r *acp.RequestPermissionRequest) (*acp.RequestPermissionResponse, error) {
//		return h.permissions.RequestPermission(ctx, r)
//	}
//
//	// When the user clicks an option:
//	err := h.permissions.Select(pending.ID, option.OptionID)
//
// The zero value is ready to use. It is safe for concurrent use.
type PermissionQueue struct {
	mutex   sync.Mutex
	lastID  uint64
	pending []*pendingPermission
	// changed is closed and replaced on every change.
	changed chan struct{}
}

// PendingPermission is a permission request that waits for an answer.
type PendingPermission struct {
	// ID identifies the request in its queue. IDs increase and are not
	// reused.
	ID uint64
	// Request is the request as received. Do not change it.
	Request *acp.RequestPermissionRequest
	// Received is when the request entered the queue.
	Received time.Time
}

type pendingPermission struct {
	PendingPermission
	// answer receives the one answer. It has room for it, so the answer
	// never waits for RequestPermission.
	answer chan *acp.RequestPermissionResponse
}

// RequestPermission adds request to the queue and waits until it is
// answered or ctx ends. It implements [Handler.RequestPermission]:
// when the Agent withdraws the request, ctx ends, the request leaves the
// queue, and RequestPermission returns ctx.Err(), which the SDK answers
// with the cancelled outcome.
func (q *PermissionQueue) RequestPermission(ctx context.Context, request *acp.RequestPermissionRequest) (*acp.RequestPermissionResponse, error) {
	q.mutex.Lock()
	q.lastID++
	entry := &pendingPermission{
		PendingPermission: PendingPermission{ID: q.lastID, Request: request, Received: time.Now()},
		answer:            make(chan *acp.RequestPermissionResponse, 1),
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
			// Answered at the same time: the answer wins, as it was
			// taken from the queue first.
			return <-entry.answer, nil
		}
		return nil, ctx.Err()
	}
}

// Pending returns the pending requests in the order of their calls to
// RequestPermission. Each request runs in its own goroutine, so two
// requests that arrive at the same time can be in either order.
func (q *PermissionQueue) Pending() []PendingPermission {
	q.mutex.Lock()
	defer q.mutex.Unlock()
	pending := make([]PendingPermission, 0, len(q.pending))
	for _, entry := range q.pending {
		pending = append(pending, entry.PendingPermission)
	}
	return pending
}

// Select answers the request with the user's choice. optionID must name
// one of the request's options.
func (q *PermissionQueue) Select(id uint64, optionID acp.PermissionOptionID) error {
	q.mutex.Lock()
	defer q.mutex.Unlock()
	index := q.indexLocked(id)
	if index < 0 {
		return ErrPermissionNotPending
	}
	entry := q.pending[index]
	if !slices.ContainsFunc(entry.Request.Options, func(option acp.PermissionOption) bool { return option.OptionID == optionID }) {
		return fmt.Errorf("acp: optionId %q is not an option of the permission request", optionID)
	}
	q.removeLocked(id)
	entry.answer <- &acp.RequestPermissionResponse{Outcome: &acp.SelectedPermissionOutcome{OptionID: optionID}}
	return nil
}

// Dismiss answers the request with the cancelled outcome. The spec lets a
// Client do this for a request that it knows belongs to work it
// cancelled, without waiting for $/cancel_request. To reject an
// operation, select one of the request's reject options instead.
func (q *PermissionQueue) Dismiss(id uint64) error {
	q.mutex.Lock()
	defer q.mutex.Unlock()
	entry := q.removeLocked(id)
	if entry == nil {
		return ErrPermissionNotPending
	}
	entry.answer <- &acp.RequestPermissionResponse{Outcome: &acp.CancelledPermissionOutcome{}}
	return nil
}

// Changed returns a channel that is closed at the next change of the
// pending requests. To follow the queue, get the channel, read Pending,
// then wait for the channel, and repeat.
//
// One loop can follow the queue and a state.Store together:
//
//	for {
//		storeChanged, queueChanged := store.Changed(), queue.Changed()
//		render(store.Session(id), queue.Pending())
//		select {
//		case <-storeChanged:
//		case <-queueChanged:
//		case <-ctx.Done():
//			return
//		}
//	}
func (q *PermissionQueue) Changed() <-chan struct{} {
	q.mutex.Lock()
	defer q.mutex.Unlock()
	if q.changed == nil {
		q.changed = make(chan struct{})
	}
	return q.changed
}

func (q *PermissionQueue) indexLocked(id uint64) int {
	return slices.IndexFunc(q.pending, func(entry *pendingPermission) bool { return entry.ID == id })
}

// removeLocked removes the request and returns it, or returns nil when it
// is not pending.
func (q *PermissionQueue) removeLocked(id uint64) *pendingPermission {
	index := q.indexLocked(id)
	if index < 0 {
		return nil
	}
	entry := q.pending[index]
	q.pending = slices.Delete(q.pending, index, index+1)
	q.notifyLocked()
	return entry
}

func (q *PermissionQueue) notifyLocked() {
	if q.changed != nil {
		close(q.changed)
	}
	q.changed = make(chan struct{})
}
