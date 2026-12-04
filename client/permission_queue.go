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

var ErrPermissionNotPending = errors.New("acp: the permission request is not pending")

type PermissionQueue struct {
	mutex   sync.Mutex
	lastID  uint64
	pending []*pendingPermission

	changed chan struct{}
}

type PendingPermission struct {
	ID uint64

	Request *acp.RequestPermissionRequest

	Received time.Time
}

type pendingPermission struct {
	PendingPermission

	answer chan *acp.RequestPermissionResponse
}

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

			return <-entry.answer, nil
		}
		return nil, ctx.Err()
	}
}

func (q *PermissionQueue) Pending() []PendingPermission {
	q.mutex.Lock()
	defer q.mutex.Unlock()
	pending := make([]PendingPermission, 0, len(q.pending))
	for _, entry := range q.pending {
		pending = append(pending, entry.PendingPermission)
	}
	return pending
}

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
