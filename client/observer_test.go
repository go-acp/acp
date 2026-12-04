package client_test

import (
	"sync"

	"github.com/go-acp/acp"
)

type observedEvent struct {
	kind   string
	method string
	params any
	result any
	err    error
}

type recordingObserver struct {
	mutex  sync.Mutex
	events []observedEvent
}

func newRecordingObserver() *recordingObserver {
	return &recordingObserver{}
}

func (o *recordingObserver) record(event observedEvent) {
	o.mutex.Lock()
	defer o.mutex.Unlock()
	o.events = append(o.events, event)
}

func (o *recordingObserver) ObserveUpdate(notification *acp.UpdateSessionNotification) {
	o.record(observedEvent{kind: "update", method: acp.MethodSessionUpdate, params: notification})
}

func (o *recordingObserver) ObserveRequest(method string, params any) {
	o.record(observedEvent{kind: "request", method: method, params: params})
}

func (o *recordingObserver) ObserveCall(method string, params any) {
	o.record(observedEvent{kind: "call", method: method, params: params})
}

func (o *recordingObserver) ObserveResult(method string, params, result any, err error) {
	o.record(observedEvent{kind: "result", method: method, params: params, result: result, err: err})
}

func (o *recordingObserver) snapshot() []observedEvent {
	o.mutex.Lock()
	defer o.mutex.Unlock()
	return append([]observedEvent(nil), o.events...)
}

func (o *recordingObserver) filter(kind string) []observedEvent {
	var matched []observedEvent
	for _, event := range o.snapshot() {
		if event.kind == kind {
			matched = append(matched, event)
		}
	}
	return matched
}

func (o *recordingObserver) results() []observedEvent {
	return o.filter("result")
}
