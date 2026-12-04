package jsonrpc

import (
	"encoding/json/jsontext"
	"errors"
	"io"
	"slices"
	"sync"
	"testing"
)

type disconnectRecorder struct {
	mutex     sync.Mutex
	events    []string
	reasons   []error
	inputDone <-chan struct{}
	doneEarly bool
}

func (r *disconnectRecorder) result(jsontext.Value, error) {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	r.events = append(r.events, "result")
}

func (r *disconnectRecorder) disconnected(err error) {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	r.events = append(r.events, "disconnect")
	r.reasons = append(r.reasons, err)
	select {
	case <-r.inputDone:
		r.doneEarly = true
	default:
	}
}

func (r *disconnectRecorder) check(t *testing.T, results int) error {
	t.Helper()
	r.mutex.Lock()
	defer r.mutex.Unlock()
	want := append(slices.Repeat([]string{"result"}, results), "disconnect")
	if !slices.Equal(r.events, want) {
		t.Fatalf("events: got %v, want %v", r.events, want)
	}
	if r.doneEarly {
		t.Fatal("InputDone closed before the disconnect")
	}
	return r.reasons[0]
}

func newDisconnectConn(t *testing.T, stream io.ReadWriteCloser, recorder *disconnectRecorder) *Conn {
	t.Helper()
	conn := New(NewStream(stream), Options{Disconnected: recorder.disconnected})
	recorder.inputDone = conn.InputDone()
	conn.Start()
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

func TestDisconnectedAfterPendingCalls(t *testing.T) {
	t.Parallel()
	const calls = 5
	for range 20 {
		recorder := &disconnectRecorder{}
		endA, endB := newPipes()
		conn := newDisconnectConn(t, endA, recorder)
		for range calls {
			if _, err := conn.RequestObserved(withTimeout(t), "m", nil, recorder.result); err != nil {
				t.Fatal(err)
			}
		}
		_ = endB.Close()
		<-conn.InputDone()
		if reason := recorder.check(t, calls); !errors.Is(reason, io.EOF) {
			t.Fatalf("reason: got %v, want io.EOF", reason)
		}
		_ = conn.Wait()
		_ = recorder.check(t, calls)
	}
}

func TestDisconnectedOnClose(t *testing.T) {
	t.Parallel()
	recorder := &disconnectRecorder{}
	endA, endB := newPipes()
	t.Cleanup(func() { _ = endB.Close() })
	conn := newDisconnectConn(t, endA, recorder)
	if _, err := conn.RequestObserved(withTimeout(t), "m", nil, recorder.result); err != nil {
		t.Fatal(err)
	}
	if err := conn.Close(); err != nil {
		t.Fatal(err)
	}
	<-conn.InputDone()
	if reason := recorder.check(t, 1); reason != nil {
		t.Fatalf("reason: got %v, want nil", reason)
	}
}

func TestDisconnectedWithReadError(t *testing.T) {
	t.Parallel()
	recorder := &disconnectRecorder{}
	readErr := errors.New("read failed")
	conn := newDisconnectConn(t, &failingTransport{readErr: readErr}, recorder)
	<-conn.InputDone()
	if reason := recorder.check(t, 0); !errors.Is(reason, readErr) {
		t.Fatalf("reason: got %v, want the read error", reason)
	}
}
