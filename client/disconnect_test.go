package client_test

import (
	"errors"
	"io"
	"sync"
	"testing"

	"github.com/go-acp/acp"
	"github.com/go-acp/acp/client"
)

type disconnectObserver struct {
	*recordingObserver

	mutex     sync.Mutex
	done      <-chan struct{}
	doneEarly bool
}

func newDisconnectObserver() *disconnectObserver {
	return &disconnectObserver{recordingObserver: newRecordingObserver()}
}

func (o *disconnectObserver) watch(done <-chan struct{}) {
	o.mutex.Lock()
	defer o.mutex.Unlock()
	o.done = done
}

func (o *disconnectObserver) ObserveDisconnect(err error) {
	o.mutex.Lock()
	select {
	case <-o.done:
		o.doneEarly = true
	default:
	}
	o.mutex.Unlock()
	o.record(observedEvent{kind: "disconnect", err: err})
}

func (o *disconnectObserver) checkLast(t *testing.T) error {
	t.Helper()
	o.mutex.Lock()
	doneEarly := o.doneEarly
	o.mutex.Unlock()
	if doneEarly {
		t.Fatal("Done closed before ObserveDisconnect")
	}
	events := o.snapshot()
	disconnects := o.filter("disconnect")
	if len(disconnects) != 1 {
		t.Fatalf("got %d ObserveDisconnect calls, want 1", len(disconnects))
	}
	if last := events[len(events)-1]; last.kind != "disconnect" {
		t.Fatalf("the last event is %s %s, want the disconnect", last.kind, last.method)
	}
	if calls, results := len(o.filter("call")), len(o.results()); calls != results {
		t.Fatalf("%d ObserveCall, %d ObserveResult", calls, results)
	}
	return disconnects[0].err
}

func TestObserveDisconnectAfterLastResult(t *testing.T) {
	t.Parallel()
	const count = 10
	for range 10 {
		observer := newDisconnectObserver()
		conn, agent := newRawAgent(t, &client.Options{Observer: observer})
		observer.watch(conn.Done())
		agent.initialize(conn)
		ctx := testContext(t)
		var calls sync.WaitGroup
		for number := range count {
			calls.Go(func() { _ = conn.CallExtension(ctx, "_x/call", &numbered{N: number}, &struct{}{}) })
		}
		waitFor(t, func() bool { return len(observer.filter("call")) > count/2 })
		_ = agent.transport.Close()
		calls.Wait()
		<-conn.Done()
		if err := conn.Wait(); err != nil {
			t.Fatalf("Wait: %v", err)
		}
		if err := observer.checkLast(t); !errors.Is(err, io.EOF) {
			t.Fatalf("reason: got %v, want io.EOF", err)
		}
		if err := conn.CallExtension(ctx, "_x/call", &numbered{N: count}, &struct{}{}); !errors.Is(err, acp.ErrClosed) {
			t.Fatalf("a call after the disconnect: got %v, want ErrClosed", err)
		}
		_ = observer.checkLast(t)
	}
}

func TestObserveDisconnectOnClose(t *testing.T) {
	t.Parallel()
	observer := newDisconnectObserver()
	conn, agent := newRawAgent(t, &client.Options{Observer: observer})
	observer.watch(conn.Done())
	agent.initialize(conn)
	if err := conn.Close(); err != nil {
		t.Fatal(err)
	}
	<-conn.Done()
	if err := observer.checkLast(t); err != nil {
		t.Fatalf("reason: got %v, want nil", err)
	}
}
