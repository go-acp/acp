package client_test

import (
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-acp/acp"
	"github.com/go-acp/acp/client"
	"github.com/go-acp/acp/transport"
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

func (o *recordingObserver) hasResult(number int) bool {
	for _, event := range o.results() {
		if params, ok := event.params.(*numbered); ok && params.N == number {
			return true
		}
	}
	return false
}

type numbered struct {
	N int `json:"n"`
}

func waitFor(t *testing.T, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(testTimeout)
	for !condition() {
		if time.Now().After(deadline) {
			t.Fatal("condition not met")
		}
		time.Sleep(time.Millisecond)
	}
}

func TestObserveCallOrderIsSendOrder(t *testing.T) {
	t.Parallel()
	const count = 100
	observer := newRecordingObserver()
	conn, agent := newRawAgent(t, &client.Options{Observer: observer})
	agent.initialize(conn)
	ctx := testContext(t)
	errs := make(chan error, count)
	for number := range count {
		go func() {
			errs <- conn.CallExtension(ctx, "_x/call", &numbered{N: number}, &struct{}{})
		}()
	}
	var arrived []int
	for range count {
		request := agent.receive()
		var params numbered
		if err := json.Unmarshal(request.Params, &params); err != nil {
			t.Fatal(err)
		}
		arrived = append(arrived, params.N)
		agent.send(`{"jsonrpc":"2.0","id":%s,"result":{}}`, request.ID)
	}
	for range count {
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
	}
	var observed []int
	for _, event := range observer.filter("call") {
		if params, ok := event.params.(*numbered); ok {
			observed = append(observed, params.N)
		}
	}
	if !slices.Equal(observed, arrived) {
		t.Fatalf("ObserveCall order %v, want the arrival order %v", observed, arrived)
	}
}

func TestObserverSeesReceiveOrder(t *testing.T) {
	t.Parallel()
	observer := newRecordingObserver()
	conn, agent := newRawAgent(t, &client.Options{Observer: observer})
	agent.initialize(conn)
	type outcome struct {
		events []observedEvent
		err    error
	}
	done := make(chan outcome, 1)
	go func() {
		err := conn.CallExtension(testContext(t), "_x/call", &numbered{N: 1}, &struct{}{})
		done <- outcome{observer.snapshot(), err}
	}()
	request := agent.receive()
	update := `{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"s","update":{"sessionUpdate":"agent_message_chunk","messageId":"%s","content":{"type":"text","text":"a"}}}}`
	agent.send(update, "before")
	agent.send(`{"jsonrpc":"2.0","id":%s,"result":{}}`, request.ID)
	agent.send(update, "after")
	got := <-done
	if got.err != nil {
		t.Fatal(got.err)
	}
	describe := func(events []observedEvent) []string {
		var described []string
		for _, event := range events {
			switch event.kind {
			case "update":
				chunk, _ := event.params.(*acp.UpdateSessionNotification).Update.(*acp.AgentMessageChunk)
				described = append(described, "update "+string(chunk.MessageID))
			case "call", "result":
				if event.method != acp.MethodInitialize {
					described = append(described, event.kind+" "+event.method)
				}
			}
		}
		return described
	}
	want := []string{"call _x/call", "update before", "result _x/call"}
	if atReturn := describe(got.events); len(atReturn) < len(want) || !slices.Equal(atReturn[:len(want)], want) {
		t.Fatalf("at return: %v, want %v first", atReturn, want)
	}
	waitFor(t, func() bool { return len(observer.filter("update")) == 2 })
	if all := describe(observer.snapshot()); !slices.Equal(all, append(want, "update after")) {
		t.Fatalf("got %v", all)
	}
}

func TestObserveResultForEveryCallAtClose(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		read int
	}{
		{"calls sent", 10},
		{"writes fail", 0},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			const count = 10
			observer := newRecordingObserver()
			conn, agent := newRawAgent(t, &client.Options{Observer: observer})
			agent.initialize(conn)
			ctx := testContext(t)
			errs := make(chan error, count)
			for number := range count {
				go func() {
					err := conn.CallExtension(ctx, "_x/call", &numbered{N: number}, &struct{}{})
					if !observer.hasResult(number) {
						err = fmt.Errorf("call %d returned before its result was observed: %w", number, err)
					}
					errs <- err
				}()
			}
			for range test.read {
				agent.receive()
			}
			waitFor(t, func() bool { return len(observer.filter("call")) == count+1 })
			if err := conn.Close(); err != nil {
				t.Fatal(err)
			}
			for range count {
				if err := <-errs; !errors.Is(err, acp.ErrClosed) {
					t.Fatalf("got %v, want ErrClosed", err)
				}
			}
			if calls, results := len(observer.filter("call")), len(observer.results()); calls != results {
				t.Fatalf("%d ObserveCall, %d ObserveResult", calls, results)
			}
		})
	}
}

type failingTransport struct {
	acp.Transport
}

func (f failingTransport) WriteMessage(message jsontext.Value) error {
	if strings.Contains(string(message), `"_x/fail"`) {
		return errors.New("write failed")
	}
	return f.Transport.WriteMessage(message)
}

func TestObserveResultBeforeWriteFailureReturns(t *testing.T) {
	t.Parallel()
	clientTransport, agentTransport := transport.Pipe()
	observer := newRecordingObserver()
	conn := client.New(failingTransport{clientTransport}, nil, &client.Options{Observer: observer})
	t.Cleanup(func() {
		_ = conn.Close()
		_ = agentTransport.Close()
	})
	agent := &rawAgent{t: t, transport: agentTransport}
	agent.initialize(conn)
	for number := range 20 {
		err := conn.CallExtension(testContext(t), "_x/fail", &numbered{N: number}, &struct{}{})
		if !errors.Is(err, acp.ErrClosed) {
			t.Fatalf("got %v, want ErrClosed", err)
		}
		if !observer.hasResult(number) {
			t.Fatalf("call %d returned before its result was observed", number)
		}
	}
}
