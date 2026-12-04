package jsonrpc

import (
	"bufio"
	"context"
	"encoding/json/jsontext"
	"errors"
	"strings"
	"testing"
	"time"
)

// This file checks the wire rules of overview.mdx, transports.mdx and
// error.mdx (ACP v2) against the runtime.

// rawCaller is a Conn whose peer is driven with raw lines, for tests of
// the responses that the Conn receives.
func rawCaller(t *testing.T) (*rawPeer, *Conn) {
	t.Helper()
	return newRawPeer(t, nil)
}

// Regression (spec review 2026-12-02). Before the fix: a response with a usable ID but an invalid shape leaves the call
// pending until its context ends, instead of failing it.
//
// overview.mdx, "Error handling": "Successful responses include a result
// field. Errors include an error object with code and message." The
// runtime knows which call the response is for (its ID), so the caller
// should get an error, not wait forever.
func TestSpecWireInvalidResponseCompletesCall(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name     string
		response string
	}{
		{name: "result and null error", response: `{"jsonrpc":"2.0","id":1,"result":{},"error":null}`},
		{name: "neither result nor error", response: `{"jsonrpc":"2.0","id":1}`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			peer, conn := rawCaller(t)
			call, err := conn.Request(context.Background(), "m", nil)
			if err != nil {
				t.Fatal(err)
			}
			if got := peer.receive(); !strings.Contains(got, `"id":1`) {
				t.Fatalf("request: %s", got)
			}
			peer.send(test.response + "\n")
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			_, err = call.Await(ctx)
			if errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("the call is still pending after the response %s", test.response)
			}
		})
	}
}

// Regression (spec review 2026-12-02). Before the fix: a request whose method is not a string gets an error with id null,
// although its ID is valid.
//
// overview.mdx, "Communication model": "An error response has id: null
// only when the request ID could not be determined."
func TestSpecWireInvalidMethodKeepsID(t *testing.T) {
	t.Parallel()
	peer, _ := rawCaller(t)
	peer.send(`{"jsonrpc":"2.0","id":5,"method":1}` + "\n")
	if got := peer.receive(); !strings.Contains(got, `"id":5`) || !strings.Contains(got, `"code":-32600`) {
		t.Fatalf("got %s, want -32600 with id 5", got)
	}
}

// Regression (spec review 2026-12-02). Before the fix: a request with a duplicate member name anywhere in it, for
// example inside params, gets -32700 with id null. RFC 8259 allows
// duplicate names (they SHOULD be unique), so the line is JSON, and its ID
// can be determined; the sender never learns what happened to its request.
//
// overview.mdx, "Communication model": "An error response has id: null
// only when the request ID could not be determined."
func TestSpecWireDuplicateNameKeepsID(t *testing.T) {
	t.Parallel()
	peer, _ := rawCaller(t)
	peer.send(`{"jsonrpc":"2.0","id":1,"method":"a","params":{"k":1,"k":2}}` + "\n")
	if got := peer.receive(); !strings.Contains(got, `"id":1`) {
		t.Fatalf("got %s, want an answer with id 1", got)
	}
}

// Regression (spec review 2026-12-02). Before the fix: MaxMessageSize counts the line ending: a message of exactly
// MaxMessageSize bytes is accepted with "\n" but dropped with "\r\n",
// although readLine strips both. The Options doc says the limit is for
// "one incoming message".
func TestSpecWireMaxMessageSizeWithCRLF(t *testing.T) {
	t.Parallel()
	const limit = 64
	message := `{"jsonrpc":"2.0","id":1,"method":"m","params":{"p":"`
	message += strings.Repeat("x", limit-len(message)-3) + `"}}`
	if len(message) != limit {
		t.Fatalf("message has %d bytes, want %d", len(message), limit)
	}
	for _, ending := range []string{"\n", "\r\n"} {
		endA, endB := newPipes()
		conn := New(newLimitedStream(endA, limit), Options{})
		conn.Start()
		t.Cleanup(func() { _ = conn.Close() })
		t.Cleanup(func() { _ = endB.Close() })
		peer := &rawPeer{t: t, end: endB, scanner: bufio.NewScanner(endB)}
		peer.send(message + ending)
		if got := peer.receive(); !strings.Contains(got, `"code":-32601`) {
			t.Errorf("line ending %q: got %s, want -32601 for a message within the limit", ending, got)
		}
	}
}

// Lines with surrounding whitespace, tabs, CRLF, escaped newlines inside
// strings, and a last line without a newline are framed correctly.
func TestSpecWireFraming(t *testing.T) {
	t.Parallel()
	peer, _ := rawCaller(t)
	peer.send("  \t{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"a\"}  \t\r\n")
	if got := peer.receive(); !strings.Contains(got, `"id":1,"error":{"code":-32601`) {
		t.Fatalf("padded line: %s", got)
	}
	// An escaped newline in a string is not a frame boundary.
	peer.send(`{"jsonrpc":"2.0","id":2,"method":"a\nb"}` + "\n")
	if got := peer.receive(); !strings.Contains(got, `"id":2`) || !strings.Contains(got, `a\nb`) {
		t.Fatalf("escaped newline: %s", got)
	}
	// A message longer than the bufio buffer (4096 bytes).
	long := `{"jsonrpc":"2.0","id":3,"method":"a","params":{"x":"` + strings.Repeat("y", 10000) + `"}}`
	peer.send(long + "\n")
	if got := peer.receive(); !strings.Contains(got, `"id":3`) {
		t.Fatalf("long line: %s", got)
	}
	// The last message has no newline before EOF and is still answered.
	peer.send(`{"jsonrpc":"2.0","id":4,"method":"a"}`)
	if err := peer.end.closers[1].Close(); err != nil {
		t.Fatal(err)
	}
	if got := peer.receive(); !strings.Contains(got, `"id":4`) {
		t.Fatalf("last line without newline: %s", got)
	}
}

// More invalid messages: each gets one answer with the right ID, and
// invalid responses get none.
func TestSpecWireInvalidMessages(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name  string
		input string
		want  string
	}{
		{
			name:  "id larger than int64",
			input: `{"jsonrpc":"2.0","id":9223372036854775808,"method":"a"}`,
			want:  `{"jsonrpc":"2.0","id":null,"error":{"code":-32600,"message":"Invalid request: id must be a string or an integer"}}`,
		},
		{
			name:  "boolean id",
			input: `{"jsonrpc":"2.0","id":true,"method":"a"}`,
			want:  `{"jsonrpc":"2.0","id":null,"error":{"code":-32600,"message":"Invalid request: id must be a string or an integer"}}`,
		},
		{
			name:  "missing jsonrpc",
			input: `{"id":"r","method":"a"}`,
			want:  `{"jsonrpc":"2.0","id":"r","error":{"code":-32600,"message":"Invalid request: jsonrpc must be \"2.0\""}}`,
		},
		{
			name:  "null params",
			input: `{"jsonrpc":"2.0","id":8,"method":"a","params":null}`,
			want:  `{"jsonrpc":"2.0","id":8,"error":{"code":-32600,"message":"Invalid request: params must be an object or an array"}}`,
		},
		{
			name:  "string params",
			input: `{"jsonrpc":"2.0","id":8,"method":"a","params":"x"}`,
			want:  `{"jsonrpc":"2.0","id":8,"error":{"code":-32600,"message":"Invalid request: params must be an object or an array"}}`,
		},
		{
			name:  "empty batch",
			input: `[]`,
			want:  `{"jsonrpc":"2.0","id":null,"error":{"code":-32600,"message":"Invalid request: batches are not supported"}}`,
		},
		{
			name:  "scalar",
			input: `42`,
			want:  `{"jsonrpc":"2.0","id":null,"error":{"code":-32600,"message":"Invalid request: not an object"}}`,
		},
		{
			name:  "two objects on one line",
			input: `{"jsonrpc":"2.0","id":1,"method":"a"}{"jsonrpc":"2.0","id":2,"method":"a"}`,
			want:  `{"jsonrpc":"2.0","id":null,"error":{"code":-32700,"message":"Parse error"}}`,
		},
		{
			name:  "negative and string ids are echoed",
			input: `{"jsonrpc":"2.0","id":-7,"method":"a"}`,
			want:  `{"jsonrpc":"2.0","id":-7,"error":{"code":-32601,"message":"Method not found: a"}}`,
		},
		{
			name:  "escaped string id is echoed as the same value",
			input: `{"jsonrpc":"2.0","id":"é","method":"a"}`,
			want:  `{"jsonrpc":"2.0","id":"é","error":{"code":-32601,"message":"Method not found: a"}}`,
		},
		{
			name:  "unknown $/ request",
			input: `{"jsonrpc":"2.0","id":3,"method":"$/unknown"}`,
			want:  `{"jsonrpc":"2.0","id":3,"error":{"code":-32601,"message":"Method not found: $/unknown"}}`,
		},
		{
			// $/cancel_request with an ID is a request, not the protocol
			// notification, and the handler answers it.
			name:  "cancel_request sent as a request",
			input: `{"jsonrpc":"2.0","id":4,"method":"$/cancel_request","params":{"requestId":4}}`,
			want:  `{"jsonrpc":"2.0","id":4,"error":{"code":-32601,"message":"Method not found: $/cancel_request"}}`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			peer, _ := rawCaller(t)
			peer.send(test.input + "\n")
			if got := peer.receive(); got != test.want {
				t.Fatalf("\ngot:  %s\nwant: %s", got, test.want)
			}
			peer.send(`{"jsonrpc":"2.0","id":99,"method":"after"}` + "\n")
			if got := peer.receive(); !strings.Contains(got, `"id":99`) {
				t.Fatalf("no answer after the message: %s", got)
			}
		})
	}
}

// Notifications are never answered, also unknown ones and $/ ones, and
// responses for unknown IDs or without a usable ID are dropped.
func TestSpecWireNoAnswers(t *testing.T) {
	t.Parallel()
	peer, _ := rawCaller(t)
	for _, line := range []string{
		`{"jsonrpc":"2.0","method":"unknown"}`,
		`{"jsonrpc":"2.0","method":"$/unknown","params":{}}`,
		`{"jsonrpc":"2.0","method":"_com.example/n","params":[1,2]}`,
		`{"jsonrpc":"2.0","method":"$/cancel_request","params":{"requestId":null}}`,
		`{"jsonrpc":"2.0","method":"$/cancel_request","params":[1]}`,
		`{"jsonrpc":"2.0","method":"$/cancel_request"}`,
		`{"jsonrpc":"2.0","id":12345,"result":{}}`,
		`{"jsonrpc":"2.0","id":"x","error":{"code":-32603,"message":"m"}}`,
		`{"jsonrpc":"2.0","id":null,"error":{"code":-32700,"message":"Parse error"}}`,
		`{"jsonrpc":"2.0"}`,
		`{}`,
	} {
		peer.send(line + "\n")
	}
	peer.send(`{"jsonrpc":"2.0","id":"last","method":"a"}` + "\n")
	if got := peer.receive(); !strings.Contains(got, `"id":"last"`) {
		t.Fatalf("got %s, want only the answer to the last request", got)
	}
}

// Array params are passed to the handler as they are: JSON-RPC allows them.
func TestSpecWireArrayParams(t *testing.T) {
	t.Parallel()
	var conn *Conn
	peer, connection := newRawPeer(t, &funcHandler{
		conn: func() *Conn { return conn },
		request: func(_ context.Context, request *Request) (jsontext.Value, *Error) {
			return jsontext.Value(`{"params":` + string(request.Params) + `}`), nil
		},
	})
	conn = connection
	peer.send(`{"jsonrpc":"2.0","id":1,"method":"a","params":[1,"two"]}` + "\n")
	if got := peer.receive(); got != `{"jsonrpc":"2.0","id":1,"result":{"params":[1,"two"]}}` {
		t.Fatalf("got %s", got)
	}
}

// A $/cancel_request matches the ID by type: "5" does not cancel 5.
func TestSpecWireCancelRequestMatchesIDType(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	var conn *Conn
	peer, connection := newRawPeer(t, &funcHandler{
		conn: func() *Conn { return conn },
		request: func(ctx context.Context, _ *Request) (jsontext.Value, *Error) {
			select {
			case <-ctx.Done():
				return nil, &Error{Code: CodeRequestCancelled, Message: "Request cancelled"}
			case <-release:
				return jsontext.Value(`{}`), nil
			}
		},
	})
	conn = connection
	peer.send(`{"jsonrpc":"2.0","id":5,"method":"slow"}` + "\n")
	peer.send(`{"jsonrpc":"2.0","method":"$/cancel_request","params":{"requestId":"5"}}` + "\n")
	// A request after the cancel passes the read goroutine after it.
	peer.send(`{"jsonrpc":"2.0","id":6,"method":"slow"}` + "\n")
	close(release)
	got := map[string]bool{peer.receive(): true, peer.receive(): true}
	if !got[`{"jsonrpc":"2.0","id":5,"result":{}}`] {
		t.Fatalf("request 5 was cancelled by a string ID: %v", got)
	}
}

// The same ID can be in use in both directions at once.
func TestSpecWireSameIDBothDirections(t *testing.T) {
	t.Parallel()
	var conn *Conn
	peer, connection := newRawPeer(t, &funcHandler{
		conn: func() *Conn { return conn },
		request: func(context.Context, *Request) (jsontext.Value, *Error) {
			return jsontext.Value(`{"side":"incoming"}`), nil
		},
	})
	conn = connection
	call, err := conn.Request(context.Background(), "out", nil)
	if err != nil {
		t.Fatal(err)
	}
	if got := peer.receive(); !strings.Contains(got, `"id":1`) {
		t.Fatalf("request: %s", got)
	}
	// The peer sends its own request with ID 1 before it answers ours.
	peer.send(`{"jsonrpc":"2.0","id":1,"method":"in"}` + "\n")
	if got := peer.receive(); got != `{"jsonrpc":"2.0","id":1,"result":{"side":"incoming"}}` {
		t.Fatalf("answer to the peer: %s", got)
	}
	peer.send(`{"jsonrpc":"2.0","id":1,"result":{"side":"outgoing"}}` + "\n")
	result, err := call.Await(withTimeout(t))
	if err != nil || string(result) != `{"side":"outgoing"}` {
		t.Fatalf("got %s, %v", result, err)
	}
}

// An error object with extra members, or without data, is accepted; a
// malformed one fails the call with -32603 instead of leaving it pending.
func TestSpecWireErrorObjects(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name     string
		response string
		wantCode int64
	}{
		{name: "extra members", response: `{"jsonrpc":"2.0","id":1,"error":{"code":-32002,"message":"m","data":{"sessionId":"s"},"x":1}}`, wantCode: -32002},
		{name: "fractional code", response: `{"jsonrpc":"2.0","id":1,"error":{"code":1.5,"message":"m"}}`, wantCode: CodeInternalError},
		{name: "string error", response: `{"jsonrpc":"2.0","id":1,"error":"boom"}`, wantCode: CodeInternalError},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			peer, conn := rawCaller(t)
			call, err := conn.Request(context.Background(), "m", nil)
			if err != nil {
				t.Fatal(err)
			}
			peer.receive()
			peer.send(test.response + "\n")
			_, err = call.Await(withTimeout(t))
			rpcError, ok := errors.AsType[*Error](err)
			if !ok || rpcError.Code != test.wantCode {
				t.Fatalf("got %v, want code %d", err, test.wantCode)
			}
		})
	}
}

// Outgoing messages are compact single lines with "jsonrpc":"2.0", and a
// string that holds newlines and U+2028 stays on one line.
func TestSpecWireOutgoingFraming(t *testing.T) {
	t.Parallel()
	peer, conn := rawCaller(t)
	notified := make(chan error, 1)
	go func() {
		notified <- conn.Notify(withTimeout(t), "n", jsontext.Value("{\n \"text\": \"a\\nb\\u2028c\"\n}"))
	}()
	got := peer.receive()
	if err := <-notified; err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(got, `{"jsonrpc":"2.0","method":"n","params":{"text":"a\nb`) {
		t.Fatalf("got %s", got)
	}
	if _, err := conn.Request(context.Background(), "m", jsontext.Value(`[1]`)); err == nil {
		t.Fatal("array params were accepted for sending")
	}
}
