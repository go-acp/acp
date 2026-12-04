package jsonrpc

import (
	"context"
	"encoding/json/jsontext"
	"errors"
	"strconv"
	"strings"
	"testing"
)

// A response with a usable ID completes its call: "error": null next to a
// result is a success, and other invalid shapes fail the call with -32603.
func TestResponseShapes(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name       string
		response   string
		wantResult string
		wantCode   int64
	}{
		{
			name:       "result and null error",
			response:   `{"jsonrpc":"2.0","id":1,"result":{"a":1},"error":null}`,
			wantResult: `{"a":1}`,
		},
		{
			name:     "neither result nor error",
			response: `{"jsonrpc":"2.0","id":1}`,
			wantCode: CodeInternalError,
		},
		{
			name:     "result and error",
			response: `{"jsonrpc":"2.0","id":1,"result":{},"error":{"code":1,"message":"m"}}`,
			wantCode: CodeInternalError,
		},
		{
			name:       "null result and null error",
			response:   `{"jsonrpc":"2.0","id":1,"result":null,"error":null}`,
			wantResult: `null`,
		},
		{
			name:     "duplicate result",
			response: `{"jsonrpc":"2.0","id":1,"result":{},"result":{}}`,
			wantCode: CodeInternalError,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			peer, conn := newRawPeer(t, nil)
			call, err := conn.Request(context.Background(), "m", nil)
			if err != nil {
				t.Fatal(err)
			}
			peer.receive()
			peer.send(test.response + "\n")
			result, err := call.Await(withTimeout(t))
			if test.wantCode == 0 {
				if err != nil || string(result) != test.wantResult {
					t.Fatalf("got %s, %v, want %s", result, err, test.wantResult)
				}
				return
			}
			rpcError, ok := errors.AsType[*Error](err)
			if !ok || rpcError.Code != test.wantCode {
				t.Fatalf("got %v, want code %d", err, test.wantCode)
			}
			// The invalid response is not answered.
			peer.send(`{"jsonrpc":"2.0","id":"next","method":"a"}` + "\n")
			if got := peer.receive(); !strings.Contains(got, `"id":"next"`) {
				t.Fatalf("got %s, want only the answer to the next request", got)
			}
		})
	}
}

// A duplicate top-level member gets -32600 with the ID, unless the ID
// itself is duplicated. Duplicates inside params reach the handler.
func TestDuplicateMemberNames(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name  string
		input string
		want  string
	}{
		{
			name:  "duplicate method",
			input: `{"jsonrpc":"2.0","id":1,"method":"a","method":"b"}`,
			want:  `{"jsonrpc":"2.0","id":1,"error":{"code":-32600,"message":"Invalid message: duplicate member \"method\""}}`,
		},
		{
			name:  "duplicate id",
			input: `{"jsonrpc":"2.0","id":1,"id":2,"method":"a"}`,
			want:  `{"jsonrpc":"2.0","id":null,"error":{"code":-32600,"message":"Invalid message: duplicate member \"id\""}}`,
		},
		{
			name:  "duplicate inside params",
			input: `{"jsonrpc":"2.0","id":1,"method":"a","params":{"k":1,"k":2}}`,
			want:  `{"jsonrpc":"2.0","id":1,"result":{"params":"{\"k\":1,\"k\":2}"}}`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			var conn *Conn
			// The handler returns the raw params as a string.
			peer, connection := newRawPeer(t, &funcHandler{
				conn: func() *Conn { return conn },
				request: func(_ context.Context, request *Request) (jsontext.Value, *Error) {
					return jsontext.Value(`{"params":` + strconv.Quote(string(request.Params)) + `}`), nil
				},
			})
			conn = connection
			peer.send(test.input + "\n")
			if got := peer.receive(); got != test.want {
				t.Fatalf("\ngot:  %s\nwant: %s", got, test.want)
			}
		})
	}
}

// Null params leave the params member out.
func TestNullParamsAreOmitted(t *testing.T) {
	t.Parallel()
	peer, conn := newRawPeer(t, nil)
	notified := make(chan error, 1)
	go func() {
		notified <- conn.Notify(withTimeout(t), "n", jsontext.Value(" null "))
	}()
	if got := peer.receive(); got != `{"jsonrpc":"2.0","method":"n"}` {
		t.Fatalf("got %s", got)
	}
	if err := <-notified; err != nil {
		t.Fatal(err)
	}
}
