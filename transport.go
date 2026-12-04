package acp

import (
	"encoding/json/jsontext"

	"github.com/go-acp/acp/internal/jsonrpc"
)

// Transport carries whole JSON-RPC messages between a Client and an Agent.
// A connection closes its transport when it closes.
//
// transport.NewStream adapts a byte stream with one message per line, the
// stdio transport of ACP. A transport that frames messages itself, such as
// one over WebSocket, implements Transport directly.
type Transport interface {
	// ReadMessage returns the next message: one JSON value. It returns
	// io.EOF at the end of input. For a message over its size limit, it
	// drops the message and returns an error that matches
	// [ErrMessageTooLarge]; the connection answers -32600 and reads on.
	// Any other error ends the input. The connection calls ReadMessage
	// from one goroutine.
	//
	// The returned message belongs to the caller: the transport must not
	// change or reuse its bytes after the call. The connection does not
	// change it, so a wrapper (for example a logger) can keep it without a
	// copy.
	ReadMessage() (jsontext.Value, error)
	// WriteMessage writes one message. The connection calls it from one
	// goroutine. The connection does not change or reuse message after the
	// call, so the transport can keep it without a copy. The transport
	// must not change it.
	WriteMessage(message jsontext.Value) error
	// Close closes the transport. It must interrupt a blocked ReadMessage
	// and WriteMessage.
	Close() error
}

// ErrMessageTooLarge matches the error that a [Transport] returns for an
// incoming message over its size limit.
var ErrMessageTooLarge = jsonrpc.ErrMessageTooLarge
