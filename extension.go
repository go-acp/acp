package acp

import (
	"context"
	"encoding/json/jsontext"
)

// ExtensionHandler is an optional interface for a client.Handler or an
// agent.Handler. It handles custom methods, whose names begin with "_". Without
// it, custom requests get -32601 and custom notifications are ignored.
type ExtensionHandler interface {
	// HandleExtension handles a custom request. It runs in its own
	// goroutine. The result is encoded as JSON.
	HandleExtension(ctx context.Context, method string, params jsontext.Value) (any, error)
	// HandleExtensionNotification handles a custom notification, in
	// receive order. It must not wait for a response from the peer.
	HandleExtensionNotification(ctx context.Context, method string, params jsontext.Value)
}
