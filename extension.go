package acp

import (
	"context"
	"encoding/json/jsontext"
)

type ExtensionHandler interface {
	HandleExtension(ctx context.Context, method string, params jsontext.Value) (any, error)

	HandleExtensionNotification(ctx context.Context, method string, params jsontext.Value)
}
