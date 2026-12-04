package acp

import (
	"encoding/json/jsontext"

	"github.com/go-acp/acp/internal/jsonrpc"
)

type Transport interface {
	ReadMessage() (jsontext.Value, error)

	WriteMessage(message jsontext.Value) error

	Close() error
}

var ErrMessageTooLarge = jsonrpc.ErrMessageTooLarge
