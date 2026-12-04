package transport

import (
	"errors"
	"io"
	"testing"
)

func TestPipe(t *testing.T) {
	t.Parallel()
	client, agent := Pipe()
	written := make(chan error, 1)
	go func() { written <- client.WriteMessage([]byte(`{"jsonrpc":"2.0","method":"m"}`)) }()
	message, err := agent.ReadMessage()
	if err != nil || string(message) != `{"jsonrpc":"2.0","method":"m"}` {
		t.Fatalf("read %s, %v", message, err)
	}
	if err := <-written; err != nil {
		t.Fatal(err)
	}
	// A blocked read ends when the other end closes.
	read := make(chan error, 1)
	go func() {
		_, err := client.ReadMessage()
		read <- err
	}()
	if err := agent.Close(); err != nil {
		t.Fatal(err)
	}
	if err := <-read; !errors.Is(err, io.EOF) {
		t.Errorf("read after close: %v", err)
	}
	if err := client.WriteMessage([]byte(`{}`)); !errors.Is(err, io.ErrClosedPipe) {
		t.Errorf("write after close: %v", err)
	}
	if err := client.Close(); err != nil {
		t.Errorf("second close: %v", err)
	}
}
