package client

import (
	"context"
	"encoding/json/jsontext"
	"errors"
	"testing"
	"time"

	"github.com/go-acp/acp"
)

func waitPendingElicitations(t *testing.T, queue *ElicitationQueue, count int) []PendingElicitation {
	t.Helper()
	for {
		changed := queue.Changed()
		if pending := queue.Pending(); len(pending) == count {
			return pending
		}
		select {
		case <-changed:
		case <-time.After(5 * time.Second):
			t.Fatalf("no %d pending elicitations", count)
		}
	}
}

func TestElicitationQueue(t *testing.T) {
	t.Parallel()
	var queue ElicitationQueue
	form := &acp.CreateElicitationRequest{
		Mode:      acp.ElicitationModeForm,
		SessionID: "s",
		RequestedSchema: &acp.ElicitationSchema{
			Type:       acp.ElicitationSchemaTypeObject,
			Properties: map[string]acp.ElicitationPropertySchema{"name": &acp.StringPropertySchema{}},
			Required:   []string{"name"},
		},
	}
	url := &acp.CreateElicitationRequest{Mode: acp.ElicitationModeURL, SessionID: "s", ElicitationID: "e1", URL: "https://example.com"}

	// A withdrawn request leaves the queue.
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() {
		_, err := queue.CreateElicitation(ctx, form)
		done <- err
	}()
	waitPendingElicitations(t, &queue, 1)
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("withdrawn: %v", err)
	}
	waitPendingElicitations(t, &queue, 0)

	// An invalid form leaves the elicitation pending; a valid one answers
	// it once.
	responses := make(chan *acp.CreateElicitationResponse, 1)
	go func() {
		response, _ := queue.CreateElicitation(t.Context(), form)
		responses <- response
	}()
	pending := waitPendingElicitations(t, &queue, 1)
	if err := queue.Accept(pending[0].ID, nil); err == nil {
		t.Fatal("accepted a form without its required property")
	}
	content := map[string]jsontext.Value{"name": jsontext.Value(`"Ada"`)}
	if err := queue.Accept(pending[0].ID, content); err != nil {
		t.Fatal(err)
	}
	if response := <-responses; response.Action != acp.ElicitationActionAccept || string(response.Content["name"]) != `"Ada"` {
		t.Errorf("response %+v", response)
	}
	if err := queue.Decline(pending[0].ID); !errors.Is(err, ErrElicitationNotPending) {
		t.Errorf("second answer: %v", err)
	}

	// An accepted URL elicitation waits for elicitation/complete. Unknown
	// IDs are ignored.
	go func() {
		response, _ := queue.CreateElicitation(t.Context(), url)
		responses <- response
	}()
	pending = waitPendingElicitations(t, &queue, 1)
	if err := queue.Accept(pending[0].ID, nil); err != nil {
		t.Fatal(err)
	}
	<-responses
	queue.CompleteElicitation(t.Context(), &acp.CompleteElicitationNotification{ElicitationID: "unknown"})
	if awaiting := queue.Awaiting(); len(awaiting) != 1 || awaiting[0].Request.ElicitationID != "e1" {
		t.Fatalf("awaiting %+v", awaiting)
	}
	queue.CompleteElicitation(t.Context(), &acp.CompleteElicitationNotification{ElicitationID: "e1"})
	if awaiting := queue.Awaiting(); len(awaiting) != 0 {
		t.Fatalf("awaiting after complete: %+v", awaiting)
	}

	// A closed session drops its awaiting elicitations.
	go func() {
		response, _ := queue.CreateElicitation(t.Context(), url)
		responses <- response
	}()
	pending = waitPendingElicitations(t, &queue, 1)
	if err := queue.Cancel(pending[0].ID); err != nil {
		t.Fatal(err)
	}
	if response := <-responses; response.Action != acp.ElicitationActionCancel {
		t.Errorf("action %q", response.Action)
	}
	go func() {
		response, _ := queue.CreateElicitation(t.Context(), url)
		responses <- response
	}()
	pending = waitPendingElicitations(t, &queue, 1)
	_ = queue.Accept(pending[0].ID, nil)
	<-responses
	queue.ForgetSession("s")
	if awaiting := queue.Awaiting(); len(awaiting) != 0 {
		t.Fatalf("awaiting after ForgetSession: %+v", awaiting)
	}
}
