package agent

import (
	"bufio"
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/go-acp/acp"
	"github.com/go-acp/acp/client"
	"github.com/go-acp/acp/transport"
)

func permissionRequest(sessionID acp.SessionID, optionIDs ...acp.PermissionOptionID) *acp.RequestPermissionRequest {
	request := &acp.RequestPermissionRequest{SessionID: sessionID, Title: "Run?"}
	for _, optionID := range optionIDs {
		request.Options = append(request.Options, acp.PermissionOption{OptionID: optionID, Name: string(optionID), Kind: acp.PermissionOptionKindAllowOnce})
	}
	return request
}

func waitPending(t *testing.T, queue *client.PermissionQueue, count int) []client.PendingPermission {
	t.Helper()
	deadline := time.After(testTimeout)
	for {
		changed := queue.Changed()
		if pending := queue.Pending(); len(pending) == count {
			return pending
		}
		select {
		case <-changed:
		case <-deadline:
			t.Fatalf("timed out waiting for %d pending requests", count)
		}
	}
}

// PermissionQueue keeps requests in call order, accepts one answer with
// an option of the request, and removes a request whose context ends.
func TestPermissionQueue(t *testing.T) {
	t.Parallel()
	var queue client.PermissionQueue
	type result struct {
		response *acp.RequestPermissionResponse
		err      error
	}
	results := make([]chan result, 3)
	contexts := make([]context.CancelFunc, 3)
	for index := range results {
		results[index] = make(chan result, 1)
		ctx, cancel := context.WithCancel(testContext(t))
		contexts[index] = cancel
		go func() {
			response, err := queue.RequestPermission(ctx, permissionRequest("s", "allow", "reject"))
			results[index] <- result{response, err}
		}()
		waitPending(t, &queue, index+1)
	}
	pending := queue.Pending()
	if pending[0].ID >= pending[1].ID || pending[1].ID >= pending[2].ID {
		t.Fatalf("not in call order: %+v", pending)
	}
	if pending[0].Received.IsZero() || pending[2].Received.Before(pending[0].Received) {
		t.Fatalf("received times: %v, %v", pending[0].Received, pending[2].Received)
	}

	if err := queue.Select(pending[0].ID, "unknown"); err == nil {
		t.Fatal("Select accepted an option that the request does not have")
	}
	if err := queue.Select(pending[0].ID, "allow"); err != nil {
		t.Fatal(err)
	}
	got := <-results[0]
	if outcome, ok := got.response.Outcome.(*acp.SelectedPermissionOutcome); !ok || outcome.OptionID != "allow" || got.err != nil {
		t.Fatalf("selected: %+v, %v", got.response, got.err)
	}
	if err := queue.Select(pending[0].ID, "allow"); !errors.Is(err, client.ErrPermissionNotPending) {
		t.Fatalf("a second answer: %v", err)
	}

	if err := queue.Dismiss(pending[1].ID); err != nil {
		t.Fatal(err)
	}
	got = <-results[1]
	if _, ok := got.response.Outcome.(*acp.CancelledPermissionOutcome); !ok || got.err != nil {
		t.Fatalf("dismissed: %+v, %v", got.response, got.err)
	}

	contexts[2]()
	got = <-results[2]
	if !errors.Is(got.err, context.Canceled) {
		t.Fatalf("withdrawn: %+v, %v", got.response, got.err)
	}
	if pending := queue.Pending(); len(pending) != 0 {
		t.Fatalf("still pending: %+v", pending)
	}
	if err := queue.Dismiss(pending[2].ID); !errors.Is(err, client.ErrPermissionNotPending) {
		t.Fatalf("dismiss of a withdrawn request: %v", err)
	}
	for _, cancel := range contexts {
		cancel()
	}
}

type permissionQueueClient struct {
	nopClientHandler
	queue *client.PermissionQueue
}

func (c *permissionQueueClient) RequestPermission(ctx context.Context, request *acp.RequestPermissionRequest) (*acp.RequestPermissionResponse, error) {
	return c.queue.RequestPermission(ctx, request)
}

// Through a connection: a request withdrawn with $/cancel_request leaves
// the queue and gets the cancelled outcome; a selected option is sent.
func TestPermissionQueueWithConnection(t *testing.T) {
	t.Parallel()
	clientTransport, agentTransport := newPipeTransports()
	queue := new(client.PermissionQueue)
	clientConn := client.New(transport.NewStream(clientTransport, nil), &permissionQueueClient{queue: queue}, nil)
	t.Cleanup(func() { _ = clientConn.Close(); _ = agentTransport.Close() })
	scanner := bufio.NewScanner(agentTransport)
	lines := make(chan string)
	go func() {
		for scanner.Scan() {
			lines <- scanner.Text()
		}
		close(lines)
	}()
	receive := func() string {
		t.Helper()
		select {
		case line := <-lines:
			return line
		case <-time.After(testTimeout):
			t.Fatal("timed out")
			return ""
		}
	}
	send := func(line string) {
		t.Helper()
		if _, err := io.WriteString(agentTransport, line+"\n"); err != nil {
			t.Fatal(err)
		}
	}
	initialized := make(chan error, 1)
	go func() {
		_, err := clientConn.Initialize(testContext(t), &acp.InitializeRequest{Info: acp.Implementation{Name: "c", Version: "1"}})
		initialized <- err
	}()
	var initialize struct {
		ID jsontext.Value `json:"id"`
	}
	if err := json.Unmarshal([]byte(receive()), &initialize); err != nil {
		t.Fatal(err)
	}
	send(`{"jsonrpc":"2.0","id":` + string(initialize.ID) + `,"result":{"protocolVersion":2,"info":{"name":"a","version":"1"},"capabilities":{"session":{}}}}`)
	if err := <-initialized; err != nil {
		t.Fatal(err)
	}
	request := func(id string) string {
		return `{"jsonrpc":"2.0","id":"` + id + `","method":"session/request_permission","params":{"sessionId":"s","title":"` + id + `","subject":{"type":"command","command":"ls","cwd":"/w"},"options":[{"optionId":"allow","name":"Allow","kind":"allow_once"}]}}`
	}
	send(request("p1"))
	send(request("p2"))
	// Each request runs in its own goroutine, so the queue can have them in
	// either order.
	pending := waitPending(t, queue, 2)
	if pending[0].Request.Title == "p2" {
		pending[0], pending[1] = pending[1], pending[0]
	}
	send(`{"jsonrpc":"2.0","method":"$/cancel_request","params":{"requestId":"p1"}}`)
	if got := receive(); !strings.Contains(got, `"id":"p1"`) || !strings.Contains(got, `"outcome":"cancelled"`) {
		t.Fatalf("withdrawn request: %s", got)
	}
	if remaining := waitPending(t, queue, 1); remaining[0].ID != pending[1].ID {
		t.Fatalf("the wrong request is pending: %+v", remaining)
	}
	if err := queue.Select(pending[1].ID, "allow"); err != nil {
		t.Fatal(err)
	}
	if got := receive(); !strings.Contains(got, `"id":"p2"`) || !strings.Contains(got, `"optionId":"allow"`) {
		t.Fatalf("selected request: %s", got)
	}
}
