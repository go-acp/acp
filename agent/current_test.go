package agent

import (
	"context"
	"testing"

	"github.com/go-acp/acp"
	"github.com/go-acp/acp/state"
)

// a resume with a CurrentSource recorder sends the current session info and
// usage after the state, and a full info snapshot clears an unset title.
func TestSyncStateSendsCurrentValues(t *testing.T) {
	t.Parallel()
	store := &state.Store{}
	agent := &servingAgent{finished: make(chan acp.SessionID, 8)}
	agent.resume = func(ctx context.Context, request *acp.ResumeSessionRequest) error {
		return agent.conn.Session(request.SessionID).SyncState(ctx)
	}
	_, clientConn, client := newAgentHarness(t, agent, func(conn Conn) { agent.conn = conn }, &Options{Recorder: store}, nil)
	ctx := testContext(t)
	session, err := clientConn.NewSession(ctx, &acp.NewSessionRequest{Cwd: "/w"})
	if err != nil {
		t.Fatal(err)
	}
	out := agent.conn.Session(session.SessionID)
	for _, update := range []acp.SessionUpdate{
		&acp.SessionInfoUpdate{Title: acp.PatchValue("first"), UpdatedAt: acp.PatchValue("2026-12-02T10:00:00Z")},
		&acp.SessionInfoUpdate{Title: acp.PatchNull[string]()},
		&acp.UsageUpdate{Used: 10, Size: 100, Cost: acp.PatchValue(acp.Cost{Amount: 0.5, Currency: "USD"})},
		&acp.UsageUpdate{Used: 20, Size: 100},
	} {
		if err := out.Update(ctx, update); err != nil {
			t.Fatal(err)
		}
	}
	before := len(client.waitFor(t, func(updates []acp.SessionUpdate) bool {
		if len(updates) == 0 {
			return false
		}
		usage, ok := updates[len(updates)-1].(*acp.UsageUpdate)
		return ok && usage.Used == 20
	}))
	if _, err := clientConn.ResumeSession(ctx, &acp.ResumeSessionRequest{SessionID: session.SessionID, Cwd: "/w"}); err != nil {
		t.Fatal(err)
	}
	resumed := client.snapshot()[before:]
	if len(resumed) != 3 {
		t.Fatalf("resume sent %s; want state, info, usage", describe(resumed))
	}
	if _, ok := resumed[0].(*acp.IdleStateUpdate); !ok {
		t.Errorf("first update %T, want the idle state", resumed[0])
	}
	info, ok := resumed[1].(*acp.SessionInfoUpdate)
	if updatedAt, _ := info.UpdatedAt.Get(); !ok || !info.Title.IsNull() || updatedAt != "2026-12-02T10:00:00Z" {
		t.Errorf("info %+v, want a null title and the update time", resumed[1])
	}
	usage, ok := resumed[2].(*acp.UsageUpdate)
	if cost, _ := usage.Cost.Get(); !ok || usage.Used != 20 || cost.Amount != 0.5 {
		t.Errorf("usage %+v, want used 20 and the kept cost", resumed[2])
	}
}
