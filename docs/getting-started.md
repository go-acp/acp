# Getting started

These sketches show the shape of each side.

## A Client

```go
agentProcess, err := transport.StartCommand(exec.Command("my-agent"), nil)
store := new(state.Store)
conn := client.New(agentProcess, myHandler, &client.Options{Observer: store})
defer conn.Close()

_, err = conn.Initialize(ctx, &acp.InitializeRequest{
	Info: acp.Implementation{Name: "my-client", Version: "1.0.0"},
})
session, err := conn.NewSession(ctx, &acp.NewSessionRequest{Cwd: "/abs/path"})

_, err = conn.Prompt(ctx, &acp.PromptRequest{
	SessionID: session.SessionID,
	Prompt:    []acp.ContentBlock{&acp.TextContent{Text: "hello"}},
})
// Prompt returns when the Agent inserts the message. The work continues
// and ends with an idle state update.
final, err := store.Wait(ctx, session.SessionID, func(s *state.Session) bool {
	return s.Completions > 0
})
```

`myHandler` implements `client.Handler`, which receives session updates and permission requests. The `state.Store` turns the updates into the current state of each session.

## An Agent

```go
store := new(state.Store) // records the updates the Agent sends, for replay
conn := agent.New(transport.Stdio(nil), &agent.Options{
	Info:     acp.Implementation{Name: "my-agent", Version: "1.0.0"},
	Recorder: store,
})
if err := conn.Serve(&myAgent{conn: conn, store: store}); err != nil {
	// ...
}

func (a *myAgent) ServeSession(ctx context.Context, session agent.Session) error {
	for {
		prompt, err := session.NextPrompt(ctx)
		if err != nil {
			return err
		}
		if err := prompt.Insert(ctx, newMessageID()); err != nil {
			continue // withdrawn by session/cancel or session/close
		}
		_ = session.RunTurn(ctx, func(ctx context.Context) (acp.StopReason, error) {
			return a.respond(ctx, session, prompt.Request()) // sends updates with session.Update
		})
	}
}
```

`myAgent` implements `agent.Handler` for session setup, and `agent.SessionServer` for the work of each session. The SDK answers `initialize`, checks requests, keeps prompts in order, and enforces the session lifecycle. See [Architecture](architecture.md#agent) for what the SDK does and what the Agent does.
