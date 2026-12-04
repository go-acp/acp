# Architecture

How the SDK works, and which protocol rules it enforces for you.

## Packages

```
acp                  protocol types, errors, Transport
client               the Client side
agent                the Agent side
transport            stdio, subprocess and in-process transports
state                optional session state and replay history
internal/acprpc      what client and agent share
internal/jsonrpc     bidirectional JSON-RPC 2.0 runtime
internal/cmd/acpgen  code generator for the pinned schema
```

Imports go one way: `internal/jsonrpc` <- `acp` <- `internal/acprpc` <- `client`, `agent`. `client` and `agent` do not import each other. `state` imports only `acp`, and fits both sides through their interfaces.

The connections and the session handle are interfaces, so a test can use a fake. A fake should embed the interface, so that methods added later do not break it. New optional hooks arrive as new optional interfaces, not as new methods on existing interfaces.

The SDK version and the ACP protocol version are not related.

## Connection model

Each connection runs a read goroutine, an ordered goroutine, a writer goroutine, and one goroutine for each incoming request.

- **Notifications** run their handler in receive order, one at a time. This gives backpressure to the peer.
- **Requests** do a short admission step in receive order, then run their handler in its own goroutine. For example, a prompt received before `session/cancel` is withdrawn, and a prompt received after it is not.
- **Responses** complete their call in receive order. So a call returns only after all earlier notifications are handled, for example the replay of a resume.

**A handler that runs in receive order must not wait for the peer**, because the response is in the queue behind it. A call made from such a handler fails at once with `ErrBlockingCall`. To call the peer, start a goroutine with its own context.

Outgoing notifications and calls wait until their message is written. Replies do not wait, so the read path never waits for the peer.

## Cancellation

- When the context of a call ends, the SDK sends `$/cancel_request` and the call returns `ctx.Err()`.
- A prompt is different, because an inserted prompt is a success. After a cancel, the SDK waits a short time for the outcome. If no outcome comes, the call returns `ErrPromptOutcomeUnknown`. The SDK sets an idempotency key on each prompt, so a retry is safe.
- An incoming `$/cancel_request` cancels the handler's context. The handler must still return.

## Shutdown and transports

- `Close` stops the connection at once and does not wait for handlers, so a handler can call it.
- `Wait` (Client) and `Serve` (Agent) return at the end of input, after the handlers finish and the queued messages are written.
- `Wait` returns the read error and the close error of the transport. So with `Command`, a crash of the Agent makes `Wait` return the exit error.
- A `Transport` carries whole messages. The stdio transports frame one message per line.
- A message that is too large ends the connection on both sides, because the SDK cannot know what the message was. The SDK tries to send `-32600` with a null id, then closes the connection. Pending calls fail as for any lost connection, and `Wait` or `Serve` returns an error that matches `ErrMessageTooLarge`. A custom transport gets the same result when `ReadMessage` returns an error that matches `ErrMessageTooLarge`.
- A line that is not JSON gets `-32700` with a null id, and the connection continues. Stray output on standard output is the usual cause.
- An Agent writes logs to standard error, never to standard output.
- `StartCommand` starts the Agent in its own process group on Unix, if the caller did not set `SysProcAttr`. So the Agent does not get Ctrl-C from the terminal: the Client owns its shutdown.
- `Command.Close` closes the standard input of the Agent and waits for the shutdown grace. Then it kills the Agent and its descendants: the process group on Unix, and the process tree with `taskkill` on Windows. On Unix, it also kills the descendants that stay after a normal exit.
- `Command.Close` reports a crash. When the output of the Agent ends before `Close` starts and the Agent then fails, `Close` returns an error that wraps the `*exec.ExitError`. After a requested shutdown, `Close` ignores the exit status.
- `Command.Close` returns in a bounded time. A descendant that keeps standard error open does not block it, because `StartCommand` sets `WaitDelay` if the caller did not.

## Client

- The Client gets session updates in receive order, and permission requests in their own goroutines, so it can wait for the user.
- Calls check initialization and the Agent's capabilities before they send.
- A call returns `ErrInvalidResponse` when the response is malformed or its result does not decode. The request may have taken effect. For a prompt, the error also matches `ErrPromptOutcomeUnknown`. `state.Store` treats such a close or delete as done.
- An `Observer` sees the traffic of the connection. It gets updates, incoming requests and results in receive order, one at a time, before the handler or the caller sees them. It gets each outgoing call before the request is sent, in send order. Each call gets one result, also when the send fails or the connection closes, and the result comes before the call returns. When the caller's context ends first, the result comes later, when it arrives. An Observer must be safe for concurrent use, must not block, and must not call the connection.
- An Observer that also implements `DisconnectObserver` learns when the connection ends. It gets one `ObserveDisconnect` after the last result and before `Done` closes. The error is nil when the Client closed the connection.
- `state.Store` applies the session updates as the spec defines. It gives a UI the current messages, tool calls, plans, children and activity of each session, and tells it when something changes.
- One `state.Store` serves one connection. At disconnect, the Store closes each session that is not closed or deleted, with its children, and marks their state as unconfirmed. It keeps the history, the recorded outcomes, and the last known state and background list in `LastKnownState` and `LastKnownBackground`, until a new state arrives. It does not invent an idle state, a cancel or an exit.
- `PermissionQueue` and `ElicitationQueue` hold open requests for a UI, and drop the requests that the Agent withdraws.

## Agent

The SDK answers `initialize`, and enforces the rules that do not depend on the Agent's logic:

- version negotiation, initialization order, and capability checks
- request checks, such as absolute paths, MCP transports, prompt content types and idempotency keys
- the error codes for unknown sessions and for requests that name a child session
- the session lifecycle: resume, close and delete of one session run one at a time. Before the close response, the SDK cancels the turn, answers open prompts, and cancels pending permission requests.

An Agent chooses one of two prompt modes:

- **`Serve(SessionServer)`** (recommended). The Agent runs one loop for each session. The SDK holds prompts in order, withdraws them on a cancel or a close, and sends the state updates around each turn.
- **`ServePrompts(PromptHandler)`**. The Agent answers each prompt itself. Use it for an adapter that owns its prompt flow.

**Session loop ends early.** If `ServeSession` returns while the session is active, the session stays active, and the SDK answers its open and later prompts with `-32603`. If the last state was not idle, the SDK also sends `idle` with the `error` stop reason. A close and a resume start a new loop. When the loop ends early or the session closes, a committed prompt without an answer is settled by its idempotency key through `PromptKeyLookup`. Otherwise the SDK waits `CommittedPromptGrace` for the Agent and then ends the connection.

**Replay.** With a `state.Store` as the recorder, the SDK records every update that the Agent sends, and can replay a session on resume. An Agent that persists its own history gives that history to the replay.

**Errors.** A handler returns an `*acp.Error` or an `ErrorCode` to send that code. Any other error sends `-32603` with a generic message, and the SDK logs the real error, so internal details do not go to the peer.

**Unstable methods.** Each implemented unstable method has its own optional interface. Without the capability, the Agent answers it with `-32601`, and the Client does not send it.

## Known limitations

- Decoding a large nested message costs about five times plain `encoding/json/v2`.
- A notification handler that blocks stops the connection.
- The stdio transport cannot interrupt a blocked read of standard input or a blocked write to standard output. Both end with the process.
- A close waits for the session loop to return, with no time limit.
- When a root session closes, the SDK does not wait for the turns of its children. Their late updates are dropped.
- Agent capabilities are static. An Agent cannot choose capabilities or auth methods for each Client.
- Unknown members of known objects are dropped, so a proxy cannot forward them unchanged.
- These unstable features are not implemented yet: providers, auth status, MCP over ACP, and proxy chains. The SDK answers them with `-32601`, and `Serve` refuses an Agent that advertises their capabilities.
