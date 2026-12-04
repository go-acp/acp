# AGENTS.md

Guidance for coding agents that work in this repository. Read [README.md](README.md) for what the SDK is, [docs/architecture.md](docs/architecture.md) for how it behaves, and [docs/development.md](docs/development.md) for the commands. This file has the rules and the lessons that are not in those documents.

## Before you commit

Run the same checks as CI. All must pass.

```
test -z "$(gofmt -l .)"
go vet ./...
go test -race -count=1 ./...
golangci-lint run ./...          # v2, the version in .github/workflows/ci.yml
go generate ./... && git diff --exit-code -- protocol.gen.go methods.gen.go
```

CI does not run on Windows for each push. A nightly workflow tests a subset of the packages on Windows. In the tests of `transport`, `internal/jsonrpc`, `internal/acprpc` and `client`, do not use POSIX-only paths.

## Rules

- **No code comments.** Hand-written Go code has no doc comments and no inline comments. Each package has a short `doc.go` that says what the package is for. The code and the docs in `docs/` explain the rest. Do not document single functions in `docs/`.
- **Do not edit generated or imported files.** `*.gen.go` comes from `go generate`. `schema/` comes from upstream through `scripts/update-schema.sh`. To change generated code, change the generator in `internal/cmd/acpgen`.
- **Standard library only.** Do not add dependencies. JSON goes through `encoding/json/v2` and the codec in this package.
- **Each bug fix has a regression test.** Prefer a test that connects a real Client and Agent (for example with `transport.Pipe`) and checks what a user of the API sees. Test internal functions only when the public API cannot reach the case. Put a test for a spec rule in the `spec_*_test.go` file of its area.
- **Tests must not leak.** Every goroutine, pipe and subprocess that a test starts must stop before the test ends. Give each wait a deadline, so that a bug fails the test and does not hang it.
- **Interfaces.** The SDK implements the connections and `agent.Session`. They can get new methods, so a fake must embed the interface. An interface that users implement (a handler, an `Observer`) never gets a new method: new hooks come as new optional interfaces. Before v1, a minor version can break the API; keep breaks rare and deliberate.
- **Commits.** Conventional commit titles (`feat:`, `fix:`, `test:`, `docs:`, `chore:`, `ci:`), title only. The repository is public: do not rewrite pushed history, and do not reference private or local-only projects.

## The spec

The SDK implements ACP protocol version 2 and follows the upstream `main` branch of [agentclientprotocol/agent-client-protocol](https://github.com/agentclientprotocol/agent-client-protocol). `schema/VERSION` names the pinned commit. The prose spec is in that repository under `docs/protocol/v2` at the same commit. When the code and the spec disagree, the spec at the pinned commit wins. When the spec is unclear, write down the question; do not guess silently.

Unstable schema items are generated in package `acp` and marked `Unstable:`. The SDK refuses to serve a capability that it does not implement.

## Behavior that is easy to break

These rules came from bugs and from black-box tests against real processes. Read the matching section of `docs/architecture.md` before you change one of them.

- **Never invent an outcome.** If the SDK does not know whether a prompt was inserted, the call returns `ErrPromptOutcomeUnknown`. Do not change that to a success or a rejection. A committed prompt whose session loop ends is settled through `PromptKeyLookup`, then a grace time, then the end of the connection.
- **The Store records what the Agent said.** It does not invent idle, cancel, completion or exit. A repeated idle snapshot is context, not a completion. At disconnect, `State` becomes nil (unconfirmed) and the last state moves to `LastKnownState`.
- **One snapshot on resume.** An Agent seeds a loaded session with `RestoreState`, then replays, then calls `SyncState`. `SetBackground` before the replay sends an extra snapshot, and with a non-empty list it lists items before their announcement.
- **Message limits.** A message over the size limit ends the connection. Invalid JSON gets `-32700`, and the connection continues.
- **Shutdown.** The Client owns the Agent process. `Command.Close` closes stdin, waits a grace time, then kills the process tree, and it reports an exit error only for an exit that the Client did not request. `session/close` waits until the session handler returns.
- **Cancellation.** After a cancel, `Session.Update` still sends, because the Agent must send its final updates. An Agent loop must check its context to stop.
- **Ordering.** Notifications and responses are handled in receive order. A handler that runs in receive order must not wait for the peer; a call from it fails with `ErrBlockingCall`.

## Black-box testing

Unit tests in this repository check the API and the spec rules. Behavior across real processes (crashes, slow readers, large messages, peers that break the protocol, interop with other SDKs) needs end-to-end flows with a recorded wire transcript. When you change connection, shutdown, resume or Store behavior, test it against a real Agent process as well, and read the wire transcript, not only the test result. The [ACP TCK](https://github.com/agentclientprotocol/acp-tck) and the official TypeScript and Rust SDK examples are useful peers.

Fix the findings that matter: wrong outcomes, hangs, lost data, leaked processes, or violations of a spec MUST. Record minor findings and move on.
