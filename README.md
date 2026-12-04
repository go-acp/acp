# acp

A Go (golang) SDK for the [Agent Client Protocol](https://agentclientprotocol.com) (ACP).

This is an independent project, not affiliated with the ACP project.

```
go get github.com/go-acp/acp@latest
```

Requires Go 1.27. No dependencies outside the standard library.

## Status

- **Protocol:** ACP version 2. The SDK tracks the v2 schema on upstream `main`, ahead of the v2 releases. The pinned commit is in [`schema/VERSION`](schema/VERSION). Items that only the unstable schema has are marked `Unstable:` in their docs.
- **Versioning:** until v1.0.0, a minor release can change the API.
- **Conformance:** an example agent built on the SDK passes the official [`acp-tck`](https://github.com/agentclientprotocol/acp-tck) in v2 mode, and interoperates with the official TypeScript and Rust SDKs.

## Packages

| Package | Contents |
| --- | --- |
| [`acp`](https://pkg.go.dev/github.com/go-acp/acp) | Protocol types, errors, and the `Transport` interface |
| [`client`](https://pkg.go.dev/github.com/go-acp/acp/client) | The Client side of a connection |
| [`agent`](https://pkg.go.dev/github.com/go-acp/acp/agent) | The Agent side of a connection |
| [`transport`](https://pkg.go.dev/github.com/go-acp/acp/transport) | Transports over stdio, a subprocess, or an in-process pipe |
| [`state`](https://pkg.go.dev/github.com/go-acp/acp/state) | Optional session state built from updates, and history for replay |

## Documentation

- [Getting started](docs/getting-started.md): a minimal Client and Agent.
- [Architecture](docs/architecture.md): the connection model, cancellation, what the SDK enforces, and known limitations.
- [Protocol types](docs/protocol-types.md): how the schema maps to Go types.
- [Development](docs/development.md): tests, code generation, and schema updates.

## License

MIT. The files in [`schema/`](schema/) and [`testdata/spec_examples.json`](testdata/spec_examples.json) come from the [ACP specification](https://github.com/agentclientprotocol/agent-client-protocol) and keep its Apache-2.0 license, in [`schema/LICENSE`](schema/LICENSE).
