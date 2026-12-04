// Package acp has the types of the Agent Client Protocol (ACP), protocol
// version 2, and the parts that both sides of a connection share.
//
// ACP is JSON-RPC 2.0 between a Client (an editor or another user interface)
// and an Agent. This package has the protocol types, generated from the
// pinned ACP JSON schemas, the protocol errors ([Error], [ErrorCode]), and
// the [Transport] interface.
//
// The types cover the unstable schema (schema.unstable.json). A type,
// field, variant, value or method that only the unstable schema has is
// marked "Unstable:" in its doc. It can change or go away with any schema
// update.
//
// The sides of a connection are in other packages:
//
//   - package agent: the Agent side, agent.New.
//   - package client: the Client side, client.New.
//   - package transport: transports over byte streams, standard input and
//     output, and Agent subprocesses.
//   - package state: a Client's view of its sessions, built from updates.
//
// This module is an independent project, not affiliated with the ACP project.
package acp

//go:generate go run ./internal/cmd/acpgen -schema schema -out .

// ProtocolVersion2 is ACP protocol version 2, the version that this
// package implements.
const ProtocolVersion2 ProtocolVersion = 2
