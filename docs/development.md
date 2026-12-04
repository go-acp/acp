# Development

```
go generate ./...        # regenerate the protocol types from schema/
go test -race ./...
go vet ./...
golangci-lint run ./...
```

CI runs these steps on Linux and macOS, and fails if the generated code is not current. A nightly workflow builds and vets on Windows, and runs the tests of the packages that do not use POSIX paths.

## Tests

Tests connect a Client and an Agent in one process. The main suites:

- **Spec examples.** Every JSON-RPC example of the v2 spec pages is decoded, encoded again, and compared. The examples are in `testdata/spec_examples.json`.
- **Spec rules.** Each `spec_*_test.go` file checks the MUST and SHOULD rules of one area of the spec. Put a test for a spec rule in the file of its area.
- **Generated code.** Tests check the generated types against both schemas, and check that exactly the unstable items are marked `Unstable:`.
- **State rules.** A test checks the `state` Store against the state rules of the schema.
- **Fuzzing.** A fuzz test checks that decoding never panics and that encoding is stable.
- **Subprocesses.** The `transport` tests run the test binary again as an Agent process, selected by an environment variable. They check `StartCommand`, `Stdio`, and the shutdown of the process tree.

A bug fix needs a regression test.

## Moving to a newer schema

```
scripts/update-schema.sh main                    # the latest upstream commit (usual case)
scripts/update-schema.sh <commit>                # a specific upstream commit
scripts/update-schema.sh schema-v2.0.0-beta.5    # a release tag
```

The script needs `gh`, `git`, `jq` and `go`. It updates `schema/`, prints the schema changes, regenerates the types and the spec examples, prints the incompatible Go API changes, and runs the tests.

If the generator fails on a new construct, extend the generator. If it fails because the unstable schema changes a stable item, report it upstream.

