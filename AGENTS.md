# AGENTS.md

Ekser is a JSON-RPC 2.0 framework for Scala 3, in the spirit of [Sharaf](https://github.com/sake92/sharaf). Typed,
spec-driven code comes only from [OpenApi4s](https://github.com/sake92/openapi4s) (OpenRPC), which generates code that
targets ekser. Don't add a separate typed method layer here.

## Build

This project uses **deder**, not sbt or mill. Config lives in `deder.pkl`.

```sh
brew install sake92/tap/deder                       # once
deder exec -t compile                               # compile all modules
deder exec -t test                                  # run all tests
deder exec -t test -m ekser-core-jvm-test-3.9.0     # test one module
deder exec -t test -m ekser-core-jvm-test-3.9.0 -- ba.sake.ekser.PeerSuite  # one suite
deder exec -t runMvnApp fmt                         # format with scalafmt
deder exec -t publishLocal                          # publish locally
```

## Layout

| Directory | Package | What it is |
|---|---|---|
| `ekser-core` | `ba.sake.ekser` | Protocol, dispatcher, `Peer`, framing, stdio/Unix socket/TCP transports |
| `ekser-sharaf` | `ba.sake.ekser.sharaf` | HTTP server as Sharaf routes. Its tests are the HTTP end-to-end tests, client included. |
| `ekser-sttp` | `ba.sake.ekser.sttp` | HTTP client on sttp client4 |

- Scala 3 only. JVM only for now, but kept ready for Scala Native: modules are `CreateCrossModules` with only the JVM
  modules registered. Shared code goes in `src/`, JDK-specific code in `src-jvm/` (tests: `test/src`, `test/src-jvm`).
  Keep JVM-only APIs (virtual threads, NIO channels, `ProcessBuilder`) out of `src/`; `Concurrency` in `src-jvm` is the
  seam for threads.
- `ekser-core` depends only on tupson and scribe. Don't add dependencies to it; put integrations in their own module.
- tupson is pinned to the version published Sharaf is built with (see the comment in `deder.pkl`). Bump them together,
  or the HTTP tests fail at runtime with `NoSuchMethodError`.
- Tests use **munit** (`munit.FunSuite`). Transport tests use real connections: in-memory pipes
  (`TestConnections.pipes()`), Unix sockets, TCP on port 0, a real Sharaf server for HTTP.
- Scalafmt 3.7.15, max 120 chars per line.
- Compiled with `-Yexplicit-nulls` and `-Wunused:all`: keep compilation free of warnings.

## Design rules

- Blocking code on virtual threads, errors as exceptions (`RpcException`), no `F[_]`.
- Protocol rules (batches, notifications, error codes) live in `Dispatcher`, so every transport behaves the same.
  Transports only move bytes.
- `Peer` writes only from its single writer thread. Callers and handlers queue messages and never write to the
  connection: an interrupt during a write closes a socket channel, and cancellation interrupts handlers.
- Threads that block for a connection's or a server's whole life (accept loop, `Peer` reader and writer) are platform
  threads. Only per-call work runs on virtual threads: a long blocking read can pin a virtual thread to one of the few
  carrier threads. Tests run with `-Djdk.virtualThreadScheduler.parallelism=2`, like a small CI runner, so starvation
  shows up locally.
- Exceptions other than `RpcException` become -32603 without details; never send exception messages to clients.
- Logging is Scribe, not SLF4J or `println`. `Stdio` servers must not print to stdout.

## Release

- Pushes to `main` publish snapshots (`0.1.0-SNAPSHOT`, derived from git) to the Sonatype snapshot repository, after
  the tests pass (`.github/workflows/ci.yml`).
- Releases are tag-based: `./scripts/release.sh <X.Y.Z>` commits, tags and pushes; `release.yml` tests and publishes
  to Maven Central.

## Conventions

- Never commit specs or plans.
- Work on branches in git worktrees under `.worktrees/` (gitignored), e.g. `git worktree add .worktrees/<name> -b <name>`.
