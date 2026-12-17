# Ekser: plan

A simple JSON-RPC 2.0 framework for Scala 3, in the spirit of [Sharaf](https://github.com/sake92/sharaf).
It grows out of the OpenRPC POC in openapi4s (branch `poc/openrpc`, folder `poc/openrpc`).

## Goals

- Plain JSON-RPC 2.0: requests, notifications, responses, errors, batches.
- Several transports behind small traits: stdio, Unix domain sockets, TCP, HTTP (Sharaf on the server, sttp on the
  client).
- Servers and clients. On duplex transports one `Peer` is both, so the server can push. Over HTTP the server and client
  are separate modules.
- Both directions on duplex transports: the server can send notifications and requests to the client.
- Blocking code on virtual threads. Errors are exceptions. No `F[_]`.
- JSON with tupson (`ba.sake.tupson.Json` as the AST).
- First user: deder's tooling protocol (server→client `Output`/`Log`/`Exit`).

## Non-goals

- No OpenRPC in ekser itself. Typed, spec-driven code comes only from openapi4s, which generates code that targets
  ekser. Ekser doesn't have its own typed method layer.
- No Scala Native or Scala.js for now. The code layout keeps the door open for Native (see Build).
- No WebSocket for now. It fits the `Connection` model and can come later.

## Decisions

| Topic | Decision |
|---|---|
| Spec | Optional, and only through openapi4s (OpenRPC → `XMethod`, `XClient`, `XServer` targeting ekser). |
| Batches | Supported on the server (spec compliance). The client doesn't send batches. |
| Cancellation | `$/cancelRequest` plus client timeouts, kept simple (see below). |
| Platforms | JVM only. Shared code in `src`, JDK-specific code in `src-jvm`. |
| Build | deder (`deder.pkl`), like querson and validson. |
| Concurrency | Every incoming request runs on its own virtual thread. Writes to a connection are serialized. |

## Architecture

```
ekser-core     protocol, params, handler, dispatcher, Peer, framing,
               JDK transports (stdio, Unix socket, TCP)
ekser-sharaf   HTTP server: a Sharaf route that dispatches JSON-RPC
ekser-sttp     HTTP client: an RpcClient on sttp (sttp also supports Scala Native)
```

`ekser-core` depends only on tupson and scribe (both support Scala Native). The JDK transports have no dependencies, so they live in `ekser-core/src-jvm`.

### Protocol (`ekser-core/src`)

```scala
enum RpcId { case Num(raw: String); case Str(value: String) }

enum Message:
  case Request(id: RpcId, method: String, params: Option[Json])
  case Notification(method: String, params: Option[Json])
  case Response(id: RpcId, result: Either[RpcError, Json])

case class RpcError(code: Int, message: String, data: Option[Json] = None)
object RpcError: // -32700 parse, -32600 invalid request, -32601 method not found, -32602 invalid params,
                 // -32603 internal, -32800 request cancelled
class RpcException(val error: RpcError) extends RuntimeException(error.message)
```

`MessageCodec` reads one message or a batch from a string and writes one back. A malformed message becomes the matching
error response. It doesn't throw.

### Params (`RpcParams`, from the POC's `JsonRpc.scala`)

```scala
val p = RpcParams.reader(params, ParamStructure.Either, "petId", "limit") // names in spec order
p.required[Int]("petId")      // -32602 when missing or the wrong type
p.optional[Int]("limit")
```

Positional params are mapped to names through the order given to `reader`. This is the API that generated code uses,
so it moves from generated support code into ekser.

### Handler

```scala
trait RpcHandler:
  def handle(ctx: RpcContext): Json   // the `result`; throw RpcException for an error response

case class RpcContext(
    method: String,
    params: Option[Json],
    id: Option[RpcId],           // None for a notification
    peer: Option[RpcClient],     // the other side on duplex transports; None over HTTP
    cancellation: Cancellation   // isCancelled / throwIfCancelled
)

object RpcHandler:
  def exceptions(next: RpcHandler)(mapper: PartialFunction[Throwable, RpcError]): RpcHandler // e.g. validation → -32602
  def logging(next: RpcHandler): RpcHandler     // one line per call: method, id, duration, error code
```

Hand-written handlers match on the method name:

```scala
val handler: RpcHandler = ctx => ctx.method match
  case "math.add" =>
    val p = RpcParams.reader(ctx.params, ParamStructure.Either, "a", "b")
    RpcResult(p.required[Int]("a") + p.required[Int]("b"))
  case other => throw RpcException(RpcError.methodNotFound(other))
```

The `XServer` that openapi4s generates is an `RpcHandler`: it looks up `XMethod.fromWireName(ctx.method)`, rejects an
unknown method with -32601 and then matches exhaustively, as in the POC.

### Dispatcher

`Dispatcher(handler)` takes a decoded `Message` or batch and returns what to send back:

- request → response
- notification → nothing (errors are logged, not sent)
- batch → the responses in one array. An empty batch → -32600. A batch of only notifications → nothing.
  Batch entries run concurrently on virtual threads.

Both the HTTP backend and `Peer` use it, so the protocol rules live in one place. Any exception other than
`RpcException` is logged and becomes -32603 with no details, so internals don't leak to clients.

### Duplex transports

```scala
trait Framing:                          // how messages are delimited on a byte stream
  def read(in: InputStream): Option[String]   // None at end of stream
  def write(out: OutputStream, message: String): Unit
object Framing:
  val NewlineDelimited: Framing
  val ContentLength: Framing            // LSP/BSP-style `Content-Length:` headers

trait Connection extends AutoCloseable:
  def in: InputStream
  def out: OutputStream

trait RpcClient:                        // what generated XClient code calls
  def request(method: String, params: Option[Json]): Json
  def notify(method: String, params: Option[Json]): Unit

final class Peer(conn: Connection, handler: RpcHandler = RpcHandler.methodNotFound,
                 framing: Framing = Framing.NewlineDelimited, name: String = "ekser-peer",
                 requestTimeout: Option[FiniteDuration] = None) extends RpcClient, AutoCloseable
```

`Peer` is the POC's `Peer.scala`, generalized: one reader thread, one writer thread, `id` correlation for outgoing
requests, a virtual thread per incoming request, and pending calls failed when the connection closes.

JDK transports (`src-jvm`):

```scala
object Stdio:      def connection(redirectSystemOut: Boolean = true): Connection // this process as a server
                   def launch(command: Seq[String]): Connection                  // a child process as a server
object UnixSocket: def connect(path: Path): Connection
                   def serve(path: Path)(onConnect: Connection => Unit): RunningServer
object Tcp:        def connect(host: String, port: Int): Connection
                   def serve(host: String, port: Int)(onConnect: Connection => Unit): RunningServer
```

Running a server:

```scala
UnixSocket.serve(path) { conn => Peer(conn, RpcHandler.exceptions(handler)) }
```

### Cancellation (kept simple)

- **Incoming:** `Peer` keeps the in-flight requests by id. On `$/cancelRequest {"id": ...}` it marks that request's
  `Cancellation` and interrupts its thread. The response is -32800, unless the handler already finished.
  Handlers that loop can call `ctx.cancellation.throwIfCancelled()`. Blocking calls react to the interrupt.
- **Outgoing:** `Peer.request(method, params, timeout)`, or `requestTimeout` for every request, sends
  `$/cancelRequest` when the time runs out and throws `RpcException(-32800)`. Interrupting the calling thread also
  cancels the request. A response that arrives later is ignored.
- **Writes never come from callers or handlers.** A single writer thread drains a queue. An interrupt during a write
  closes a socket channel, so interrupting handlers or callers must never touch the connection. `close()` sends what's
  queued first, waiting at most 2 seconds.
- **Closing a peer** cancels its in-flight handlers.
- **HTTP:** no cancellation. Each request has its own HTTP exchange, so the client relies on its HTTP timeout.

### HTTP

- **Server (`ekser-sharaf`):** `EkserRoutes(handler, path = Path("rpc"))` returns Sharaf `Routes` for `POST /rpc`.
  It reads the body, runs `Dispatcher` and returns `200` with `application/json`, errors included. When there's
  nothing to send back (notifications only), it returns `204 No Content`. It merges with other routes and runs on any
  Sharaf backend. `ctx.peer` is `None`, since HTTP has no server push.
- **Client (`ekser-sttp`):** `SttpRpcClient(uri, backend, headers = Map.empty, timeout = None)` implements `RpcClient`
  with sttp's synchronous API. The caller owns and closes the `SyncBackend`. Transport failures (no connection, an
  HTTP error that isn't a JSON-RPC response, a timeout) throw `RpcException(-32603)` with the cause attached. sttp runs
  on Scala Native too.

## Build (deder)

`deder.pkl` follows querson and validson: `baseTemplate` with Scala 3.9.0, `-deprecation`, `-Wunused:all`, `-explain`,
`-Yexplicit-nulls`, pom settings for `ba.sake`, plus munit test modules with JUnit XML reports.

- `ekser-core`: depends on tupson 0.34.0, the version published Sharaf 0.25.0 is built with (tupson 0.36.0 changed
  `writeJson` binary-incompatibly). Bump both together. Sources in `src` (shared) and `src-jvm` (JDK). For now this is a plain JVM module.
  Moving it to `CreateCrossModules` adds Native later without moving files.
- `ekser-sharaf`: depends on `ekser-core` and `sharaf-core`. Tests use `sharaf-undertow` or `sharaf-potateh`.
- `ekser-sttp`: depends on `ekser-core` and sttp client4.

## Phases

1. ✅ **Core protocol:** `RpcId`, `Message`, `RpcError`/`RpcException`, `MessageCodec`, `RpcParams`, `RpcResult`,
   `RpcHandler` with its exceptions and logging middleware, `Dispatcher` with batches. Unit tests for every error code
   and the batch edge cases.
2. ✅ **Peer and transports:** `Framing` (newline-delimited and Content-Length), `Peer`, `Stdio`, `UnixSocket`, `Tcp`.
   End-to-end tests over in-memory pipes and a Unix socket: concurrent calls on one connection, server push, closed
   connections.
3. ✅ **Cancellation:** `$/cancelRequest` incoming and outgoing, plus client timeouts.
4. ✅ **HTTP:** `ekser-sharaf` routes and `SttpRpcClient` in `ekser-sttp`. End-to-end test against a real Sharaf server, including a
   batch.
5. **deder:** move deder's tooling protocol onto ekser.
6. **openapi4s:** point the OpenRPC generator at ekser. Generated code no longer includes `JsonRpc.scala`: `XClient`
   takes an `RpcClient`, and `XServer` is an `RpcHandler`.

## Open questions

- Server→client notifications in OpenRPC: the shape of the `x-` extension, settled when openapi4s generates deder's
  protocol (phase 6).
