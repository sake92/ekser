# Ekser

A simple JSON-RPC 2.0 framework for Scala 3, in the spirit of [Sharaf](https://github.com/sake92/sharaf).

- Blocking code on virtual threads, errors as exceptions, no `F[_]`
- Transports: stdio, Unix domain sockets, TCP, HTTP (Sharaf on the server, sttp on the client)
- Both directions on one connection: the server can call and notify the client
- Batches, notifications, LSP-style cancellation (`$/cancelRequest`) and request timeouts
- Newline-delimited or LSP/BSP-style `Content-Length` framing
- JSON with [Tupson](https://github.com/sake92/tupson)

Not released yet, but every push to `main` publishes snapshots. To see how the pieces connect, read
[ARCHITECTURE.md](ARCHITECTURE.md).

## Installation

Snapshots are in the Sonatype snapshot repository (`https://central.sonatype.com/repository/maven-snapshots/`):

```scala
//> using repository https://central.sonatype.com/repository/maven-snapshots/
//> using dep ba.sake::ekser-core:0.1.0-SNAPSHOT
//> using dep ba.sake::ekser-sharaf:0.1.0-SNAPSHOT // HTTP server
//> using dep ba.sake::ekser-sttp:0.1.0-SNAPSHOT   // HTTP client
```

## Modules

| Module | What it is |
|---|---|
| `ekser-core` | Protocol, dispatcher, `Peer`, framing, and stdio, Unix socket and TCP transports. Depends on tupson and scribe. |
| `ekser-sharaf` | HTTP server: `EkserRoutes`, a Sharaf route for `POST /rpc` |
| `ekser-sttp` | HTTP client: `SttpRpcClient` |

## Hello world: Unix socket server and client

Routes match a method name to its result, like Sharaf's routes match a method and a path. Throw `RpcException` to
respond with an error. `RpcHandler(routes)` answers -32601 for a method no route matches.

```scala
import java.nio.file.Path
import ba.sake.tupson.JsonRW
import ba.sake.ekser.*

val routes = RpcRoutes {
  case "add" =>
    case class Params(a: Int, b: Int) derives JsonRW
    val p = RpcContext.current.paramsAs[Params]
    RpcResult(p.a + p.b)
}
val handler = RpcHandler(routes)

@main def server(): Unit = {
  val server = UnixSocket.serve(Path.of("/tmp/calc.sock")) { conn => Peer(conn, handler) }
  println(s"Listening on ${server.address}") // runs until the process is stopped or server.close()
}
```

`paramsAs` decodes the params into a case class, which can be local to the method's `case`. Its field names are the
param names and its field order their positions, so params sent by name (`{"a": 2, "b": 3}`) and by position
(`[2, 3]`) both work. `Option` fields may be left out. A missing or mistyped param is answered with -32602. Unknown params are ignored, so a newer client can send
an optional param an older server doesn't know yet.
For anything else, `RpcContext.current.params` is the raw JSON.

`RpcContext.current` is the call being handled, like Sharaf's `Request.current`: its method, params, id, the other
side (`peer`) and its `cancellation`.

The client is a `Peer` too:

```scala
import java.nio.file.Path
import ba.sake.ekser.*

@main def client(): Unit = {
  val peer = Peer(UnixSocket.connect(Path.of("/tmp/calc.sock")))
  try {
    val result = peer.request("add", RpcParams.byName("a" -> RpcParams.encode(2), "b" -> RpcParams.encode(3)))
    println(RpcResult.decode[Int](result)) // 5
  } finally peer.close()
}
```

An error response throws `RpcException`, with the error's code, message and data in `e.error`.

## Server push

Both ends of a connection are equal. A call gets the other side as `RpcContext.current.peer`, to notify it or call it back:

```scala
val routes = RpcRoutes {
  case "build" =>
    val ctx = RpcContext.current
    val peer = ctx.peer.get // the client, on duplex transports
    for step <- 1 to 3 do {
      ctx.cancellation.throwIfCancelled()
      peer.notify("progress", RpcParams.byName("step" -> RpcParams.encode(step)))
    }
    RpcResult("done")
}
```

The client handles the notifications with its own routes:

```scala
val clientRoutes = RpcRoutes {
  case "progress" =>
    println(s"progress: ${RpcContext.current.params}")
    Json.Null
}
val peer = Peer(conn, RpcHandler(clientRoutes))
peer.request("build", None)
```

## Transports

Every transport has a server side and a client side:

| Transport | Server side | Client side |
|---|---|---|
| Unix socket | `UnixSocket.serve(path)` | `UnixSocket.connect(path)` |
| TCP | `Tcp.serve(host, port)` | `Tcp.connect(host, port)` |
| stdio | `Stdio.connection()`: this process is the server | `Stdio.launch(command)`: starts the server as a child process |
| HTTP | `EkserRoutes(handler)` (ekser-sharaf) | `SttpRpcClient(uri, backend)` (ekser-sttp) |

On Unix sockets, TCP and stdio, "server" and "client" only mean who listens and who connects. Once connected, both
ends are a `Peer`, and either one can send requests and notifications. That's what makes server push work. Only HTTP
is one-way: the client calls, and the server answers.

```scala
// TCP
val server = Tcp.serve("127.0.0.1", 9000)(conn => Peer(conn, handler))
val peer = Peer(Tcp.connect("127.0.0.1", 9000))

// stdio; System.out is redirected to stderr so logs can't corrupt the protocol
Peer(Stdio.connection(), handler, Framing.ContentLength).awaitClosed()

// a child process as the server
val peer = Peer(Stdio.launch(Seq("my-server", "--stdio")), framing = Framing.ContentLength)
```

Both sides must use the same framing: `Framing.NewlineDelimited` (the default) or `Framing.ContentLength`.

## Timeouts and cancellation

```scala
import scala.concurrent.duration.*

val peer = Peer(conn, requestTimeout = Some(30.seconds)) // the default for every request
try peer.request("build", None, timeout = Some(5.seconds))
catch { case e: RpcException if e.error.code == RpcError.RequestCancelledCode => println("timed out") }
```

When a request times out, or its calling thread is interrupted, the peer sends `$/cancelRequest`. The other side
interrupts the handler and responds with -32800. Handlers that don't block can check
`RpcContext.current.cancellation.throwIfCancelled()`.

## HTTP

The server is a Sharaf route, so it runs on any Sharaf backend and merges with other routes:

```scala
import ba.sake.sharaf.potateh.PotatehSharafServer
import ba.sake.ekser.sharaf.EkserRoutes

@main def httpServer(): Unit =
  PotatehSharafServer(EkserRoutes(handler), host = "localhost", port = 8181).start()
```

Responses come back as `200` with JSON, errors included. A request with only notifications gets `204 No Content`.
HTTP can't call the client back, so `RpcContext.current.peer` is `None`.

The client uses sttp. The caller owns the backend and closes it:

```scala
import sttp.client4.{DefaultSyncBackend, UriContext}
import ba.sake.ekser.*
import ba.sake.ekser.sttp.SttpRpcClient

@main def httpClient(): Unit = {
  val backend = DefaultSyncBackend()
  try {
    val client = SttpRpcClient(uri"http://localhost:8181/rpc", backend)
    val result = client.request("add", RpcParams.byPosition(RpcParams.encode(2), RpcParams.encode(3)))
    println(RpcResult.decode[Int](result)) // 5
  } finally backend.close()
}
```

## Grouping methods

Routes are partial functions, so methods can live in separate groups, one per feature or per OpenRPC tag, and be
merged into one handler. The first group that matches a method wins:

```scala
val mathRoutes = RpcRoutes {
  case "add"    => ...
  case "divide" => throw RpcException(RpcError.notImplemented("divide"))
}
val userRoutes = RpcRoutes {
  case "whoami" => ...
}
val handler = RpcHandler(RpcRoutes.merge(Seq(mathRoutes, userRoutes)))
```

`RpcError.notImplemented` is for a method that exists but has no implementation yet. JSON-RPC has no code for that, so
ekser uses -32000, the first code of the range the spec leaves to servers.

## Middleware

Handlers compose like Sharaf handlers. An `RpcHandler` is also a plain function from `RpcContext` to the result, for
the rare handler that doesn't fit routes:

```scala
val app = RpcHandler.logging( // one log line per call
  RpcHandler.exceptions(handler) { // map your exceptions to errors
    case e: IllegalArgumentException => RpcError.invalidParams(e.getMessage)
  }
)
```

Any other exception is logged and answered with -32603, without details, so internals don't leak to clients.

## Typed clients and servers from OpenRPC

Planned: [OpenApi4s](https://github.com/sake92/openapi4s) will generate typed clients and servers from an
[OpenRPC](https://spec.open-rpc.org/) document. The generated client calls through any `RpcClient` (a `Peer` or an
`SttpRpcClient`), and the generated server is an `RpcHandler`.

## Building

Ekser uses [deder](https://github.com/sake92/deder):

```sh
deder exec -t compile
deder exec -t test
```
