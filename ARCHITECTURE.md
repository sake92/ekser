# Architecture

How ekser's pieces connect, following a Unix socket server from `serve` to a response. For usage, see the
[README](README.md).

## The big picture

Ekser has four layers. Each one only knows the layer below it:

- **Transports** (`UnixSocket`, `Tcp`, `Stdio`) open byte streams and hand out `Connection`s.
- **Framing** cuts a byte stream into messages: one per line, or LSP-style `Content-Length` headers.
- **`Peer`** owns one connection. It matches responses to requests, runs incoming calls on their own threads, and
  writes from one writer thread.
- **`Dispatcher`** holds the protocol rules (batches, notifications, error codes) and calls your `RpcHandler`.

HTTP skips the two middle layers, because HTTP already frames messages and pairs each request with its response.

```mermaid
flowchart TB
    subgraph app["Your code"]
        handler["RpcHandler<br/>(RpcHandler(routes), or XServer from openapi4s)"]
        caller["Calling code<br/>(directly, or XClient from openapi4s)"]
    end

    subgraph core["ekser-core"]
        dispatcher["Dispatcher<br/>protocol rules"]
        peer["Peer<br/>one per connection"]
        framing["Framing<br/>NewlineDelimited / ContentLength"]
        conn["Connection<br/>in + out byte streams"]
        transports["UnixSocket / Tcp / Stdio"]
    end

    subgraph sharaf["ekser-sharaf"]
        routes["EkserRoutes<br/>POST /rpc"]
    end

    subgraph sttp["ekser-sttp"]
        sttpClient["SttpRpcClient"]
    end

    caller -- "RpcClient.request / notify" --> peer
    caller -- "RpcClient.request / notify" --> sttpClient
    peer --> dispatcher
    routes --> dispatcher
    dispatcher -- "handle(ctx)" --> handler
    peer --> framing
    framing --> conn
    transports -- "creates" --> conn
    sttpClient -. "HTTP" .-> routes
```

## Core types

```mermaid
classDiagram
    direction LR

    class RpcHandler {
        <<trait>>
        handle(ctx: RpcContext) Json
    }
    class RpcRoutes {
        definition: RpcContext ?=> PartialFunction[String, Json]
        merge(routes)$ RpcRoutes
    }
    class RpcContext {
        method: String
        params: Option[Json]
        id: Option[RpcId]
        peer: Option[RpcClient]
        cancellation: Cancellation
    }
    class RpcClient {
        <<trait>>
        request(method, params) Json
        notify(method, params) Unit
    }
    class Peer {
        request(method, params, timeout) Json
        awaitClosed() Unit
        close() Unit
    }
    class SttpRpcClient
    class Dispatcher {
        dispatch(call, peer, cancellation) Option[Response]
        dispatchJson(json, peer) Option[Json]
    }
    class Connection {
        <<trait>>
        in: InputStream
        out: OutputStream
    }
    class Framing {
        <<trait>>
        read(in) Option[String]
        write(out, message) Unit
    }
    class RunningServer {
        <<trait>>
        address: SocketAddress
        close() Unit
    }
    class Message {
        <<sealed>>
    }
    class Request
    class Notification
    class Response

    RpcClient <|.. Peer
    RpcClient <|.. SttpRpcClient
    Peer --> Connection : owns
    Peer --> Framing : uses
    Peer --> Dispatcher : incoming calls
    Dispatcher --> RpcHandler : calls
    RpcHandler ..> RpcContext : gets
    RpcHandler ..> RpcRoutes : RpcHandler(routes)
    RpcContext --> RpcClient : peer, to call back
    Message <|-- Request
    Message <|-- Notification
    Message <|-- Response
```

`Request` and `Notification` are both `Message.Call`s. `RpcContext.peer` is the `Peer` itself on duplex
transports, so a handler can call the other side back. Over HTTP it's `None`.

`RpcHandler(routes)` turns `RpcRoutes` into a handler: it puts the `RpcContext` in scope as a given (read with
`RpcContext.current`, like Sharaf's `Request.current`) and runs the route that matches the method, or answers -32601.
Routes are partial functions, so `RpcRoutes.merge` combines groups of methods into one handler.

## A Unix socket server, step by step

The README's server:

```scala
val server = UnixSocket.serve(Path.of("/tmp/calc.sock")) { conn => Peer(conn, handler) }
```

### Starting up and accepting connections

`UnixSocket.serve` replaces a stale socket file, binds, and starts the accept loop. The accept loop runs on a
**non-daemon** platform thread, so a running server keeps the process alive. Every accepted connection gets its own
virtual thread for your `onConnect` callback, which builds a `Peer`. The `Peer` starts its reader and writer threads
in its constructor.

```mermaid
sequenceDiagram
    autonumber
    participant main as main
    participant us as UnixSocket.serve
    participant st as SocketTransport
    participant acc as accept thread<br/>(platform, non-daemon)
    participant cb as connection thread<br/>(virtual)
    participant peer as Peer

    main->>us: serve(path)(onConnect)
    us->>us: Files.deleteIfExists(path)
    us->>st: serve(UNIX, address, ...)
    st->>st: ServerSocketChannel.open + bind
    st->>acc: spawnNonDaemon("ekser-unix-accept")
    st-->>main: RunningServer
    loop for every client
        acc->>acc: server.accept() blocks
        acc->>cb: spawn("ekser-unix-connection")
        cb->>peer: onConnect(conn) = Peer(conn, handler)
        peer->>peer: spawn reader and writer threads
    end
```

`RunningServer.close()` closes the server channel, which ends the accept loop. It then closes every connection it
accepted and deletes the socket file.

### Threads inside a Peer

One `Peer` uses three kinds of threads. Only the reader reads from the connection, and only the writer writes to it.
Everything else puts messages on the `outbox` queue.

The reader and writer are platform threads, because they block on the connection for its whole life. A virtual thread
blocked in a read that pins it (a stream that blocks inside `synchronized`, for example) would hold one of the few
carrier threads for as long as the connection is open, and a handful of connections would starve every handler. Calls
run on virtual threads, since there can be many of them and they're short-lived.

```mermaid
flowchart LR
    socket[("socket")]

    subgraph peer["Peer"]
        reader["reader thread<br/>(platform, daemon)<br/>framing.read"]
        route{"what is it?"}
        pending[("pending<br/>id → Promise")]
        inflight[("inFlight<br/>id → (thread, Cancellation)")]
        callThread["call thread<br/>(virtual, one per call)<br/>Dispatcher → handler"]
        outbox[["outbox queue"]]
        writer["writer thread<br/>(platform, daemon)<br/>framing.write + flush"]
    end

    caller["your thread<br/>peer.request"]

    socket --> reader --> route
    route -- "Response" --> pending
    route -- "Request / Notification" --> callThread
    route -- "$/cancelRequest" --> inflight
    inflight -. "cancel + interrupt" .-> callThread
    callThread -- "Response" --> outbox
    caller -- "Request" --> outbox
    caller -. "waits on its Promise" .-> pending
    outbox --> writer --> socket
```

Why a single writer: interrupting a thread while it writes to a socket channel closes the whole socket.
Cancellation interrupts handler threads, and callers can be interrupted too, so neither may touch the connection.
They only put messages on a queue, which an interrupt can't break.

### One request, start to finish

The client calls `add`, and the server answers. Both sides are `Peer`s. The client's handler isn't involved, since
it only receives a response.

```mermaid
sequenceDiagram
    autonumber
    participant app as client code
    participant cp as client Peer
    participant sock as Unix socket
    participant sr as server Peer<br/>reader thread
    participant call as call thread<br/>(virtual)
    participant d as Dispatcher
    participant h as RpcHandler
    participant sw as server Peer<br/>writer thread

    app->>cp: request("add", params)
    cp->>cp: id = 1, pending(1) = Promise
    cp->>sock: writer: {"id":1,"method":"add",...}
    Note over app,cp: the calling thread waits on the Promise
    sock->>sr: framing.read
    sr->>sr: Message.parse, then fromJsonAst = Request(1, "add")
    sr->>call: spawn, inFlight(1) = (thread, Cancellation)
    call->>d: dispatch(call, Some(peer), cancellation)
    d->>h: handle(RpcContext("add", params, Some(1), ...))
    h-->>d: Json 5, or throws RpcException
    d-->>call: Some(Response(1, Right(5)))
    call->>sw: outbox.offer
    sw->>sock: {"jsonrpc":"2.0","result":5,"id":1}
    sock->>cp: reader: Response(1) completes pending(1)
    cp-->>app: 5
```

If the handler throws `RpcException`, its error becomes the response. Any other exception is logged and becomes
-32603 with no details. Missing or mistyped params (`paramsAs`) throw -32602; unknown ones are ignored. `RpcHandler(routes)` answers -32601 for a method no route matches.

### Server push

A handler gets the server's `Peer` as `ctx.peer`. It can notify the client or call it back while it handles a
request. The call back is handled by the client's own handler, on the client's own call thread.

```mermaid
sequenceDiagram
    autonumber
    participant app as client code
    participant cp as client Peer
    participant ch as client RpcHandler
    participant sp as server Peer
    participant h as server RpcHandler

    app->>cp: request("build")
    cp->>sp: Request(1, "build")
    sp->>h: handle(ctx), on a call thread
    h->>sp: ctx.peer.get.notify("progress", step 1)
    sp->>cp: Notification("progress")
    cp->>ch: handle(ctx), on a call thread (no response)
    h->>sp: ctx.peer.get.request("whoami")
    sp->>cp: Request(1, "whoami")
    Note over sp,cp: each side numbers its own requests, so both can use id 1
    cp->>ch: handle(ctx)
    ch-->>cp: "client"
    cp->>sp: Response(1, "client")
    sp-->>h: "client"
    h-->>sp: "done"
    sp->>cp: Response(1, "done")
    cp-->>app: "done"
```

### Cancellation

Cancellation follows LSP's `$/cancelRequest`. Here the client's timeout runs out:

```mermaid
sequenceDiagram
    autonumber
    participant app as client code
    participant cp as client Peer
    participant sp as server Peer reader
    participant call as server call thread
    participant h as RpcHandler

    app->>cp: request("build", timeout = 5s)
    cp->>sp: Request(7, "build")
    sp->>call: spawn, inFlight(7)
    call->>h: handle(ctx)
    Note over app,cp: 5 seconds pass with no response
    cp->>cp: drop pending(7)
    cp->>sp: Notification("$/cancelRequest", {"id": 7})
    cp-->>app: throws RpcException(-32800)
    sp->>call: inFlight(7): cancellation.cancel() + interrupt()
    h-->>call: InterruptedException, or throwIfCancelled()
    call->>cp: Response(7, error -32800)
    cp->>cp: no pending(7), so the response is ignored
```

The same happens when the calling thread is interrupted. Then `request` rethrows the `InterruptedException`
instead of throwing `RpcException`.

### Closing

```mermaid
flowchart TB
    trigger{"How did it end?"}
    trigger -- "peer.close()" --> graceful["graceful:<br/>let the writer send what's queued<br/>(at most 2 seconds)"]
    trigger -- "end of stream<br/>or I/O error" --> now["right away"]
    graceful --> shutdown
    now --> shutdown
    shutdown["shutdown, once"] --> failPending["fail pending requests<br/>RpcException(-32603, connection closed)"]
    shutdown --> cancelInFlight["cancel and interrupt in-flight handlers"]
    shutdown --> stopWriter["stop the writer"]
    shutdown --> closeConn["close the Connection"]
    shutdown --> released["release awaitClosed()"]
```

## HTTP

HTTP needs neither framing nor a `Peer`: every call is its own HTTP exchange. `EkserRoutes` hands the body straight to
the same `Dispatcher`, so the protocol rules are the same as on sockets.

```mermaid
sequenceDiagram
    autonumber
    participant app as client code
    participant c as SttpRpcClient
    participant s as Sharaf server<br/>(Potateh, Undertow, ...)
    participant r as EkserRoutes
    participant d as Dispatcher
    participant h as RpcHandler

    app->>c: request("add", params)
    c->>s: POST /rpc with the JSON-RPC Request
    s->>r: route (POST, Path("rpc"))
    r->>r: Message.parse(Request.current.bodyString)
    r->>d: dispatchJson(json), with no peer
    d->>h: handle(ctx), where ctx.peer is None
    h-->>d: result
    d-->>r: Some(response JSON)
    r-->>s: 200 application/json<br/>(204 if only notifications)
    s-->>c: HTTP response
    c->>c: match the id, Right gives the result, Left throws RpcException
    c-->>app: result
```

A batch on HTTP goes through `dispatchJson` too. Its entries run concurrently on virtual threads, and the responses
come back as one array.

## Where things live

| Concern | File |
|---|---|
| Messages, ids, parsing and writing | `ekser-core/src/ba/sake/ekser/Message.scala` |
| Error codes, `RpcException` | `ekser-core/src/ba/sake/ekser/RpcError.scala` |
| Params and results | `ekser-core/src/ba/sake/ekser/RpcParams.scala` |
| `RpcHandler`, `RpcContext`, `RpcClient`, `Cancellation`, middleware | `ekser-core/src/ba/sake/ekser/RpcHandler.scala` |
| `RpcRoutes` | `ekser-core/src/ba/sake/ekser/RpcRoutes.scala` |
| Protocol rules, batches | `ekser-core/src/ba/sake/ekser/Dispatcher.scala` |
| Framing | `ekser-core/src/ba/sake/ekser/Framing.scala` |
| `Connection`, `RunningServer` | `ekser-core/src/ba/sake/ekser/Connection.scala` |
| `Peer` | `ekser-core/src/ba/sake/ekser/Peer.scala` |
| Threads (the JVM-specific part) | `ekser-core/src-jvm/ba/sake/ekser/Concurrency.scala` |
| Socket streams and the accept loop | `ekser-core/src-jvm/ba/sake/ekser/SocketTransport.scala` |
| Transports | `ekser-core/src-jvm/ba/sake/ekser/{UnixSocket,Tcp,Stdio}.scala` |
| HTTP server | `ekser-sharaf/src/ba/sake/ekser/sharaf/EkserRoutes.scala` |
| HTTP client | `ekser-sttp/src/ba/sake/ekser/sttp/SttpRpcClient.scala` |
