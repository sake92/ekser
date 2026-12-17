package ba.sake.ekser

import java.io.{BufferedReader, InputStreamReader}
import java.nio.charset.StandardCharsets.UTF_8
import java.util.concurrent.{ConcurrentLinkedQueue, CountDownLatch, TimeUnit}
import scala.jdk.CollectionConverters.*
import ba.sake.tupson.*

class PeerSuite extends munit.FunSuite {

  /** add(a, b), slow(ms) to finish out of order, callback() calls the client's "whoami" back, log(msg) notifies. */
  private def serverHandler(logs: ConcurrentLinkedQueue[String]): RpcHandler = ctx =>
    ctx.method match {
      case "add" =>
        val p = RpcParams.reader(ctx.params, ParamStructure.Either, "a", "b")
        RpcResult(p.required[Int]("a") + p.required[Int]("b"))
      case "slow" =>
        val ms = RpcParams.reader(ctx.params, ParamStructure.Either, "ms").required[Int]("ms")
        Thread.sleep(ms)
        RpcResult(ms)
      case "callback" =>
        val name = RpcResult.decode[String](ctx.peer.get.request("whoami", None))
        RpcResult(s"hello $name")
      case "log" =>
        logs.add(RpcParams.reader(ctx.params, ParamStructure.Either, "msg").required[String]("msg"))
        Json.Null
      case "fail" => throw RpcException(RpcError(-32001, "nope", Some(Json.Str("details"))))
      case other  => throw RpcException(RpcError.methodNotFound(other))
    }

  private val clientHandler: RpcHandler = ctx =>
    ctx.method match {
      case "whoami" => RpcResult("client")
      case other    => throw RpcException(RpcError.methodNotFound(other))
    }

  private def withPeers(framing: Framing)(body: (Peer, Peer, ConcurrentLinkedQueue[String]) => Unit): Unit = {
    val logs = ConcurrentLinkedQueue[String]()
    val (a, b) = TestConnections.pipes()
    val server = Peer(a, serverHandler(logs), framing, "server")
    val client = Peer(b, clientHandler, framing, "client")
    try body(client, server, logs)
    finally { client.close(); server.close() }
  }

  private def add(client: RpcClient, a: Int, b: Int): Int =
    RpcResult.decode[Int](client.request("add", RpcParams.byPosition(RpcParams.encode(a), RpcParams.encode(b))))

  for framing <- Seq(Framing.NewlineDelimited, Framing.ContentLength) do {
    val suffix = if framing eq Framing.NewlineDelimited then "newline-delimited" else "Content-Length"

    test(s"request and response ($suffix)") {
      withPeers(framing) { (client, _, _) => assertEquals(add(client, 2, 3), 5) }
    }

    test(s"many concurrent calls on one connection complete out of order ($suffix)") {
      withPeers(framing) { (client, _, _) =>
        val finished = ConcurrentLinkedQueue[Int]()
        val delays = Seq(200, 10, 120, 50, 0)
        val threads = delays.map { ms =>
          Thread.ofVirtual().nn.start { () =>
            val result = client.request("slow", RpcParams.byPosition(RpcParams.encode(ms)))
            assertEquals(RpcResult.decode[Int](result), ms)
            finished.add(ms)
          }
        }
        threads.foreach(_.nn.join())
        assertEquals(finished.asScala.toSeq, delays.sorted)
      }
    }

    test(s"the server calls the client back while handling a request ($suffix)") {
      withPeers(framing) { (client, _, _) =>
        assertEquals(RpcResult.decode[String](client.request("callback", None)), "hello client")
      }
    }
  }

  test("notifications") {
    withPeers(Framing.NewlineDelimited) { (client, _, logs) =>
      client.notify("log", RpcParams.byName("msg" -> RpcParams.encode("hi")))
      assertEquals(add(client, 1, 1), 2) // handled concurrently, so wait a bit for the notification
      val deadline = System.currentTimeMillis() + 2000
      while logs.isEmpty && System.currentTimeMillis() < deadline do Thread.sleep(5)
      assertEquals(logs.asScala.toSeq, Seq("hi"))
    }
  }

  test("server push: the server notifies the client") {
    val got = CountDownLatch(1)
    val (a, b) = TestConnections.pipes()
    val server = Peer(a)
    val client = Peer(b, ctx => { if ctx.method == "progress" then got.countDown(); Json.Null })
    try {
      server.notify("progress", RpcParams.byName("percent" -> RpcParams.encode(50)))
      assert(got.await(2, TimeUnit.SECONDS))
    } finally { client.close(); server.close() }
  }

  test("error responses become RpcException with code, message and data") {
    withPeers(Framing.NewlineDelimited) { (client, _, _) =>
      assertEquals(
        intercept[RpcException](client.request("fail", None)).error,
        RpcError(-32001, "nope", Some(Json.Str("details")))
      )
      assertEquals(intercept[RpcException](client.request("nope", None)).error.code, RpcError.MethodNotFoundCode)
    }
  }

  test("closing the other side fails pending requests, and later calls fail at once") {
    val (a, b) = TestConnections.pipes()
    val started = CountDownLatch(1)
    val server = Peer(a, _ => { started.countDown(); Thread.sleep(10_000); Json.Null })
    val client = Peer(b)
    val pending = Thread
      .ofVirtual()
      .nn
      .start { () =>
        assertEquals(intercept[RpcException](client.request("hang", None)).error.code, RpcError.InternalErrorCode)
      }
      .nn
    assert(started.await(2, TimeUnit.SECONDS))
    server.close()
    pending.join(2000)
    assert(!pending.isAlive, "the pending request didn't fail")
    client.awaitClosed()
    assert(client.isClosed)
    intercept[RpcException](client.request("add", None))
    intercept[RpcException](client.notify("log", None))
  }

  test("end of input: calls in flight are answered, then the peer closes") {
    val logs = ConcurrentLinkedQueue[String]()
    val (a, b) = TestConnections.pipes()
    val server = Peer(a, serverHandler(logs))
    try {
      val lines = Seq(
        """{"jsonrpc":"2.0","method":"slow","params":[300],"id":1}""",
        """{"jsonrpc":"2.0","method":"slow","params":[100],"id":2}""",
        """[{"jsonrpc":"2.0","method":"slow","params":[200],"id":3},{"jsonrpc":"2.0","method":"log","params":["b"]}]""",
        """{"jsonrpc":"2.0","method":"log","params":["n"]}""",
        """{"jsonrpc":"2.0","method":"callback","id":4}""" // can't get an answer anymore: fails at once
      )
      b.out.write(lines.map(_ + "\n").mkString.getBytes(UTF_8))
      b.out.close() // half-close: stop sending, keep reading
      val responses = String(b.in.readAllBytes(), UTF_8).linesIterator.map(_.parseJson[Json]).toSeq
      def byId(id: Int): Json.Obj = responses
        .flatMap {
          case Json.Arr(items) => items
          case json            => Seq(json)
        }
        .collectFirst { case obj @ Json.Obj(fields) if fields.get("id").contains(Json.Num(id.toString)) => obj }
        .getOrElse(fail(s"no response for id $id in $responses"))
      assertEquals(byId(1).fields("result"), Json.Num("300"): Json)
      assertEquals(byId(2).fields("result"), Json.Num("100"): Json)
      assertEquals(byId(3).fields("result"), Json.Num("200"): Json)
      assertEquals(RpcError.fromJsonAst(byId(4).fields("error")).code, RpcError.InternalErrorCode)
      assertEquals(logs.asScala.toSet, Set("b", "n"))
      server.awaitClosed()
    } finally { server.close(); b.close() }
  }

  test("a peer answers raw batches and malformed messages") {
    val (a, b) = TestConnections.pipes()
    val server = Peer(a, serverHandler(ConcurrentLinkedQueue()))
    try {
      val reader = BufferedReader(InputStreamReader(b.in, UTF_8))
      def roundTrip(line: String): Json = {
        b.out.write((line + "\n").getBytes(UTF_8)); b.out.flush()
        reader.readLine().nn.parseJson[Json]
      }
      assertEquals(
        roundTrip(
          """[{"jsonrpc":"2.0","method":"add","params":[1,2],"id":1},{"jsonrpc":"2.0","method":"log","params":["x"]}]"""
        ),
        """[{"jsonrpc":"2.0","result":3,"id":1}]""".parseJson[Json]
      )
      val Json.Obj(parseError) = roundTrip("{nope"): @unchecked
      assertEquals(RpcError.fromJsonAst(parseError("error")).code, RpcError.ParseErrorCode)
      val Json.Obj(invalid) = roundTrip("""{"jsonrpc":"2.0","id":5}"""): @unchecked
      assertEquals(RpcError.fromJsonAst(invalid("error")).code, RpcError.InvalidRequestCode)
      assertEquals(invalid("id"), Json.Num("5"): Json)
    } finally { server.close(); b.close() }
  }
}
