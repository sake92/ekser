package ba.sake.ekser

import java.io.{BufferedReader, InputStreamReader}
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.Files
import java.util.concurrent.{CountDownLatch, TimeUnit}
import java.util.concurrent.atomic.AtomicBoolean
import scala.concurrent.duration.*
import ba.sake.tupson.*

class CancellationSuite extends munit.FunSuite {

  /** "sleep" blocks for 10 seconds and records whether it was interrupted; "spin" loops on throwIfCancelled. */
  private class SlowServer {
    val started = CountDownLatch(1)
    val interrupted = CountDownLatch(1)
    val sawCancel = AtomicBoolean(false)
    val handler: RpcHandler = ctx =>
      ctx.method match {
        case "sleep" =>
          started.countDown()
          try { Thread.sleep(10_000); Json.Str("woke up") }
          catch { case e: InterruptedException => interrupted.countDown(); throw e }
        case "spin" =>
          started.countDown()
          try { while true do ctx.cancellation.throwIfCancelled(); Json.Null }
          catch { case e: RpcException => sawCancel.set(true); throw e }
        case "quick" => Json.Str("quick")
        case other   => throw RpcException(RpcError.methodNotFound(other))
      }
  }

  private def withPeers(body: (Peer, SlowServer) => Unit): Unit = {
    val slow = SlowServer()
    val (a, b) = TestConnections.pipes()
    val server = Peer(a, slow.handler)
    val client = Peer(b)
    try body(client, slow)
    finally { client.close(); server.close() }
  }

  test("a timeout cancels the request on the server and throws -32800") {
    withPeers { (client, slow) =>
      val start = System.nanoTime()
      val e = intercept[RpcException](client.request("sleep", None, Some(100.millis)))
      assertEquals(e.error.code, RpcError.RequestCancelledCode)
      assert((System.nanoTime() - start).nanos < 5.seconds)
      assert(slow.interrupted.await(2, TimeUnit.SECONDS), "the server handler wasn't interrupted")
      assertEquals(client.request("quick", None), Json.Str("quick"): Json) // the connection still works
    }
  }

  test("the default request timeout") {
    val slow = SlowServer()
    val (a, b) = TestConnections.pipes()
    val server = Peer(a, slow.handler)
    val client = Peer(b, requestTimeout = Some(100.millis))
    try assertEquals(intercept[RpcException](client.request("sleep", None)).error.code, RpcError.RequestCancelledCode)
    finally { client.close(); server.close() }
  }

  test("interrupting the calling thread cancels the request") {
    withPeers { (client, slow) =>
      val caller = Thread
        .ofVirtual()
        .nn
        .start { () =>
          intercept[InterruptedException](client.request("sleep", None))
        }
        .nn
      assert(slow.started.await(2, TimeUnit.SECONDS))
      caller.interrupt()
      caller.join(2000)
      assert(!caller.isAlive)
      assert(slow.interrupted.await(2, TimeUnit.SECONDS), "the server handler wasn't interrupted")
    }
  }

  test("handlers that don't block see the cancellation flag") {
    withPeers { (client, slow) =>
      intercept[RpcException](client.request("spin", None, Some(100.millis)))
      val deadline = System.currentTimeMillis() + 2000
      while !slow.sawCancel.get() && System.currentTimeMillis() < deadline do Thread.sleep(5)
      assert(slow.sawCancel.get(), "the handler didn't stop")
    }
  }

  test("a raw $/cancelRequest gets the request a -32800 response") {
    val slow = SlowServer()
    val (a, b) = TestConnections.pipes()
    val server = Peer(a, slow.handler)
    try {
      val reader = BufferedReader(InputStreamReader(b.in, UTF_8))
      def send(line: String) = { b.out.write((line + "\n").getBytes(UTF_8)); b.out.flush() }
      send("""{"jsonrpc":"2.0","method":"sleep","id":"s1"}""")
      assert(slow.started.await(2, TimeUnit.SECONDS))
      send("""{"jsonrpc":"2.0","method":"$/cancelRequest","params":{"id":"s1"}}""")
      val Json.Obj(response) = reader.readLine().nn.parseJson[Json]: @unchecked
      assertEquals(response("id"), Json.Str("s1"): Json)
      assertEquals(RpcError.fromJsonAst(response("error")).code, RpcError.RequestCancelledCode)
    } finally { server.close(); b.close() }
  }

  test("cancelling finished or unknown requests doesn't break a socket connection") {
    val path = Files.createTempDirectory("ekser").nn.resolve("cancel.sock").nn
    val server = UnixSocket.serve(path)(conn => Peer(conn, SlowServer().handler))
    val client = Peer(UnixSocket.connect(path))
    try {
      for i <- 1 to 200 do {
        assertEquals(client.request("quick", None), Json.Str("quick"): Json)
        client.notify(
          Peer.CancelRequest,
          Some(Json.Obj(scala.collection.immutable.VectorMap("id" -> Json.Num(i.toString))))
        )
      }
      assertEquals(client.request("quick", None), Json.Str("quick"): Json)
    } finally { client.close(); server.close() }
  }

  test("closing a peer cancels its in-flight handlers") {
    val slow = SlowServer()
    val (a, b) = TestConnections.pipes()
    val server = Peer(a, slow.handler)
    val client = Peer(b)
    Thread
      .ofVirtual()
      .nn
      .start(() =>
        try client.request("sleep", None)
        catch { case _: RpcException => () }
      )
    assert(slow.started.await(2, TimeUnit.SECONDS))
    server.close()
    assert(slow.interrupted.await(2, TimeUnit.SECONDS))
    client.close()
  }

  test("close sends queued messages first") {
    val got = CountDownLatch(50)
    val (a, b) = TestConnections.pipes()
    val receiver = Peer(a, _ => { got.countDown(); Json.Null })
    val sender = Peer(b)
    (1 to 50).foreach(i => sender.notify("n", RpcParams.byPosition(RpcParams.encode(i))))
    sender.close()
    assert(got.await(2, TimeUnit.SECONDS), s"${got.getCount} notifications were lost")
    receiver.close()
  }
}
