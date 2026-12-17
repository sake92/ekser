package ba.sake.ekser

import java.util.concurrent.{CompletableFuture, ConcurrentLinkedQueue, CountDownLatch, ExecutionException, TimeUnit}
import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*
import com.google.gson.JsonObject
import org.eclipse.lsp4j.jsonrpc.{CompletableFutures, Launcher, ResponseErrorException}
import org.eclipse.lsp4j.jsonrpc.messages.ResponseError
import org.eclipse.lsp4j.jsonrpc.services.{JsonNotification, JsonRequest}
import ba.sake.tupson.*

/** The ekser methods LSP4J calls, declared so LSP4J knows the result types. */
trait EkserApi {
  @JsonRequest def add(params: JsonObject): CompletableFuture[Integer]
  @JsonRequest def echoParams(): CompletableFuture[String]
  @JsonRequest def fail(): CompletableFuture[Object]
  @JsonRequest def nope(): CompletableFuture[Object]
  @JsonRequest def callback(): CompletableFuture[String]
  @JsonRequest def sleep(): CompletableFuture[Object]
  @JsonNotification def log(params: JsonObject): Unit
}

/** The LSP4J side's methods, called by ekser. */
class Lsp4jService {
  val logs = ConcurrentLinkedQueue[String]()
  val slowCancelled = CountDownLatch(1)

  @JsonRequest def add(params: JsonObject): CompletableFuture[Integer] =
    CompletableFuture.completedFuture(params.get("a").getAsInt + params.get("b").getAsInt)

  @JsonRequest def ping(): CompletableFuture[String] = CompletableFuture.completedFuture("pong")

  @JsonRequest def fail(params: JsonObject): CompletableFuture[Object] =
    throw ResponseErrorException(ResponseError(-32001, "nope from lsp4j", "details"))

  @JsonRequest def slow(params: JsonObject): CompletableFuture[String] =
    CompletableFutures.computeAsync { cancel =>
      try {
        while true do { cancel.checkCanceled(); Thread.sleep(10) }
        "never"
      } catch {
        case e: java.util.concurrent.CancellationException =>
          slowCancelled.countDown()
          throw e
      }
    }

  @JsonNotification def log(params: JsonObject): Unit = logs.add(params.get("msg").getAsString)
}

/** Interop with LSP4J's JSON-RPC (Content-Length framing, `$/cancelRequest`), in both directions. */
class Lsp4jInteropSuite extends munit.FunSuite {

  private class Fixture {
    val ekserLogs = ConcurrentLinkedQueue[String]()
    val ekserInterrupted = CountDownLatch(1)
    val service = Lsp4jService()

    private val handler: RpcHandler = ctx =>
      ctx.method match {
        case "add" =>
          val p = RpcParams.reader(ctx.params, ParamStructure.Either, "a", "b")
          RpcResult(p.required[Int]("a") + p.required[Int]("b"))
        case "echoParams" => RpcResult(ctx.params.map(_.toJson()).getOrElse("<none>"))
        case "fail"       => throw RpcException(RpcError(-32002, "nope from ekser", Some(Json.Str("data!"))))
        case "callback"   => ctx.peer.get.request("ping", None)
        case "sleep" =>
          try { Thread.sleep(10_000); Json.Null }
          catch { case e: InterruptedException => ekserInterrupted.countDown(); throw e }
        case "log" =>
          ekserLogs.add(RpcParams.reader(ctx.params, ParamStructure.Either, "msg").required[String]("msg"))
          Json.Null
        case other => throw RpcException(RpcError.methodNotFound(other))
      }

    private val (ekserConn, lspConn) = TestConnections.pipes()
    val ekser = Peer(ekserConn, handler, Framing.ContentLength, "ekser")
    private val launcher = Launcher
      .Builder[EkserApi]()
      .setLocalService(service)
      .setRemoteInterface(classOf[EkserApi])
      .setInput(lspConn.in)
      .setOutput(lspConn.out)
      .create()
    private val listening = launcher.startListening()
    val lsp: EkserApi = launcher.getRemoteProxy

    def close(): Unit = {
      ekser.close()
      listening.cancel(true)
      lspConn.close()
    }
  }

  private val fixture = FunFixture[Fixture](_ => Fixture(), _.close())

  private def await[A](f: CompletableFuture[A]): A = f.get(5, TimeUnit.SECONDS)

  private def lspError(f: CompletableFuture[?]): ResponseError =
    try { await(f); fail("expected an error response") }
    catch {
      case e: ExecutionException =>
        e.getCause match {
          case r: ResponseErrorException => r.getResponseError
          case other                     => fail(s"expected ResponseErrorException, got $other")
        }
    }

  private def eventually(cond: => Boolean): Boolean = {
    val deadline = System.currentTimeMillis() + 3000
    while !cond && System.currentTimeMillis() < deadline do Thread.sleep(10)
    cond
  }

  private def params(fields: (String, Int)*): JsonObject = {
    val obj = JsonObject()
    fields.foreach((k, v) => obj.addProperty(k, v))
    obj
  }

  /* ---- LSP4J calls ekser ---- */

  fixture.test("LSP4J -> ekser: request by name") { f =>
    assertEquals(await(f.lsp.add(params("a" -> 2, "b" -> 3))).intValue, 5)
  }

  fixture.test("LSP4J -> ekser: a request without params has no params") { f =>
    assertEquals(await(f.lsp.echoParams()), "<none>")
  }

  fixture.test("LSP4J -> ekser: errors keep code, message and data") { f =>
    val error = lspError(f.lsp.fail())
    assertEquals(error.getCode, -32002)
    assertEquals(error.getMessage, "nope from ekser")
    assert(String.valueOf(error.getData).contains("data!"), String.valueOf(error.getData))
    assertEquals(lspError(f.lsp.nope()).getCode, RpcError.MethodNotFoundCode)
  }

  fixture.test("LSP4J -> ekser: notification") { f =>
    val obj = JsonObject()
    obj.addProperty("msg", "hi from lsp4j")
    f.lsp.log(obj)
    assert(eventually(f.ekserLogs.asScala.toSeq == Seq("hi from lsp4j")))
  }

  fixture.test("LSP4J -> ekser: ekser calls LSP4J back while handling its request") { f =>
    assertEquals(await(f.lsp.callback()), "pong")
  }

  fixture.test("LSP4J -> ekser: future.cancel sends $/cancelRequest and interrupts the ekser handler") { f =>
    val call = f.lsp.sleep()
    Thread.sleep(200)
    call.cancel(true)
    assert(f.ekserInterrupted.await(3, TimeUnit.SECONDS), "the ekser handler wasn't interrupted")
    assertEquals(await(f.lsp.add(params("a" -> 1, "b" -> 1))).intValue, 2) // still usable
  }

  /* ---- ekser calls LSP4J ---- */

  fixture.test("ekser -> LSP4J: requests by name and without params") { f =>
    val sum = f.ekser.request("add", RpcParams.byName("a" -> RpcParams.encode(2), "b" -> RpcParams.encode(3)))
    assertEquals(RpcResult.decode[Int](sum), 5)
    assertEquals(RpcResult.decode[String](f.ekser.request("ping", None)), "pong")
  }

  fixture.test("ekser -> LSP4J: errors keep code, message and data") { f =>
    val error = intercept[RpcException](f.ekser.request("fail", RpcParams.byName())).error
    assertEquals(error, RpcError(-32001, "nope from lsp4j", Some(Json.Str("details"))))
    assertEquals(intercept[RpcException](f.ekser.request("nope", None)).error.code, RpcError.MethodNotFoundCode)
  }

  fixture.test("ekser -> LSP4J: notification") { f =>
    f.ekser.notify("log", RpcParams.byName("msg" -> RpcParams.encode("hi from ekser")))
    assert(eventually(f.service.logs.asScala.toSeq == Seq("hi from ekser")))
  }

  fixture.test("ekser -> LSP4J: a timeout sends $/cancelRequest and LSP4J's CancelChecker fires") { f =>
    val error = intercept[RpcException](f.ekser.request("slow", RpcParams.byName(), Some(300.millis))).error
    assertEquals(error.code, RpcError.RequestCancelledCode)
    assert(f.service.slowCancelled.await(3, TimeUnit.SECONDS), "LSP4J's handler wasn't cancelled")
    assertEquals(RpcResult.decode[String](f.ekser.request("ping", None)), "pong") // still usable
  }
}
