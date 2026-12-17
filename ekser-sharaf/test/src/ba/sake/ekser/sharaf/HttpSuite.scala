package ba.sake.ekser.sharaf

import scala.concurrent.duration.*
import sttp.client4.{basicRequest, asStringAlways, DefaultSyncBackend, SyncBackend, UriContext}
import sttp.model.StatusCode
import ba.sake.tupson.*
import ba.sake.sharaf.{Path as SharafPath, Response as SharafResponse, *}
import ba.sake.sharaf.potateh.PotatehSharafServer
import ba.sake.ekser.*
import ba.sake.ekser.sttp.SttpRpcClient

class HttpSuite extends munit.FunSuite {

  private val handler: RpcHandler = ctx =>
    ctx.method match {
      case "add" =>
        val p = RpcParams.reader(ctx.params, ParamStructure.Either, "a", "b")
        RpcResult(p.required[Int]("a") + p.required[Int]("b"))
      case "peer"  => RpcResult(ctx.peer.isDefined)
      case "sleep" => Thread.sleep(2000); Json.Null
      case "log"   => Json.Null
      case other   => throw RpcException(RpcError.methodNotFound(other))
    }

  private val otherRoutes = Routes {
    case (GET, SharafPath("health"))       => SharafResponse.withBody("ok")
    case (POST, SharafPath("broken"))      => SharafResponse.withStatus(StatusCode.InternalServerError).withBody("oops")
    case (POST, SharafPath("not-jsonrpc")) => SharafResponse.withBody("""{"hello": "world"}""")
  }

  private val server = FunFixture[(Int, SyncBackend)](
    setup = _ => {
      val s = PotatehSharafServer(Routes.merge(Seq(EkserRoutes(handler), otherRoutes)), port = 0)
      s.start()
      servers.set(s)
      (s.port, DefaultSyncBackend())
    },
    teardown = (_, backend) => { backend.close(); servers.get().nn.stop() }
  )
  private val servers = ThreadLocal[PotatehSharafServer]()

  private def client(port: Int, backend: SyncBackend, path: String = "rpc", timeout: Option[FiniteDuration] = None) =
    SttpRpcClient(uri"http://127.0.0.1:$port/$path", backend, timeout = timeout)

  private def post(port: Int, backend: SyncBackend, body: String) =
    basicRequest
      .post(uri"http://127.0.0.1:$port/rpc")
      .body(body)
      .contentType("application/json")
      .response(asStringAlways)
      .send(backend)

  server.test("request, error and notification through the sttp client") { (port, backend) =>
    val c = client(port, backend)
    assertEquals(
      RpcResult.decode[Int](c.request("add", RpcParams.byName("a" -> RpcParams.encode(2), "b" -> RpcParams.encode(3)))),
      5
    )
    assertEquals(intercept[RpcException](c.request("nope", None)).error.code, RpcError.MethodNotFoundCode)
    assertEquals(intercept[RpcException](c.request("add", None)).error.code, RpcError.InvalidParamsCode)
    c.notify("log", None)
    assertEquals(RpcResult.decode[Boolean](c.request("peer", None)), false)
  }

  server.test("raw HTTP: batches, notifications and parse errors") { (port, backend) =>
    val batch = post(
      port,
      backend,
      """[{"jsonrpc":"2.0","method":"add","params":[1,2],"id":1},{"jsonrpc":"2.0","method":"log"},{"jsonrpc":"2.0","method":"add","params":[3,4],"id":2}]"""
    )
    assertEquals(batch.code, StatusCode.Ok)
    assert(batch.header("Content-Type").exists(_.startsWith("application/json")), batch.headers.toString)
    assertEquals(
      batch.body.parseJson[Json],
      """[{"jsonrpc":"2.0","result":3,"id":1},{"jsonrpc":"2.0","result":7,"id":2}]""".parseJson[Json]
    )

    val onlyNotifications =
      post(port, backend, """[{"jsonrpc":"2.0","method":"log"},{"jsonrpc":"2.0","method":"log"}]""")
    assertEquals(onlyNotifications.code, StatusCode.NoContent)

    val parseError = post(port, backend, "{nope")
    assertEquals(parseError.code, StatusCode.Ok)
    val Json.Obj(fields) = parseError.body.parseJson[Json]: @unchecked
    assertEquals(RpcError.fromJsonAst(fields("error")).code, RpcError.ParseErrorCode)
  }

  server.test("the RPC routes merge with other routes") { (port, backend) =>
    assertEquals(basicRequest.get(uri"http://127.0.0.1:$port/health").response(asStringAlways).send(backend).body, "ok")
  }

  server.test("transport failures become -32603 RpcExceptions") { (port, backend) =>
    def code(c: RpcClient) = intercept[RpcException](c.request("add", None)).error.code
    assertEquals(code(client(port, backend, "broken")), RpcError.InternalErrorCode)
    assertEquals(code(client(port, backend, "not-jsonrpc")), RpcError.InternalErrorCode)
    val slow = client(port, backend, timeout = Some(200.millis))
    assertEquals(intercept[RpcException](slow.request("sleep", None)).error.code, RpcError.InternalErrorCode)
    intercept[RpcException](client(port, backend, "broken").notify("log", None))
    assertEquals(code(SttpRpcClient(uri"http://127.0.0.1:1/rpc", backend)), RpcError.InternalErrorCode)
  }
}
