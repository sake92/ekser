package ba.sake.ekser

import ba.sake.tupson.*

class RpcRoutesSuite extends munit.FunSuite {

  case class AddParams(a: Int, b: Int) derives JsonRW

  private val math = RpcRoutes {
    case "add" =>
      val p = RpcContext.current.paramsAs[AddParams]
      RpcResult(p.a + p.b)
    case "divide" => throw RpcException(RpcError.notImplemented(RpcContext.current.method))
  }

  private val users = RpcRoutes {
    case "whoami" => RpcResult(RpcContext.current.id.fold("notification")(_.toJsonAst.toJson()))
    case "add"    => RpcResult("shadowed by math")
  }

  private val dispatcher = Dispatcher(RpcHandler(RpcRoutes.merge(Seq(math, users))))

  private def call(method: String, params: Option[Json] = None): Either[RpcError, Json] =
    dispatcher.dispatch(Message.Request(RpcId(7), method, params)).get.result

  test("merged routes answer the methods of every group, the first match winning") {
    assertEquals(call("add", RpcParams.byPosition(RpcParams.encode(2), RpcParams.encode(3))), Right(RpcResult(5)))
    assertEquals(call("whoami"), Right(RpcResult("7")))
  }

  test("a method no route matches gets -32601") {
    assertEquals(call("nope").left.map(_.code), Left(RpcError.MethodNotFoundCode))
    assertEquals(call("nope").left.map(_.message), Left("Method not found: nope"))
  }

  test("bad params and not implemented methods get their own codes") {
    assertEquals(call("add").left.map(_.code), Left(RpcError.InvalidParamsCode))
    assertEquals(call("divide"), Left(RpcError(RpcError.NotImplementedCode, "Not implemented: divide")))
  }

  test("merging no routes matches nothing") {
    val empty = Dispatcher(RpcHandler(RpcRoutes.merge(Seq.empty)))
    val response = empty.dispatch(Message.Request(RpcId(1), "add")).get
    assertEquals(response.result.left.map(_.code), Left(RpcError.MethodNotFoundCode))
  }
}
