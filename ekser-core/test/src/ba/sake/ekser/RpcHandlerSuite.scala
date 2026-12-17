package ba.sake.ekser

import ba.sake.tupson.*

class RpcHandlerSuite extends munit.FunSuite {

  test("exceptions maps known exceptions and leaves the rest to the dispatcher") {
    val inner: RpcHandler = ctx =>
      ctx.method match {
        case "bad" => throw IllegalArgumentException("age must be positive")
        case "rpc" => throw RpcException(RpcError(-32001, "custom"))
        case _     => throw IllegalStateException("other")
      }
    val handler = RpcHandler.exceptions(inner) { case e: IllegalArgumentException =>
      RpcError.invalidParams(String.valueOf(e.getMessage))
    }
    val dispatcher = Dispatcher(handler)
    def code(method: String) =
      dispatcher.dispatch(Message.Request(RpcId(1), method)).flatMap(_.result.left.toOption).map(_.code)
    assertEquals(code("bad"), Some(RpcError.InvalidParamsCode))
    assertEquals(code("rpc"), Some(-32001))
    assertEquals(code("other"), Some(RpcError.InternalErrorCode))
  }

  test("logging passes results and errors through") {
    val handler = RpcHandler.logging(ctx =>
      if ctx.method == "ok" then Json.Num("1") else throw RpcException(RpcError.methodNotFound(ctx.method))
    )
    assertEquals(handler.handle(RpcContext("ok", None, Some(RpcId(1)))), Json.Num("1"))
    assertEquals(intercept[RpcException](handler.handle(RpcContext("x", None))).error.code, RpcError.MethodNotFoundCode)
  }

  test("cancellation") {
    val c = Cancellation()
    c.throwIfCancelled()
    c.cancel()
    assert(c.isCancelled)
    assertEquals(intercept[RpcException](c.throwIfCancelled()).error.code, RpcError.RequestCancelledCode)
  }
}
