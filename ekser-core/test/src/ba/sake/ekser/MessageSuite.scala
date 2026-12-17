package ba.sake.ekser

import ba.sake.tupson.*

class MessageSuite extends munit.FunSuite {

  private def roundTrip(message: Message)(using munit.Location): Unit =
    assertEquals(Message.fromJsonAst(Message.write(Message.toJsonAst(message)).parseJson[Json]), Right(message))

  test("messages round-trip") {
    roundTrip(Message.Request(RpcId(1), "a", Some(Json.Arr(Vector(Json.Num("1"))))))
    roundTrip(Message.Request(RpcId.Str("x"), "a"))
    roundTrip(Message.Request(RpcId.Null, "a"))
    roundTrip(Message.Notification("log", Some(Json.Obj(scala.collection.immutable.VectorMap("m" -> Json.Str("hi"))))))
    roundTrip(Message.Response(RpcId(2), Right(Json.Null)))
    roundTrip(Message.Response(RpcId(3), Left(RpcError(-32001, "nope", Some(Json.Bool(true))))))
  }

  test("absent params are left out, not written as null") {
    assertEquals(
      Message.write(Message.toJsonAst(Message.Notification("ping"))).parseJson[Json],
      """{"jsonrpc": "2.0", "method": "ping"}""".parseJson[Json]
    )
  }

  test("a response needs exactly one of result and error") {
    val both = """{"jsonrpc": "2.0", "id": 1, "result": 1, "error": {"code": 1, "message": "x"}}"""
    assert(Message.fromJsonAst(both.parseJson[Json]).isLeft)
  }

  test("a parse error's message is one line, without the input echoed back") {
    val Left(error) = Message.parse("{nope"): @unchecked
    assertEquals(error.code, RpcError.ParseErrorCode)
    assert(!error.message.contains("\n"), error.message)
    assert(error.message.startsWith("Parse error: "), error.message)
  }

  test("a malformed error object is kept as data") {
    val error = RpcError.fromJsonAst("""{"code": "x"}""".parseJson[Json])
    assertEquals(error.code, RpcError.InternalErrorCode)
    assertEquals(error.data, Some("""{"code": "x"}""".parseJson[Json]))
  }
}
