package ba.sake.ekser

import ba.sake.tupson.*

/** The examples from the JSON-RPC 2.0 spec, section 7. */
class DispatcherSuite extends munit.FunSuite {

  case class SubtractParams(minuend: Int, subtrahend: Int) derives JsonRW
  case class SumParams(a: Option[Int], b: Option[Int], c: Option[Int]) derives JsonRW

  private val notified = java.util.concurrent.ConcurrentLinkedQueue[String]()

  private val handler: RpcHandler = ctx =>
    ctx.method match {
      case "subtract" =>
        val p = ctx.paramsAs[SubtractParams]
        RpcResult(p.minuend - p.subtrahend)
      case "sum" =>
        val p = ctx.paramsAs[SumParams]
        RpcResult(Seq(p.a, p.b, p.c).flatten.sum)
      case "get_data" => Json.Arr(Vector(Json.Str("hello"), Json.Num("5")))
      case "update" | "notify_hello" | "notify_sum" =>
        notified.add(ctx.method); Json.Null
      case "boom" => throw IllegalStateException("secret details")
      case other  => throw RpcException(RpcError.methodNotFound(other))
    }

  private val dispatcher = Dispatcher(handler)

  /** Compares JSON values, so key order and spacing don't matter. */
  private def check(request: String, expected: Option[String])(using munit.Location): Unit =
    assertEquals(dispatcher.dispatchText(request).map(_.parseJson[Json]), expected.map(_.parseJson[Json]))

  /** For errors the spec leaves the message open, so only the code and id are compared. */
  private def checkError(request: String, id: Json, code: Int)(using munit.Location): Unit =
    dispatcher.dispatchText(request).map(_.parseJson[Json]) match {
      case Some(Json.Obj(f)) =>
        assertEquals(f.get("id"), Some(id))
        assertEquals(RpcError.fromJsonAst(f("error")).code, code)
      case other => fail(s"expected an error response, got $other")
    }

  test("positional params") {
    check(
      """{"jsonrpc": "2.0", "method": "subtract", "params": [42, 23], "id": 1}""",
      Some("""{"jsonrpc": "2.0", "result": 19, "id": 1}""")
    )
    check(
      """{"jsonrpc": "2.0", "method": "subtract", "params": [23, 42], "id": 2}""",
      Some("""{"jsonrpc": "2.0", "result": -19, "id": 2}""")
    )
  }

  test("named params") {
    check(
      """{"jsonrpc": "2.0", "method": "subtract", "params": {"subtrahend": 23, "minuend": 42}, "id": 3}""",
      Some("""{"jsonrpc": "2.0", "result": 19, "id": 3}""")
    )
  }

  test("string id") {
    check(
      """{"jsonrpc": "2.0", "method": "subtract", "params": [1, 1], "id": "abc"}""",
      Some("""{"jsonrpc": "2.0", "result": 0, "id": "abc"}""")
    )
  }

  test("notifications get no response, even when they fail") {
    check("""{"jsonrpc": "2.0", "method": "update", "params": [1,2,3,4,5]}""", None)
    check("""{"jsonrpc": "2.0", "method": "foobar"}""", None)
    check("""{"jsonrpc": "2.0", "method": "boom"}""", None)
  }

  test("non-existent method") {
    checkError("""{"jsonrpc": "2.0", "method": "foobar", "id": "1"}""", Json.Str("1"), -32601)
  }

  test("invalid JSON") {
    checkError("""{"jsonrpc": "2.0", "method": "foobar, "params": "bar", "baz]""", Json.Null, -32700)
  }

  test("invalid request object") {
    checkError("""{"jsonrpc": "2.0", "method": 1, "params": "bar"}""", Json.Null, -32600)
    checkError("""{"method": "subtract", "params": [1, 1], "id": 7}""", Json.Num("7"), -32600)
    checkError("""{"jsonrpc": "2.0", "method": "subtract", "params": 5, "id": 8}""", Json.Num("8"), -32600)
    checkError("""{"jsonrpc": "2.0", "method": "subtract", "id": {}}""", Json.Null, -32600)
  }

  test("invalid params") {
    checkError("""{"jsonrpc": "2.0", "method": "subtract", "params": [1], "id": 1}""", Json.Num("1"), -32602)
    checkError("""{"jsonrpc": "2.0", "method": "subtract", "params": ["a", 1], "id": 2}""", Json.Num("2"), -32602)
    checkError(
      """{"jsonrpc": "2.0", "method": "subtract", "params": {"minuend": 1, "x": 2}, "id": 4}""",
      Json.Num("4"),
      -32602
    )
  }

  test("unknown params are ignored") {
    check(
      """{"jsonrpc": "2.0", "method": "subtract", "params": [42, 23, 7], "id": 1}""",
      Some("""{"jsonrpc": "2.0", "result": 19, "id": 1}""")
    )
    check(
      """{"jsonrpc": "2.0", "method": "subtract", "params": {"minuend": 42, "subtrahend": 23, "x": 7}, "id": 2}""",
      Some("""{"jsonrpc": "2.0", "result": 19, "id": 2}""")
    )
  }

  test("unexpected exceptions become -32603 without details") {
    val response = dispatcher.dispatchText("""{"jsonrpc": "2.0", "method": "boom", "id": 1}""").get
    assert(!response.contains("secret"), response)
    checkError("""{"jsonrpc": "2.0", "method": "boom", "id": 1}""", Json.Num("1"), -32603)
  }

  test("batch: invalid JSON") {
    checkError(
      """[{"jsonrpc": "2.0", "method": "sum", "params": [1,2,4], "id": "1"}, {"jsonrpc": "2.0", "method"]""",
      Json.Null,
      -32700
    )
  }

  test("batch: empty array") {
    checkError("[]", Json.Null, -32600)
  }

  test("batch: invalid entries") {
    val invalid =
      """{"jsonrpc": "2.0", "error": {"code": -32600, "message": "Invalid Request: expected an object"}, "id": null}"""
    check("[1]", Some(s"[$invalid]"))
    check("[1,2,3]", Some(s"[$invalid,$invalid,$invalid]"))
  }

  test("batch: mixed") {
    val responses = dispatcher
      .dispatchText("""[
        {"jsonrpc": "2.0", "method": "sum", "params": [1,2,4], "id": "1"},
        {"jsonrpc": "2.0", "method": "notify_hello", "params": [7]},
        {"jsonrpc": "2.0", "method": "subtract", "params": [42,23], "id": "2"},
        {"foo": "boo"},
        {"jsonrpc": "2.0", "method": "foo.get", "params": {"name": "myself"}, "id": "5"},
        {"jsonrpc": "2.0", "method": "get_data", "id": "9"}
      ]""")
      .get
      .parseJson[Json]
    val Json.Arr(items) = responses: @unchecked
    def json(s: String): Json = s.parseJson[Json]
    val byId: Vector[(Json, Json)] =
      items.map { case obj @ Json.Obj(f) => f("id") -> obj; case other => fail(s"not an object: $other") }
    assertEquals(items.size, 5)
    assertEquals(byId(0), json("\"1\"") -> json("""{"jsonrpc": "2.0", "result": 7, "id": "1"}"""))
    assertEquals(byId(1), json("\"2\"") -> json("""{"jsonrpc": "2.0", "result": 19, "id": "2"}"""))
    assertEquals(byId(2)._1, Json.Null: Json)
    assertEquals(byId(3)._1, Json.Str("5"): Json)
    assertEquals(byId(4), json("\"9\"") -> json("""{"jsonrpc": "2.0", "result": ["hello", 5], "id": "9"}"""))
  }

  test("batch: only notifications") {
    check(
      """[{"jsonrpc": "2.0", "method": "notify_sum", "params": [1,2,4]}, {"jsonrpc": "2.0", "method": "notify_hello", "params": [7]}]""",
      None
    )
  }

  test("a response sent to a server is an invalid request") {
    checkError("""{"jsonrpc": "2.0", "result": 1, "id": 4}""", Json.Num("4"), -32600)
  }
}
