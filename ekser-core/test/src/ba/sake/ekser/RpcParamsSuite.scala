package ba.sake.ekser

import ba.sake.tupson.*

class RpcParamsSuite extends munit.FunSuite {

  case class Pet(name: String, tag: Option[String]) derives JsonRW

  private def invalidParams(body: => Any)(using munit.Location): Unit =
    assertEquals(intercept[RpcException](body).error.code, RpcError.InvalidParamsCode)

  test("byPosition drops trailing absent params and fills gaps with null") {
    assertEquals(
      RpcParams.byPosition(RpcParams.encode(1), None, RpcParams.encode(3), None),
      Some("[1,null,3]".parseJson[Json])
    )
    assertEquals(RpcParams.byPosition(None, None), None)
  }

  test("byName leaves out absent params") {
    assertEquals(
      RpcParams.byName("a" -> RpcParams.encode(1), "b" -> None),
      Some("""{"a": 1}""".parseJson[Json])
    )
  }

  case class Search(pet: Pet, limit: Option[Int]) derives JsonRW

  private def as(params: String): Search = RpcParams.as[Search](Some(params.parseJson[Json]))

  test("params decode into a case class, by name or by position") {
    for params <- Seq("""{"pet": {"name": "rex", "tag": null}, "limit": 3}""", """[{"name": "rex", "tag": null}, 3]""")
    do
      assertEquals(
        RpcContext("search", Some(params.parseJson[Json])).paramsAs[Search],
        Search(Pet("rex", None), Some(3))
      )
  }

  test("the params class can be local to the method's case") {
    val handler: RpcHandler = ctx =>
      ctx.method match {
        case "add" =>
          case class Params(a: Int, b: Int) derives JsonRW
          val p = ctx.paramsAs[Params]
          RpcResult(p.a + p.b)
      }
    assertEquals(handler.handle(RpcContext("add", Some("[2, 3]".parseJson[Json]))), Json.Num("5"))
  }

  test("absent and null params decode as None") {
    for params <- Seq("""{"pet": {"name": "rex"}}""", """[{"name": "rex"}]""", """[{"name": "rex"}, null]""")
    do assertEquals(as(params), Search(Pet("rex", None), None))
  }

  test("unknown params are ignored, by name, by position and nested") {
    for params <- Seq(
        """{"pet": {"name": "rex", "colour": "red"}, "limit": 3, "sort": "name"}""",
        """[{"name": "rex"}, 3, "name"]"""
      )
    do assertEquals(as(params), Search(Pet("rex", None), Some(3)))
  }

  test("missing and mistyped params are invalid") {
    invalidParams(as("""{"limit": 3}"""))
    invalidParams(as("""[]"""))
    invalidParams(as("""[null]"""))
    invalidParams(RpcParams.as[Search](None))
    invalidParams(as("""[{"name": "rex"}, "x"]"""))
  }

  test("results round-trip, including Unit") {
    assertEquals(RpcResult.decode[Pet](RpcResult(Pet("a", Some("b")))), Pet("a", Some("b")))
    assertEquals(RpcResult(()), Json.Null)
    assertEquals(intercept[RpcException](RpcResult.decode[Int](Json.Str("x"))).error.code, RpcError.InternalErrorCode)
  }
}
