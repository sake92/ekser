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

  test("a reader reads by name or by position") {
    for params <- Seq("""{"pet": {"name": "rex", "tag": null}, "limit": 3}""", """[{"name": "rex", "tag": null}, 3]""")
    do {
      val p = RpcParams.reader(Some(params.parseJson[Json]), ParamStructure.Either, "pet", "limit")
      assertEquals(p.required[Pet]("pet"), Pet("rex", None))
      assertEquals(p.optional[Int]("limit"), Some(3))
    }
  }

  test("null and missing params are absent") {
    val p = RpcParams.reader(Some("[null]".parseJson[Json]), ParamStructure.Either, "a", "b")
    assertEquals(p.optional[Int]("a"), None)
    assertEquals(p.optional[Int]("b"), None)
    invalidParams(p.required[Int]("a"))
    assertEquals(RpcParams.reader(None, ParamStructure.ByName, "a").optional[Int]("a"), None)
  }

  test("params in the wrong structure are invalid") {
    invalidParams(RpcParams.reader(Some("[1]".parseJson[Json]), ParamStructure.ByName, "a"))
    invalidParams(RpcParams.reader(Some("""{"a": 1}""".parseJson[Json]), ParamStructure.ByPosition, "a"))
  }

  test("a param of the wrong type is invalid") {
    invalidParams(RpcParams.reader(Some("""["x"]""".parseJson[Json]), ParamStructure.Either, "a").required[Int]("a"))
  }

  test("results round-trip, including Unit") {
    assertEquals(RpcResult.decode[Pet](RpcResult(Pet("a", Some("b")))), Pet("a", Some("b")))
    assertEquals(RpcResult(()), Json.Null)
    assertEquals(intercept[RpcException](RpcResult.decode[Int](Json.Str("x"))).error.code, RpcError.InternalErrorCode)
  }
}
