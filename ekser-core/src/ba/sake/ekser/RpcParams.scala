package ba.sake.ekser

import scala.collection.immutable.VectorMap
import scala.util.control.NonFatal
import ba.sake.tupson.*

/** For methods whose result is `null`. */
given unitJsonRW: JsonRW[Unit] = JsonRW[Json].bimap(_ => ())(_ => Json.Null)

/** Encodes results (server) and decodes them (client). */
object RpcResult {
  // tupson has no direct value <-> AST conversion, so values go through a string
  def apply[A: JsonRW](value: A): Json = value.toJson().parseJson[Json]

  def decode[A: JsonRW](json: Json): A =
    try json.toJson().parseJson[A]
    catch {
      case NonFatal(e) => throw RpcException(RpcError.internalError(s"cannot decode result: ${e.getMessage}"), e)
    }
}

/** How a method accepts its params. */
enum ParamStructure {
  case ByName, ByPosition, Either
}

object RpcParams {

  def encode[A: JsonRW](value: A): Option[Json] = Some(RpcResult(value))

  /** `None` means the param is absent. Trailing absent params are dropped, absent ones in the middle become `null`. */
  def byPosition(values: Option[Json]*): Option[Json] = {
    val trimmed = values.reverse.dropWhile(_.isEmpty).reverse
    Option.when(trimmed.nonEmpty)(Json.Arr(trimmed.map(_.getOrElse(Json.Null)).toVector))
  }

  def byName(values: (String, Option[Json])*): Option[Json] =
    Some(Json.Obj(VectorMap.from(values.collect { case (k, Some(v)) => k -> v })))

  /** Reads incoming params by the names of a method's params, in order. Throws [[RpcException]] (invalid params) when
    * they don't fit the method.
    */
  def reader(params: Option[Json], structure: ParamStructure, names: String*): Reader = params match {
    case None | Some(Json.Null) => Reader(_ => None, names)
    case Some(Json.Arr(values)) if structure != ParamStructure.ByName =>
      if values.size > names.size then invalid(s"expected at most ${names.size} params, got ${values.size}")
      Reader(name => values.lift(names.indexOf(name)), names) // by position: the name's index
    case Some(Json.Obj(fields)) if structure != ParamStructure.ByPosition =>
      val unknown = fields.keySet -- names
      if unknown.nonEmpty then invalid(s"unknown params: ${unknown.mkString(", ")}")
      Reader(fields.get, names)
    case Some(other) =>
      val expected = structure match {
        case ParamStructure.ByName     => "by name"
        case ParamStructure.ByPosition => "by position"
        case ParamStructure.Either     => "as an array or an object"
      }
      invalid(s"params must be passed $expected, got: ${other.toJson()}")
  }

  /** Reads params by name, whether they were sent by name or by position. */
  final class Reader private[RpcParams] (values: String => Option[Json], names: Seq[String]) {
    def required[A: JsonRW](name: String): A =
      optional[A](name).getOrElse(invalid(s"missing required param '$name'"))

    def optional[A: JsonRW](name: String): Option[A] = {
      require(names.contains(name), s"'$name' is not a param of this method, expected one of: ${names.mkString(", ")}")
      values(name).filterNot(_ == Json.Null).map { json =>
        try json.toJson().parseJson[A]
        catch { case NonFatal(e) => invalid(s"'$name': ${e.getMessage}") }
      }
    }
  }

  private def invalid(details: String): Nothing = throw RpcException(RpcError.invalidParams(details))
}
