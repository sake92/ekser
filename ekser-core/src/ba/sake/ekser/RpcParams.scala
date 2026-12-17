package ba.sake.ekser

import scala.collection.immutable.VectorMap
import scala.compiletime.constValueTuple
import scala.deriving.Mirror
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

object RpcParams {

  def encode[A: JsonRW](value: A): Option[Json] = Some(RpcResult(value))

  /** `None` means the param is absent. Trailing absent params are dropped, absent ones in the middle become `null`. */
  def byPosition(values: Option[Json]*): Option[Json] = {
    val trimmed = values.reverse.dropWhile(_.isEmpty).reverse
    Option.when(trimmed.nonEmpty)(Json.Arr(trimmed.map(_.getOrElse(Json.Null)).toVector))
  }

  def byName(values: (String, Option[Json])*): Option[Json] =
    Some(Json.Obj(VectorMap.from(values.collect { case (k, Some(v)) => k -> v })))

  /** Decodes incoming params into a case class whose fields are the method's params: field names are the param names,
    * field order their positions, so params sent by name and by position both work. `Option` fields may be absent or
    * `null`. Throws [[RpcException]] (invalid params) when the params don't fit.
    *
    * {{{
    * case class AddParams(a: Int, b: Int) derives JsonRW
    * val p = RpcParams.as[AddParams](ctx.params)
    * }}}
    */
  inline def as[A](params: Option[Json])(using m: Mirror.ProductOf[A], rw: JsonRW[A]): A =
    decode[A](params, constValueTuple[m.MirroredElemLabels].toList.map(_.toString))

  private def decode[A: JsonRW](params: Option[Json], names: Seq[String]): A = {
    val fields = params match {
      case None | Some(Json.Null) => VectorMap.empty
      case Some(Json.Arr(values)) =>
        if values.size > names.size then invalid(s"expected at most ${names.size} params, got ${values.size}")
        VectorMap.from(names.zip(values))
      case Some(Json.Obj(fields)) =>
        val unknown = fields.keySet -- names
        if unknown.nonEmpty then invalid(s"unknown params: ${unknown.mkString(", ")}")
        fields
      case Some(other) => invalid(s"params must be an array or an object, got: ${other.toJson()}")
    }
    try (Json.Obj(fields): Json).toJson().parseJson[A]
    catch { case NonFatal(e) => invalid(e.getMessage) }
  }

  private def invalid(details: String): Nothing = throw RpcException(RpcError.invalidParams(details))
}
