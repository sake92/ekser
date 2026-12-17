package ba.sake.ekser

import scala.collection.immutable.VectorMap
import scala.util.control.NonFatal
import ba.sake.tupson.*

/** A request id. The spec allows a string, a number or null (discouraged, but used in error responses). */
enum RpcId {
  case Num(raw: String)
  case Str(value: String)
  case Null

  def toJsonAst: Json = this match {
    case Num(raw)   => Json.Num(raw)
    case Str(value) => Json.Str(value)
    case Null       => Json.Null
  }
}

object RpcId {
  def apply(n: Long): RpcId = Num(n.toString)

  def fromJsonAst(json: Json): Option[RpcId] = json match {
    case Json.Num(raw)   => Some(Num(raw))
    case Json.Str(value) => Some(Str(value))
    case Json.Null       => Some(Null)
    case _               => None
  }
}

/** One JSON-RPC 2.0 message. */
sealed trait Message

object Message {

  /** A message that asks the other side to run a method: a request or a notification. */
  sealed trait Call extends Message {
    def method: String
    def params: Option[Json]
  }

  final case class Request(id: RpcId, method: String, params: Option[Json] = None) extends Call
  final case class Notification(method: String, params: Option[Json] = None) extends Call
  final case class Response(id: RpcId, result: Either[RpcError, Json]) extends Message

  def toJsonAst(message: Message): Json = message match {
    case Request(id, method, params) =>
      obj("id" -> Some(id.toJsonAst), "method" -> Some(Json.Str(method)), "params" -> params)
    case Notification(method, params) =>
      obj("method" -> Some(Json.Str(method)), "params" -> params)
    case Response(id, Right(result)) =>
      obj("id" -> Some(id.toJsonAst), "result" -> Some(result))
    case Response(id, Left(error)) =>
      obj("id" -> Some(id.toJsonAst), "error" -> Some(error.toJsonAst))
  }

  /** Reads one message. One that doesn't fit the spec becomes the error response to send back. */
  def fromJsonAst(json: Json): Either[Response, Message] = json match {
    case Json.Obj(fields) =>
      val rawId = fields.get("id")
      val id = rawId.flatMap(RpcId.fromJsonAst)
      def invalid(details: String) = Left(Response(id.getOrElse(RpcId.Null), Left(RpcError.invalidRequest(details))))
      if !fields.get("jsonrpc").contains(Json.Str("2.0")) then invalid("\"jsonrpc\" must be \"2.0\"")
      else if rawId.isDefined && id.isEmpty then invalid("\"id\" must be a string, a number or null")
      else
        fields.get("method") match {
          case Some(Json.Str(method)) =>
            fields.get("params") match {
              case Some(Json.Arr(_) | Json.Obj(_)) | None =>
                val params = fields.get("params")
                Right(id.fold(Notification(method, params))(Request(_, method, params)))
              case Some(_) => invalid("\"params\" must be an array or an object")
            }
          case Some(_) => invalid("\"method\" must be a string")
          case None =>
            (id, fields.get("result"), fields.get("error")) match {
              case (Some(id), Some(result), None) => Right(Response(id, Right(result)))
              case (Some(id), None, Some(error))  => Right(Response(id, Left(RpcError.fromJsonAst(error))))
              case _ => invalid("expected \"method\", or \"id\" with exactly one of \"result\" and \"error\"")
            }
        }
    case _ => Left(Response(RpcId.Null, Left(RpcError.invalidRequest("expected an object"))))
  }

  /** Parses a payload, which is a single message or a batch. */
  def parse(text: String): Either[RpcError, Json] =
    try Right(text.parseJson[Json])
    catch {
      // the parser's first line says what's wrong; the rest repeats the input with a caret under the error
      case NonFatal(e) => Left(RpcError.parseError(String.valueOf(e.getMessage).linesIterator.nextOption().getOrElse("")))
    }

  def write(json: Json): String = json.toJson()

  private def obj(fields: (String, Option[Json])*): Json =
    Json.Obj(VectorMap("jsonrpc" -> Json.Str("2.0")) ++ fields.collect { case (k, Some(v)) => k -> v })
}
