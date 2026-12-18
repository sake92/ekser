package ba.sake.ekser

import scala.collection.immutable.VectorMap
import ba.sake.tupson.*

/** A JSON-RPC error object. Codes from -32768 to -32000 are reserved by the spec. */
final case class RpcError(code: Int, message: String, data: Option[Json] = None) {
  def toJsonAst: Json =
    Json.Obj(VectorMap("code" -> Json.Num(code.toString), "message" -> Json.Str(message)) ++ data.map("data" -> _))
}

object RpcError {
  val ParseErrorCode = -32700
  val InvalidRequestCode = -32600
  val MethodNotFoundCode = -32601
  val InvalidParamsCode = -32602
  val InternalErrorCode = -32603
  val RequestCancelledCode = -32800

  /** The method exists but has no implementation yet. JSON-RPC has no code for this, so ekser takes the first one of
    * the range the spec leaves to servers (-32000 to -32099).
    */
  val NotImplementedCode = -32000

  def parseError(details: String): RpcError = RpcError(ParseErrorCode, s"Parse error: $details")
  def invalidRequest(details: String): RpcError = RpcError(InvalidRequestCode, s"Invalid Request: $details")
  def methodNotFound(method: String): RpcError = RpcError(MethodNotFoundCode, s"Method not found: $method")
  def invalidParams(details: String): RpcError = RpcError(InvalidParamsCode, s"Invalid params: $details")
  def internalError(details: String): RpcError = RpcError(InternalErrorCode, s"Internal error: $details")
  val internalError: RpcError = RpcError(InternalErrorCode, "Internal error")
  val requestCancelled: RpcError = RpcError(RequestCancelledCode, "Request cancelled")
  def notImplemented(method: String): RpcError = RpcError(NotImplementedCode, s"Not implemented: $method")

  /** Reads an error object; one that doesn't fit the spec becomes an internal error that keeps it as `data`. */
  def fromJsonAst(json: Json): RpcError = json match {
    case Json.Obj(fields) =>
      (fields.get("code"), fields.get("message")) match {
        case (Some(Json.Num(raw)), Some(Json.Str(message))) if raw.toIntOption.isDefined =>
          RpcError(raw.toInt, message, fields.get("data"))
        case _ => RpcError(InternalErrorCode, "Malformed error object", Some(json))
      }
    case other => RpcError(InternalErrorCode, "Malformed error object", Some(other))
  }
}

/** Thrown by handlers to respond with `error`, and by clients when they receive an error response. */
final class RpcException(val error: RpcError, cause: Throwable | Null = null)
    extends RuntimeException(s"[${error.code}] ${error.message}", cause)
