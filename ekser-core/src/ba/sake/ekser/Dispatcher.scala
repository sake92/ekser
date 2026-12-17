package ba.sake.ekser

import scala.util.control.NonFatal
import ba.sake.tupson.*

/** Runs incoming calls through a handler and builds the responses. The protocol rules live here, so every transport
  * behaves the same: notifications get no response, batches get one array, malformed messages get the matching error.
  */
final class Dispatcher(handler: RpcHandler) {

  /** Handles one payload as received (a message or a batch). Returns the payload to send back, if any. */
  def dispatchText(text: String, peer: Option[RpcClient] = None): Option[String] =
    Message.parse(text) match {
      case Left(error) => Some(Message.write(Message.toJsonAst(Message.Response(RpcId.Null, Left(error)))))
      case Right(json) => dispatchJson(json, peer).map(Message.write)
    }

  /** Handles one parsed payload. Responses in it are invalid here: duplex transports route them before this. */
  def dispatchJson(json: Json, peer: Option[RpcClient] = None): Option[Json] = json match {
    case Json.Arr(items) if items.isEmpty =>
      Some(Message.toJsonAst(Message.Response(RpcId.Null, Left(RpcError.invalidRequest("empty batch")))))
    case Json.Arr(items) =>
      val responses = Concurrency.parallel(items.map(item => () => dispatchOne(item, peer))).flatten
      Option.when(responses.nonEmpty)(Json.Arr(responses.map(Message.toJsonAst).toVector))
    case single =>
      dispatchOne(single, peer).map(Message.toJsonAst)
  }

  /** Runs one call. Returns its response, or `None` for a notification. */
  def dispatch(
      call: Message.Call,
      peer: Option[RpcClient] = None,
      cancellation: Cancellation = Cancellation()
  ): Option[Message.Response] = {
    val id = call match {
      case Message.Request(id, _, _) => Some(id)
      case _: Message.Notification   => None
    }
    val result =
      try Right(handler.handle(RpcContext(call.method, call.params, id, peer, cancellation)))
      catch {
        case e: RpcException                         => Left(e.error) // throwIfCancelled gives -32800 itself
        case _: InterruptedException                 => Left(cancelledOr(cancellation, RpcError.internalError))
        case NonFatal(_) if cancellation.isCancelled => Left(RpcError.requestCancelled) // e.g. interrupted I/O
        case NonFatal(e) =>
          scribe.error(s"JSON-RPC method ${call.method} failed", e)
          Left(RpcError.internalError)
      }
    id match {
      case Some(id) => Some(Message.Response(id, result))
      case None =>
        result.left.foreach(e => scribe.warn(s"JSON-RPC notification ${call.method} failed: [${e.code}] ${e.message}"))
        None
    }
  }

  private def cancelledOr(cancellation: Cancellation, error: RpcError): RpcError =
    if cancellation.isCancelled then RpcError.requestCancelled else error

  private def dispatchOne(json: Json, peer: Option[RpcClient]): Option[Message.Response] =
    Message.fromJsonAst(json) match {
      case Left(errorResponse)        => Some(errorResponse)
      case Right(call: Message.Call)  => dispatch(call, peer)
      case Right(r: Message.Response) =>
        Some(Message.Response(r.id, Left(RpcError.invalidRequest("unexpected response"))))
    }
}
