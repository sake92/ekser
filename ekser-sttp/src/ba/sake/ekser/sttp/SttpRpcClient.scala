package ba.sake.ekser.sttp

import java.util.concurrent.atomic.AtomicLong
import scala.concurrent.duration.FiniteDuration
import scala.util.control.NonFatal
import sttp.client4.*
import sttp.model.Uri
import ba.sake.tupson.*
import ba.sake.ekser.{Message, RpcClient, RpcError, RpcException, RpcId}

/** A JSON-RPC 2.0 client over HTTP: every call is one `POST` to `uri`.
  *
  * Failures throw [[RpcException]]: error responses with their own error, and transport problems (no connection, a
  * non-JSON-RPC HTTP error, a timeout) with -32603 and the cause attached.
  *
  * @param backend
  *   owned by the caller, who closes it; one backend can serve many clients
  * @param headers
  *   sent with every call, e.g. `Authorization`
  */
final class SttpRpcClient(
    uri: Uri,
    backend: SyncBackend,
    headers: Map[String, String] = Map.empty,
    timeout: Option[FiniteDuration] = None
) extends RpcClient {

  private val nextId = AtomicLong(1)

  def request(method: String, params: Option[Json]): Json = {
    val id = RpcId(nextId.getAndIncrement())
    val (status, body) = post(Message.Request(id, method, params))
    val response =
      try Message.fromJsonAst(body.parseJson[Json]).toOption
      catch { case NonFatal(_) => None }
    response match {
      case Some(Message.Response(`id`, result))            => result.fold(e => throw RpcException(e), identity)
      case Some(Message.Response(RpcId.Null, Left(error))) => throw RpcException(error) // e.g. a parse error
      case _ => throw RpcException(RpcError.internalError(s"unexpected HTTP response $status: ${body.take(200)}"))
    }
  }

  def notify(method: String, params: Option[Json]): Unit = {
    val (status, body) = post(Message.Notification(method, params))
    if !status.isSuccess then throw RpcException(RpcError.internalError(s"HTTP $status: ${body.take(200)}"))
  }

  private def post(message: Message): (sttp.model.StatusCode, String) = {
    val base = basicRequest
      .post(uri)
      .body(Message.write(Message.toJsonAst(message)))
      .contentType("application/json")
      .headers(headers)
      .response(asStringAlways)
    val request = timeout.fold(base)(base.readTimeout(_))
    try {
      val response = request.send(backend)
      (response.code, response.body)
    } catch {
      case NonFatal(e) => throw RpcException(RpcError.internalError(s"HTTP request failed: $e"), e)
    }
  }
}
