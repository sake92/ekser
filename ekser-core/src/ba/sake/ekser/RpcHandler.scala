package ba.sake.ekser

import scala.deriving.Mirror
import scala.util.control.NonFatal
import ba.sake.tupson.*

/** Handles one call. Returns the `result`; throw [[RpcException]] to respond with an error. For a notification the
  * result is discarded.
  */
trait RpcHandler {
  def handle(ctx: RpcContext): Json
}

/** One incoming call.
  *
  * @param id
  *   `None` for a notification
  * @param peer
  *   the other side of a duplex connection, for calls back to it; `None` over HTTP
  */
final case class RpcContext(
    method: String,
    params: Option[Json],
    id: Option[RpcId] = None,
    peer: Option[RpcClient] = None,
    cancellation: Cancellation = Cancellation()
) {
  def isNotification: Boolean = id.isEmpty

  /** Decodes the params into a case class whose fields are the method's params. See [[RpcParams.as]]. */
  inline def paramsAs[A](using Mirror.ProductOf[A], JsonRW[A]): A = RpcParams.as[A](params)
}

object RpcContext {

  /** The call being handled, inside [[RpcRoutes]]. Like Sharaf's `Request.current`. */
  def current(using ctx: RpcContext): RpcContext = ctx
}

/** What a client needs: generated clients call through it, and handlers use it to call the other side. */
trait RpcClient {

  /** Sends a request and blocks until its response. Throws [[RpcException]] for an error response. */
  def request(method: String, params: Option[Json]): Json

  /** Sends a notification: no response. */
  def notify(method: String, params: Option[Json]): Unit
}

/** Whether the client cancelled a call. Handlers that run long check it between steps. */
final class Cancellation {
  @volatile private var cancelled = false

  def isCancelled: Boolean = cancelled
  def cancel(): Unit = cancelled = true
  def throwIfCancelled(): Unit = if cancelled then throw RpcException(RpcError.requestCancelled)
}

object RpcHandler {

  /** Runs the route that matches the method; -32601 when none does. */
  def apply(routes: RpcRoutes): RpcHandler = ctx => {
    given RpcContext = ctx
    routes.definition.applyOrElse(ctx.method, method => throw RpcException(RpcError.methodNotFound(method)))
  }

  /** Rejects every call with -32601. */
  val methodNotFound: RpcHandler = ctx => throw RpcException(RpcError.methodNotFound(ctx.method))

  /** Turns exceptions that `mapper` knows into error responses, e.g. validation errors into -32602. Others are left to
    * the [[Dispatcher]], which logs them and responds with -32603 without details.
    */
  def exceptions(next: RpcHandler)(mapper: PartialFunction[Throwable, RpcError]): RpcHandler = ctx =>
    try next.handle(ctx)
    catch {
      case e: RpcException                       => throw e
      case NonFatal(e) if mapper.isDefinedAt(e) => throw RpcException(mapper(e), e)
    }

  /** Logs one line per call with Scribe: method, id, duration and the error code if it failed. */
  def logging(next: RpcHandler): RpcHandler = ctx => {
    val start = System.nanoTime()
    def line(outcome: String) = {
      val millis = (System.nanoTime() - start) / 1_000_000
      val id = ctx.id.fold("notification")(id => s"id=${id.toJsonAst.toJson()}")
      s"${ctx.method} $id $outcome ${millis}ms"
    }
    try {
      val result = next.handle(ctx)
      scribe.info(line("ok"))
      result
    } catch {
      case e: RpcException =>
        scribe.info(line(s"error ${e.error.code}"))
        throw e
      case NonFatal(e) =>
        scribe.info(line(s"failed ${e.getClass.getName}"))
        throw e
    }
  }
}
