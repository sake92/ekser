package ba.sake.ekser

import java.io.{BufferedInputStream, BufferedOutputStream, IOException}
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicLong
import java.util.concurrent.locks.ReentrantLock
import scala.concurrent.{Await, Promise}
import scala.concurrent.duration.Duration
import scala.jdk.CollectionConverters.*
import scala.util.control.NonFatal
import ba.sake.tupson.*

/** One end of a JSON-RPC connection over a duplex byte stream. Both ends are equal: each can send requests and
  * notifications, and each handles the other's with its `handler`.
  *
  *   - many calls in flight at once, correlated by `id`
  *   - every incoming call runs on its own (virtual) thread, so a slow handler doesn't block the connection
  *   - handlers get this peer as `ctx.peer`, to call back the other side
  *   - when the connection ends, pending requests fail with [[RpcException]]
  *
  * The peer starts reading as soon as it's created.
  */
final class Peer(
    connection: Connection,
    handler: RpcHandler = RpcHandler.methodNotFound,
    framing: Framing = Framing.NewlineDelimited,
    name: String = "ekser-peer"
) extends RpcClient,
      AutoCloseable {

  private val dispatcher = Dispatcher(handler)
  private val in = BufferedInputStream(connection.in)
  private val out = BufferedOutputStream(connection.out)
  private val writeLock = ReentrantLock()
  private val nextId = AtomicLong(1)
  private val pending = ConcurrentHashMap[RpcId, Promise[Either[RpcError, Json]]]()
  private val closedPromise = Promise[Unit]()
  @volatile private var closed = false

  def request(method: String, params: Option[Json]): Json = {
    val id = RpcId(nextId.getAndIncrement())
    val response = Promise[Either[RpcError, Json]]()
    pending.put(id, response)
    try {
      if closed then throw connectionClosed
      send(Message.Request(id, method, params))
      Await.result(response.future, Duration.Inf).fold(e => throw RpcException(e), identity)
    } finally pending.remove(id)
  }

  def notify(method: String, params: Option[Json]): Unit = {
    if closed then throw connectionClosed
    send(Message.Notification(method, params))
  }

  def isClosed: Boolean = closed

  /** Blocks until the connection ends, e.g. in a server's `main`. */
  def awaitClosed(): Unit = Await.result(closedPromise.future, Duration.Inf)

  override def close(): Unit = shutdown()

  /* ---- incoming ---- */

  private def readLoop(): Unit =
    try {
      var message = framing.read(in)
      while message.isDefined do {
        receive(message.get)
        message = framing.read(in)
      }
    } catch {
      case NonFatal(e) if !closed => scribe.warn(s"$name: connection failed: $e")
      case NonFatal(_)            => () // closed by us
    } finally shutdown()

  private def receive(text: String): Unit =
    Message.parse(text) match {
      case Left(error) => sendSafely(Message.Response(RpcId.Null, Left(error)))
      case Right(batch: Json.Arr) =>
        Concurrency.spawn(s"$name-batch") {
          dispatcher.dispatchJson(batch, Some(this)).foreach(json => writeSafely(Message.write(json)))
        }
      case Right(json) =>
        Message.fromJsonAst(json) match {
          case Left(errorResponse) => sendSafely(errorResponse)
          case Right(Message.Response(id, result)) =>
            Option(pending.get(id)) match {
              case Some(promise) => promise.trySuccess(result)
              case None          => scribe.warn(s"$name: response for unknown id ${id.toJsonAst.toJson()}")
            }
          case Right(call: Message.Call) =>
            Concurrency.spawn(s"$name-${call.method}") {
              dispatcher.dispatch(call, Some(this)).foreach(sendSafely)
            }
        }
    }

  /* ---- outgoing ---- */

  private def send(message: Message): Unit = write(Message.write(Message.toJsonAst(message)))

  private def write(text: String): Unit = {
    writeLock.lock()
    try {
      framing.write(out, text)
      out.flush()
    } catch {
      case e: IOException =>
        shutdown()
        throw RpcException(RpcError.internalError(s"connection closed: $e"), e)
    } finally writeLock.unlock()
  }

  /** For responses: there's nobody to throw to, so failures are logged. */
  private def sendSafely(message: Message): Unit = writeSafely(Message.write(Message.toJsonAst(message)))

  private def writeSafely(text: String): Unit =
    try write(text)
    catch { case NonFatal(e) => if !closed then scribe.warn(s"$name: cannot send: $e") }

  private def shutdown(): Unit = {
    val first = synchronized { val was = closed; closed = true; !was }
    if first then {
      try connection.close()
      catch { case NonFatal(_) => () }
      pending.values.asScala.foreach(_.trySuccess(Left(connectionClosed.error)))
      closedPromise.trySuccess(())
    }
  }

  private def connectionClosed = RpcException(RpcError.internalError("connection closed"))

  Concurrency.spawn(s"$name-reader")(readLoop())
}
