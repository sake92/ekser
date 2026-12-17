package ba.sake.ekser

import java.io.{BufferedInputStream, BufferedOutputStream}
import java.util.concurrent.{ConcurrentHashMap, CountDownLatch, LinkedBlockingQueue, TimeUnit}
import java.util.concurrent.atomic.{AtomicInteger, AtomicLong}
import scala.concurrent.{Await, Promise, TimeoutException}
import scala.concurrent.duration.{Duration, FiniteDuration}
import scala.collection.immutable.VectorMap
import scala.jdk.CollectionConverters.*
import scala.util.control.NonFatal
import ba.sake.tupson.*

/** One end of a JSON-RPC connection over a duplex byte stream. Both ends are equal: each can send requests and
  * notifications, and each handles the other's with its `handler`.
  *
  *   - many calls in flight at once, correlated by `id`
  *   - every incoming call runs on its own virtual thread, so a slow handler doesn't block the connection; the reader
  *     and writer are daemon platform threads
  *   - handlers get this peer as `ctx.peer`, to call back the other side
  *   - when the other side stops sending (end of input, e.g. a half-closed socket or a closed stdin), the peer
  *     stops reading, lets the incoming calls in flight finish, sends their responses and everything else queued, then
  *     closes. Its own pending requests fail at once with [[RpcException]]: no response can arrive anymore.
  *   - when the connection fails, or is closed, pending requests fail and incoming calls in flight are cancelled
  *   - cancellation, LSP style: `$/cancelRequest` with `{"id": ...}` cancels an incoming call (see [[Cancellation]]);
  *     an outgoing request sends it when it times out or when the calling thread is interrupted
  *
  * @param requestTimeout
  *   the default for [[request]]; `None` waits forever
  *
  * The peer starts reading as soon as it's created.
  */
final class Peer(
    connection: Connection,
    handler: RpcHandler = RpcHandler.methodNotFound,
    framing: Framing = Framing.NewlineDelimited,
    name: String = "ekser-peer",
    requestTimeout: Option[FiniteDuration] = None
) extends RpcClient,
      AutoCloseable {

  private val dispatcher = Dispatcher(handler)
  private val in = BufferedInputStream(connection.in)
  private val out = BufferedOutputStream(connection.out)
  private val outbox = LinkedBlockingQueue[Option[String]]() // None stops the writer
  private val nextId = AtomicLong(1)
  private val pending = ConcurrentHashMap[RpcId, Promise[Either[RpcError, Json]]]()
  private val inFlight = ConcurrentHashMap[RpcId, (Thread, Cancellation)]()
  private val closedPromise = Promise[Unit]()
  private val writerDone = CountDownLatch(1)
  private val activeCalls = AtomicInteger(0) // incoming calls and batches still running
  private val idle = Object() // notified when activeCalls drops to 0, or on shutdown
  @volatile private var closed = false
  @volatile private var inputEnded = false // the other side stopped sending: no responses can arrive

  def request(method: String, params: Option[Json]): Json = request(method, params, requestTimeout)

  /** Like [[request]], with its own timeout. When it runs out, or when the calling thread is interrupted, the request
    * is cancelled with `$/cancelRequest` and a response that comes later is ignored. A timeout throws
    * [[RpcException]] with -32800; an interrupt throws [[InterruptedException]].
    */
  def request(method: String, params: Option[Json], timeout: Option[FiniteDuration]): Json = {
    val id = RpcId(nextId.getAndIncrement())
    val response = Promise[Either[RpcError, Json]]()
    pending.put(id, response)
    try {
      if closed || inputEnded then throw connectionClosed
      send(Message.Request(id, method, params))
      val result =
        try Await.result(response.future, timeout.getOrElse(Duration.Inf))
        catch {
          case _: TimeoutException =>
            cancel(id)
            Left(RpcError(RpcError.RequestCancelledCode, s"Request cancelled: no response within ${timeout.get}"))
          case e: InterruptedException =>
            cancel(id)
            throw e
        }
      result.fold(e => throw RpcException(e), identity)
    } finally pending.remove(id)
  }

  def notify(method: String, params: Option[Json]): Unit = {
    if closed then throw connectionClosed
    send(Message.Notification(method, params))
  }

  def isClosed: Boolean = closed

  /** Blocks until the connection ends, e.g. in a server's `main`. */
  def awaitClosed(): Unit = Await.result(closedPromise.future, Duration.Inf)

  /** Sends what's already queued (waiting at most 2 seconds), then closes the connection. */
  override def close(): Unit = shutdown(graceful = true)

  /* ---- incoming ---- */

  private def readLoop(): Unit = {
    var endOfInput = false
    try {
      var message = framing.read(in)
      while message.isDefined do {
        receive(message.get)
        message = framing.read(in)
      }
      endOfInput = true
    } catch {
      case NonFatal(e) if !closed => scribe.warn(s"$name: connection failed: $e")
      case NonFatal(_)            => () // closed by us
    } finally {
      if endOfInput then drainAfterEndOfInput()
      shutdown(graceful = endOfInput)
    }
  }

  /** The other side may have only half-closed the connection and still be reading, like `nc` with piped input: answer
    * the calls it already sent before closing.
    */
  private def drainAfterEndOfInput(): Unit = {
    inputEnded = true
    pending.values.asScala.foreach(_.trySuccess(Left(connectionClosed.error)))
    idle.synchronized {
      while activeCalls.get() > 0 && !closed do idle.wait()
    }
  }

  /** Runs an incoming call on its own virtual thread, counted until it ends. Only the reader thread calls this. */
  private def spawnCall(threadName: String)(body: => Unit): Unit = {
    activeCalls.incrementAndGet()
    Concurrency.spawn(threadName) {
      try body
      finally if activeCalls.decrementAndGet() == 0 then idle.synchronized(idle.notifyAll())
    }
  }

  private def receive(text: String): Unit =
    Message.parse(text) match {
      case Left(error) => sendSafely(Message.Response(RpcId.Null, Left(error)))
      case Right(batch: Json.Arr) =>
        spawnCall(s"$name-batch") {
          dispatcher.dispatchJson(batch, Some(this)).foreach(json => writeSafely(Message.write(json)))
        }
      case Right(json) =>
        Message.fromJsonAst(json) match {
          case Left(errorResponse) => sendSafely(errorResponse)
          case Right(Message.Response(id, result)) =>
            Option(pending.get(id)) match {
              case Some(promise) => promise.trySuccess(result)
              case None          => scribe.debug(s"$name: response for unknown or cancelled id ${id.toJsonAst.toJson()}")
            }
          case Right(Message.Notification(Peer.CancelRequest, params)) =>
            cancelIdOf(params).flatMap(id => Option(inFlight.get(id))).foreach(cancelInFlight)
          case Right(call: Message.Notification) =>
            spawnCall(s"$name-${call.method}")(dispatcher.dispatch(call, Some(this)))
          case Right(call: Message.Request) =>
            spawnCall(s"$name-${call.method}")(handleRequest(call))
        }
    }

  private def handleRequest(call: Message.Request): Unit = {
    val entry = (Thread.currentThread().nn, Cancellation())
    inFlight.put(call.id, entry)
    val response =
      try dispatcher.dispatch(call, Some(this), entry._2)
      finally inFlight.remove(call.id, entry)
    response.foreach(sendSafely)
  }

  /** Interrupting is safe: handlers never write to the connection themselves, the writer thread does. */
  private def cancelInFlight(entry: (Thread, Cancellation)): Unit = {
    entry._2.cancel()
    entry._1.interrupt()
  }

  private def cancelIdOf(params: Option[Json]): Option[RpcId] = params match {
    case Some(Json.Obj(fields)) => fields.get("id").flatMap(RpcId.fromJsonAst)
    case _                      => None
  }

  private def cancel(id: RpcId): Unit =
    pending.remove(id)
    if !closed then
      send(Message.Notification(Peer.CancelRequest, Some(Json.Obj(VectorMap("id" -> id.toJsonAst)))))

  /* ---- outgoing ---- */

  private def send(message: Message): Unit = write(Message.write(Message.toJsonAst(message)))

  /** Queues a message for the writer thread. Callers never touch the connection, so an interrupted caller can't break
    * it (an interrupt during a write closes a socket channel).
    */
  private def write(text: String): Unit = outbox.offer(Some(text))

  private def sendSafely(message: Message): Unit = if !closed then send(message)

  private def writeSafely(text: String): Unit = if !closed then write(text)

  private def writeLoop(): Unit =
    try {
      var next = outbox.take()
      while next.isDefined do {
        framing.write(out, next.get)
        if outbox.isEmpty then out.flush() // one flush for a burst of messages
        next = outbox.take()
      }
      out.flush() // the last messages, before the stop signal
    } catch {
      case NonFatal(e) if !closed => scribe.warn(s"$name: cannot send: $e")
      case NonFatal(_)            => ()
    } finally {
      writerDone.countDown()
      shutdown(graceful = false)
    }

  private def shutdown(graceful: Boolean): Unit = {
    val first = synchronized { val was = closed; closed = true; !was }
    if first then {
      pending.values.asScala.foreach(_.trySuccess(Left(connectionClosed.error)))
      inFlight.values.asScala.foreach(cancelInFlight) // nobody waits for their responses anymore
      idle.synchronized(idle.notifyAll()) // stops waiting for in-flight calls after end of input
      outbox.offer(None)
      if graceful then writerDone.await(Peer.DrainTimeoutMillis, TimeUnit.MILLISECONDS)
      try connection.close()
      catch { case NonFatal(_) => () }
      closedPromise.trySuccess(())
    }
  }

  private def connectionClosed = RpcException(RpcError.internalError("connection closed"))

  // platform threads: they block on the connection for its whole life, which must not pin virtual-thread carriers
  Concurrency.spawnDaemon(s"$name-writer")(writeLoop())
  Concurrency.spawnDaemon(s"$name-reader")(readLoop())
}

object Peer {

  /** The LSP notification that cancels a request: `{"id": <the request's id>}`. */
  val CancelRequest = "$/cancelRequest"

  private val DrainTimeoutMillis = 2000L
}
