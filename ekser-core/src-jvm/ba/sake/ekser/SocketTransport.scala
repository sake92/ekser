package ba.sake.ekser

import java.io.{InputStream, OutputStream}
import java.net.{SocketAddress, StandardProtocolFamily}
import java.nio.ByteBuffer
import java.nio.channels.{ClosedChannelException, ServerSocketChannel, SocketChannel}
import java.util.concurrent.ConcurrentHashMap
import scala.jdk.CollectionConverters.*
import scala.util.control.NonFatal

/** Socket streams and an accept loop shared by [[UnixSocket]] and [[Tcp]]. */
private[ekser] object SocketTransport {

  /** Streams that use the channel directly, so a read blocked in one thread doesn't block writes from another. */
  def connection(channel: SocketChannel, onClose: () => Unit = () => ()): Connection = new Connection {
    val in: InputStream = new InputStream {
      override def read(): Int = {
        val b = new Array[Byte](1)
        if read(b, 0, 1) == -1 then -1 else b(0) & 0xff
      }
      override def read(b: Array[Byte], off: Int, len: Int): Int =
        if len == 0 then 0 else channel.read(ByteBuffer.wrap(b, off, len))
      override def close(): Unit = channel.close()
    }
    val out: OutputStream = new OutputStream {
      override def write(b: Int): Unit = write(Array(b.toByte), 0, 1)
      override def write(b: Array[Byte], off: Int, len: Int): Unit = {
        val buf = ByteBuffer.wrap(b, off, len)
        while buf.hasRemaining do channel.write(buf)
      }
      override def close(): Unit = channel.close()
    }
    def close(): Unit =
      try channel.close()
      finally onClose()
  }

  def serve(
      family: StandardProtocolFamily,
      bindTo: SocketAddress,
      name: String,
      afterClose: () => Unit = () => ()
  )(onConnect: Connection => Unit): RunningServer = {
    val server = ServerSocketChannel.open(family).nn
    server.bind(bindTo)
    val open = ConcurrentHashMap.newKeySet[Connection]().nn
    // a non-daemon thread, so a running server keeps the process alive until it's closed
    Concurrency.spawnNonDaemon(s"$name-accept") {
      try
        while true do {
          val channel = server.accept().nn
          lazy val conn: Connection = connection(channel, () => open.remove(conn))
          open.add(conn)
          Concurrency.spawn(s"$name-connection") {
            try onConnect(conn)
            catch {
              case NonFatal(e) =>
                scribe.error(s"$name: connection handler failed", e)
                conn.close()
            }
          }
        }
      catch {
        case _: ClosedChannelException => ()
        case NonFatal(e)               => scribe.error(s"$name: accept failed", e)
      }
    }
    new RunningServer {
      val address: SocketAddress = server.getLocalAddress.nn
      def close(): Unit =
        try server.close()
        finally
          try open.asScala.toSeq.foreach(c => try c.close() catch { case NonFatal(_) => () })
          finally afterClose()
    }
  }
}
