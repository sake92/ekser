package ba.sake.ekser

import java.net.{StandardProtocolFamily, UnixDomainSocketAddress}
import java.nio.channels.SocketChannel
import java.nio.file.{Files, Path}

/** Unix domain sockets, with only the JDK. */
object UnixSocket {

  def connect(path: Path): Connection = {
    val channel = SocketChannel.open(StandardProtocolFamily.UNIX).nn
    channel.connect(UnixDomainSocketAddress.of(path))
    SocketTransport.connection(channel)
  }

  /** Listens on `path`, replacing a stale socket file, and calls `onConnect` on a new thread for every connection.
    * The server keeps the process alive until it's closed, which also deletes the socket file.
    */
  def serve(path: Path)(onConnect: Connection => Unit): RunningServer = {
    Files.deleteIfExists(path)
    SocketTransport.serve(
      StandardProtocolFamily.UNIX,
      UnixDomainSocketAddress.of(path),
      "ekser-unix",
      afterClose = () => Files.deleteIfExists(path)
    )(onConnect)
  }
}
