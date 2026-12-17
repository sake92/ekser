package ba.sake.ekser

import java.net.{InetSocketAddress, StandardProtocolFamily, StandardSocketOptions}
import java.nio.channels.SocketChannel

/** TCP sockets, with only the JDK. */
object Tcp {

  def connect(host: String, port: Int): Connection = {
    val channel = SocketChannel.open(InetSocketAddress(host, port)).nn
    channel.setOption(StandardSocketOptions.TCP_NODELAY, java.lang.Boolean.TRUE)
    SocketTransport.connection(channel)
  }

  /** Listens on `host:port` (port 0 picks a free one; see `address`) and calls `onConnect` on a new thread for every
    * connection.
    * The server keeps the process alive until it's closed.
    */
  def serve(host: String, port: Int)(onConnect: Connection => Unit): RunningServer = {
    val address = InetSocketAddress(host, port)
    val family = if address.getAddress.isInstanceOf[java.net.Inet6Address] then StandardProtocolFamily.INET6
                 else StandardProtocolFamily.INET
    SocketTransport.serve(family, address, "ekser-tcp")(onConnect)
  }
}
