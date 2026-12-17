package ba.sake.ekser

import java.io.{InputStream, OutputStream}

/** One duplex byte channel: a socket, a process's stdio, a pipe. Closing it closes both directions. */
trait Connection extends AutoCloseable {
  def in: InputStream
  def out: OutputStream
}

object Connection {
  def apply(input: InputStream, output: OutputStream, onClose: () => Unit = () => ()): Connection = new Connection {
    val in: InputStream = input
    val out: OutputStream = output
    def close(): Unit =
      try onClose()
      finally
        try input.close()
        finally output.close()
  }
}

/** A server that accepts connections. Closing it stops accepting and closes the connections it accepted. */
trait RunningServer extends AutoCloseable {
  def address: java.net.SocketAddress
}
