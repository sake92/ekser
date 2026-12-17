package ba.sake.ekser

import java.nio.channels.{Channels, Pipe}

object TestConnections {

  /** Two connected in-memory connections. */
  def pipes(): (Connection, Connection) = {
    val aToB = Pipe.open().nn
    val bToA = Pipe.open().nn
    val a = Connection(Channels.newInputStream(bToA.source).nn, Channels.newOutputStream(aToB.sink).nn)
    val b = Connection(Channels.newInputStream(aToB.source).nn, Channels.newOutputStream(bToA.sink).nn)
    (a, b)
  }
}
