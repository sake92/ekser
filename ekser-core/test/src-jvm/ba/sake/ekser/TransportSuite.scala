package ba.sake.ekser

import java.net.InetSocketAddress
import java.nio.file.Files
import ba.sake.tupson.*

class TransportSuite extends munit.FunSuite {

  private val echo: RpcHandler = ctx =>
    ctx.method match {
      case "echo" => RpcParams.reader(ctx.params, ParamStructure.Either, "value").required[Json]("value")
      case other  => throw RpcException(RpcError.methodNotFound(other))
    }

  private def echoed(client: RpcClient, value: String): String =
    RpcResult.decode[String](client.request("echo", RpcParams.byPosition(RpcParams.encode(value))))

  test("Unix domain socket: several clients, and closing the server closes them and deletes the socket file") {
    val path = Files.createTempDirectory("ekser").nn.resolve("test.sock").nn
    val server = UnixSocket.serve(path)(conn => Peer(conn, echo))
    val clients = (1 to 3).map(_ => Peer(UnixSocket.connect(path)))
    try {
      clients.zipWithIndex.foreach((c, i) => assertEquals(echoed(c, s"hi $i"), s"hi $i"))
      server.close()
      clients.foreach(_.awaitClosed())
      assert(!Files.exists(path))
    } finally { clients.foreach(_.close()); server.close() }
  }

  test("TCP on a free port, with Content-Length framing") {
    val server = Tcp.serve("127.0.0.1", 0)(conn => Peer(conn, echo, Framing.ContentLength))
    val port = server.address.asInstanceOf[InetSocketAddress].getPort
    val client = Peer(Tcp.connect("127.0.0.1", port), framing = Framing.ContentLength)
    try assertEquals(echoed(client, "über"), "über")
    finally { client.close(); server.close() }
  }

  test("a running server keeps the process alive: its accept thread isn't a daemon") {
    def acceptThreads = Thread.getAllStackTraces.nn.keySet.nn.toArray.toSeq
      .collect { case t: Thread if t.getName == "ekser-tcp-accept" => t }
    val server = Tcp.serve("127.0.0.1", 0)(conn => conn.close())
    try {
      assert(acceptThreads.nonEmpty)
      assert(acceptThreads.forall(t => !t.isDaemon))
    } finally server.close()
  }

  test("a child process over stdio") {
    // `cat` sends our own request back, so this peer answers it and then gets its own answer: one round trip each way
    val peer = Peer(Stdio.launch(Seq("cat")), echo)
    try assertEquals(echoed(peer, "via cat"), "via cat")
    finally peer.close()
    peer.awaitClosed()
  }
}
