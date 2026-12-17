package ba.sake.ekser

import java.net.{InetSocketAddress, StandardProtocolFamily, UnixDomainSocketAddress}
import java.nio.channels.{Channels, SocketChannel}
import java.nio.charset.StandardCharsets.UTF_8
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

  test("Unix domain socket: a client that half-closes, like nc with piped input, gets its answers") {
    val path = Files.createTempDirectory("ekser").nn.resolve("half.sock").nn
    val slowEcho: RpcHandler = ctx => { Thread.sleep(200); echo.handle(ctx) }
    val server = UnixSocket.serve(path)(conn => Peer(conn, slowEcho))
    val channel = SocketChannel.open(StandardProtocolFamily.UNIX).nn
    try {
      channel.connect(UnixDomainSocketAddress.of(path))
      val requests = (1 to 2).map(i => s"""{"jsonrpc":"2.0","method":"echo","params":["v$i"],"id":$i}\n""").mkString
      Channels.newOutputStream(channel).nn.write(requests.getBytes(UTF_8))
      channel.shutdownOutput()
      val responses = String(Channels.newInputStream(channel).nn.readAllBytes(), UTF_8).linesIterator.toSeq
      assertEquals(
        responses.map(_.parseJson[Json]).toSet,
        Set(
          """{"jsonrpc":"2.0","result":"v1","id":1}""".parseJson[Json],
          """{"jsonrpc":"2.0","result":"v2","id":2}""".parseJson[Json]
        )
      )
    } finally { channel.close(); server.close() }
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
