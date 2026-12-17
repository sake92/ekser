package ba.sake.ekser

import java.io.{ByteArrayInputStream, ByteArrayOutputStream, IOException}
import java.nio.charset.StandardCharsets.UTF_8

class FramingSuite extends munit.FunSuite {

  private def written(framing: Framing, messages: String*): Array[Byte] = {
    val out = ByteArrayOutputStream()
    messages.foreach(framing.write(out, _))
    out.toByteArray
  }

  private def readAll(framing: Framing, bytes: Array[Byte]): Seq[String] = {
    val in = ByteArrayInputStream(bytes)
    Iterator.continually(framing.read(in)).takeWhile(_.isDefined).flatten.toSeq
  }

  private val messages = Seq("""{"a":1}""", """{"emoji":"čćž 🙂"}""", "{}")

  for framing <- Seq(Framing.NewlineDelimited, Framing.ContentLength) do
    test(s"round-trips messages, multi-byte characters included ($framing)") {
      assertEquals(readAll(framing, written(framing, messages*)), messages)
    }

  test("Content-Length counts bytes, not characters") {
    assertEquals(String(written(Framing.ContentLength, "\"ž\""), UTF_8), "Content-Length: 4\r\n\r\n\"ž\"")
  }

  test("Content-Length accepts other headers in any case, and bare \\n line endings") {
    val bytes = "content-type: application/vscode-jsonrpc; charset=utf-8\nCONTENT-LENGTH: 2\n\n{}".getBytes(UTF_8)
    assertEquals(readAll(Framing.ContentLength, bytes), Seq("{}"))
  }

  test("newline-delimited skips blank lines and strips \\r") {
    assertEquals(readAll(Framing.NewlineDelimited, "\n{}\r\n\r\n[]\n".getBytes(UTF_8)), Seq("{}", "[]"))
  }

  test("a truncated frame is an error, not the end of the stream") {
    intercept[IOException](readAll(Framing.NewlineDelimited, "{\"a\":".getBytes(UTF_8)))
    intercept[IOException](readAll(Framing.ContentLength, "Content-Length: 10\r\n\r\n{}".getBytes(UTF_8)))
    intercept[IOException](readAll(Framing.ContentLength, "Content-Length: 2\r\n".getBytes(UTF_8)))
  }

  test("broken headers are errors") {
    intercept[IOException](readAll(Framing.ContentLength, "Content-Type: x\r\n\r\n{}".getBytes(UTF_8)))
    intercept[IOException](readAll(Framing.ContentLength, "Content-Length: -1\r\n\r\n".getBytes(UTF_8)))
    intercept[IOException](readAll(Framing.ContentLength, "nonsense\r\n\r\n".getBytes(UTF_8)))
  }

  test("messages over the limit are rejected") {
    intercept[IOException](readAll(Framing.newlineDelimited(maxBytes = 4), "{\"a\":1}\n".getBytes(UTF_8)))
    intercept[IOException](readAll(Framing.contentLength(maxBytes = 4), written(Framing.ContentLength, "{\"a\":1}")))
  }
}
