package ba.sake.ekser

import java.io.{ByteArrayOutputStream, EOFException, IOException, InputStream, OutputStream}
import java.nio.charset.StandardCharsets.{US_ASCII, UTF_8}

/** How messages are delimited on a byte stream. Both sides of a connection must use the same framing. */
trait Framing {

  /** Reads one message. Returns `None` at the end of the stream; throws [[java.io.IOException]] for a broken frame. */
  def read(in: InputStream): Option[String]

  /** Writes one message. The caller flushes. */
  def write(out: OutputStream, message: String): Unit
}

object Framing {

  val DefaultMaxBytes: Int = 16 * 1024 * 1024

  /** One message per line. Writing never produces a raw newline inside a message, since JSON escapes it. */
  val NewlineDelimited: Framing = newlineDelimited()

  /** LSP/BSP style: `Content-Length: <bytes>` and other headers, an empty line, then the message. */
  val ContentLength: Framing = contentLength()

  def newlineDelimited(maxBytes: Int = DefaultMaxBytes): Framing = new Framing {
    def read(in: InputStream): Option[String] = {
      val buf = ByteArrayOutputStream()
      var b = in.read()
      if b == -1 then return None
      while b != '\n' do {
        if b == -1 then throw EOFException("end of stream inside a message")
        if buf.size() >= maxBytes then throw IOException(s"message longer than $maxBytes bytes")
        buf.write(b)
        b = in.read()
      }
      val line = buf.toString(UTF_8)
      val message = if line.endsWith("\r") then line.dropRight(1) else line
      if message.isBlank then read(in) else Some(message)
    }

    def write(out: OutputStream, message: String): Unit = {
      out.write(message.getBytes(UTF_8))
      out.write('\n')
    }
  }

  def contentLength(maxBytes: Int = DefaultMaxBytes): Framing = new Framing {
    def read(in: InputStream): Option[String] = {
      var length = Option.empty[Int]
      var line = readHeaderLine(in, atStart = true)
      if line.isEmpty then return None
      while line.exists(_.nonEmpty) do {
        val header = line.get
        header.indexOf(':') match {
          case -1 => throw IOException(s"malformed header: $header")
          case i =>
            if header.take(i).trim.equalsIgnoreCase("Content-Length") then
              length = header.drop(i + 1).trim.toIntOption.filter(_ >= 0)
              if length.isEmpty then throw IOException(s"malformed header: $header")
        }
        line = readHeaderLine(in, atStart = false)
      }
      val n = length.getOrElse(throw IOException("missing Content-Length header"))
      if n > maxBytes then throw IOException(s"message longer than $maxBytes bytes")
      val bytes = in.readNBytes(n)
      if bytes.length < n then throw EOFException("end of stream inside a message")
      Some(String(bytes, UTF_8))
    }

    def write(out: OutputStream, message: String): Unit = {
      val bytes = message.getBytes(UTF_8)
      out.write(s"Content-Length: ${bytes.length}\r\n\r\n".getBytes(US_ASCII))
      out.write(bytes)
    }

    /** One header line without its line ending; `None` at the end of the stream before any byte of a message. */
    private def readHeaderLine(in: InputStream, atStart: Boolean): Option[String] = {
      val buf = ByteArrayOutputStream()
      var b = in.read()
      if b == -1 && atStart then return None
      while b != '\n' do {
        if b == -1 then throw EOFException("end of stream inside headers")
        if buf.size() >= 8192 then throw IOException("header line too long")
        buf.write(b)
        b = in.read()
      }
      val line = buf.toString(US_ASCII)
      Some(if line.endsWith("\r") then line.dropRight(1) else line)
    }
  }
}
