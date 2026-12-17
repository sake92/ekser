package ba.sake.ekser

import java.io.{FileDescriptor, FileInputStream, FileOutputStream, PrintStream}
import java.nio.file.Path
import java.util.concurrent.TimeUnit

/** Standard input and output: this process as a server, or a child process as one. */
object Stdio {

  /** This process's stdin and stdout. Anything else printed to stdout would corrupt the protocol, so by default
    * `System.out` is redirected to stderr (logs included).
    */
  def connection(redirectSystemOut: Boolean = true): Connection = {
    if redirectSystemOut then System.setOut(PrintStream(FileOutputStream(FileDescriptor.err), true))
    Connection(FileInputStream(FileDescriptor.in), FileOutputStream(FileDescriptor.out))
  }

  /** Starts `command` and talks to it over its stdin and stdout; its stderr goes to this process's stderr. Closing the
    * connection closes the child's stdin, waits up to `exitTimeout` for it to exit, then kills it.
    */
  def launch(
      command: Seq[String],
      workingDir: Option[Path] = None,
      exitTimeoutMillis: Long = 2000
  ): Connection = {
    val builder = ProcessBuilder(command*).redirectError(ProcessBuilder.Redirect.INHERIT).nn
    workingDir.foreach(dir => builder.directory(dir.toFile))
    val process = builder.start().nn
    Connection(
      process.getInputStream.nn,
      process.getOutputStream.nn,
      onClose = () => {
        try process.getOutputStream.nn.close()
        catch { case _: java.io.IOException => () }
        if !process.waitFor(exitTimeoutMillis, TimeUnit.MILLISECONDS) then {
          process.descendants().nn.forEach(_.destroyForcibly())
          process.destroyForcibly()
          process.waitFor(exitTimeoutMillis, TimeUnit.MILLISECONDS)
        }
      }
    )
  }
}
