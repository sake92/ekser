package ba.sake.ekser

/** Platform-specific concurrency. The JVM uses virtual threads. */
private[ekser] object Concurrency {

  /** Starts `body` on a new virtual thread. Virtual threads are daemon threads: they don't keep the process alive. */
  def spawn(name: String)(body: => Unit): Thread =
    Thread.ofVirtual().nn.name(name).nn.start(() => body).nn

  /** Starts `body` on a new platform thread that keeps the process alive, like a server's accept loop. */
  def spawnNonDaemon(name: String)(body: => Unit): Thread =
    Thread.ofPlatform().nn.name(name).nn.daemon(false).nn.start(() => body).nn

  /** Runs the tasks concurrently and returns their results in order. */
  def parallel[A](tasks: Seq[() => A]): Seq[A] =
    if tasks.sizeIs <= 1 then tasks.map(_())
    else {
      val results = new Array[Any](tasks.size)
      val failures = new Array[Throwable | Null](tasks.size)
      val threads = tasks.zipWithIndex.map { (task, i) =>
        spawn(s"ekser-batch-$i") {
          try results(i) = task()
          catch { case e: Throwable => failures(i) = e }
        }
      }
      threads.foreach(_.join())
      failures.collectFirst { case e: Throwable => e }.foreach(throw _)
      results.toSeq.asInstanceOf[Seq[A]]
    }
}
