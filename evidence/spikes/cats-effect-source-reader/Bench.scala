package spike

import cats.effect.std.{Queue, Supervisor}
import cats.effect.{IO, Ref}
import cats.syntax.all._

import scala.concurrent.duration._

object Bench {
  private def waitUntil(cond: IO[Boolean]): IO[Unit] =
    cond.flatMap(ok => if (ok) IO.unit else IO.sleep(5.millis) >> waitUntil(cond))

  private def once(label: String, interruptibleQuery: Boolean, fastPathHandOff: Boolean, computeThreads: Int): Unit = {
    val cfg = Spike.base.copy(keys = 20000)
    val runtime = {
      val (compute, computeDown) = cats.effect.unsafe.IORuntime.createWorkStealingComputeThreadPool(
        computeThreads, "bench-compute", "bench-blocker", 10.seconds, (t: Throwable) => t.printStackTrace())
      val (blocking, blockingDown) = cats.effect.unsafe.IORuntime.createDefaultBlockingExecutionContext("bench-blocking")
      val (scheduler, schedulerDown) = cats.effect.unsafe.IORuntime.createDefaultScheduler("bench-scheduler")
      cats.effect.unsafe.IORuntime.builder().setCompute(compute, computeDown).setBlocking(blocking, blockingDown)
        .setScheduler(scheduler, schedulerDown).build()
    }
    val client = new FakeAckClient(cfg, "bench-amps")
    val handoff = new Handoff[RefRow](256)
    val drainer = new Thread(() => { while (!Thread.currentThread().isInterrupted) { if (handoff.poll() == null) Thread.onSpinWait() } })
    drainer.setDaemon(true); drainer.start()
    val query: ReferenceQuery[IO] =
      if (interruptibleQuery) (k: String) => IO.interruptible(client.issue(k)) else (k: String) => IO.blocking(client.issue(k))
    val handOff: RefRow => IO[Unit] =
      if (fastPathHandOff) row => IO(handoff.offer(row)).flatMap(ok => if (ok) IO.unit else IO.interruptible(handoff.put(row)))
      else row => IO.interruptible(handoff.put(row))
    val settings = EngineSettings(cfg.permits, cfg.deadlineMillis.millis, cfg.retryBaseMillis.millis, cfg.retryCapMillis.millis)
    val program = for {
      engine   <- Engine.create[IO](settings, query, handOff, Set.empty)
      interest <- Queue.unbounded[IO, String]
      t0       <- IO.monotonic
      _        <- Supervisor[IO](await = false).use { sup =>
                    engine.run(interest, sup).background.use { _ =>
                      (1 to cfg.keys).toList.traverse_(i => interest.offer(Keys.name(i))) >> waitUntil(engine.onboarded.get.map(_.size >= cfg.keys))
                    }
                  }.timeout(3.minutes)
      t1       <- IO.monotonic
    } yield t1 - t0
    val elapsed = program.unsafeRunSync()(runtime)
    val meanCall = client.ackedNanos.get / math.max(1, client.acked.get) / 1e6
    println(f"  $label%-58s ${cfg.keys / (elapsed.toMillis / 1000.0)}%6.0f keys/s; mean client call $meanCall%.2f ms")
    drainer.interrupt(); client.close(); runtime.shutdown()
  }

  def main(args: Array[String]): Unit = {
    println("20,000 keys, 8 permits, fake ack after 3 ms; theoretical ceiling 8 / 3 ms = 2,667 keys/s")
    once("interruptible query, interruptible hand-off, 2 compute", interruptibleQuery = true, fastPathHandOff = false, computeThreads = 2)
    once("interruptible query, fast-path hand-off, 2 compute", interruptibleQuery = true, fastPathHandOff = true, computeThreads = 2)
    once("blocking query, fast-path hand-off, 2 compute", interruptibleQuery = false, fastPathHandOff = true, computeThreads = 2)
    once("interruptible query, fast-path hand-off, 4 compute", interruptibleQuery = true, fastPathHandOff = true, computeThreads = 4)
    System.exit(0)
  }
}
