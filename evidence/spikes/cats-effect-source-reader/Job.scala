package spike

import org.apache.flink.api.common.eventtime.WatermarkStrategy
import org.apache.flink.api.common.functions.RichMapFunction
import org.apache.flink.configuration.Configuration
import org.apache.flink.streaming.api.functions.sink.v2.DiscardingSink
import org.apache.flinkx.api._

import java.util.concurrent.atomic.AtomicLong
import java.util.concurrent.locks.LockSupport
import java.util.concurrent.{ConcurrentHashMap, TimeUnit}
import scala.concurrent.duration._
import scala.jdk.CollectionConverters._

object Collected {
  val seen: java.util.Set[String] = ConcurrentHashMap.newKeySet[String]()
  val records = new AtomicLong()
  def reset(): Unit = { seen.clear(); records.set(0) }
}

final class Recording(slowMicros: Long) extends RichMapFunction[RefRow, RefRow] {
  override def map(r: RefRow): RefRow = {
    Collected.seen.add(r.key)
    Collected.records.incrementAndGet()
    if (slowMicros > 0) LockSupport.parkNanos(slowMicros * 1000L)
    r
  }
}

object Spike {
  val base = SpikeConfig(
    keys = 3000, latencyMillis = 3, lostAckEvery = 0, lostAckAttempts = 0, permits = 8,
    deadlineMillis = 400, retryBaseMillis = 100, retryCapMillis = 2000, handoffCapacity = 256,
    interruptible = true, snapshotFromEngine = false, bounded = true, failAfterCheckpoint = 0,
    slowMapMicros = 0, clientTimeoutMillis = 10000)

  private def environment(): StreamExecutionEnvironment = {
    val conf = Configuration.fromMap(java.util.Map.of(
      "pipeline.generic-types", "false",
      "restart-strategy.type", "fixed-delay",
      "restart-strategy.fixed-delay.attempts", "3",
      "restart-strategy.fixed-delay.delay", "200 ms",
      "execution.checkpointing.interval", "300 ms"))
    StreamExecutionEnvironment.createLocalEnvironment(1, conf)
  }

  def run(label: String, cfg: SpikeConfig, cancelAfter: Option[FiniteDuration] = None): Unit = {
    Collected.reset()
    ReaderLog.reset()
    val env = environment()
    env.fromSource(new CeBootstrapSource(cfg), WatermarkStrategy.noWatermarks[RefRow](), "bootstrap")
      .map(new Recording(cfg.slowMapMicros))
      .sinkTo(new DiscardingSink[RefRow]())
    val t0 = System.nanoTime()
    var cancelMillis = -1L
    cancelAfter match {
      case None => env.execute(label)
      case Some(after) =>
        val client = env.executeAsync(label)
        Thread.sleep(after.toMillis)
        val c0 = System.nanoTime()
        client.cancel().get(180, TimeUnit.SECONDS)
        scala.util.Try(client.getJobExecutionResult.get(180, TimeUnit.SECONDS))
        cancelMillis = (System.nanoTime() - c0) / 1000000
    }
    val seconds = (System.nanoTime() - t0) / 1e9
    Thread.sleep(500)
    val seen = Collected.seen.size
    println(s"== $label")
    println(f"  keys ${cfg.keys}%d, distinct keys reaching the sink $seen%d, missing ${cfg.keys - seen}%d, records ${Collected.records.get}%d, wall $seconds%.1f s" +
      (if (cancelAfter.isEmpty) f", ${seen / seconds}%.0f keys/s" else f", cancel took $cancelMillis%d ms"))
    ReaderLog.readers.asScala.foreach { r =>
      println(f"  reader ${r.id}%d: runtime threads alive at start ${r.threadsAliveAtStart}%d; restored ${r.restoredOnboarded}%d; emitted ${r.emitted}%d; " +
        f"attempts ${r.attempts}%d, client calls ${r.issued}%d (${r.callsDuringClose}%d started during close), interrupted ${r.interrupted}%d, client timeouts ${r.clientTimeouts}%d")
      println(f"            snapshots ${r.snapshots}%d (last ${r.lastSnapshotSize}%d keys); max poll ${r.maxPollMicros}%d us (reader's own share ${r.maxOwnMicros}%d us, chained downstream ${r.maxCollectMicros}%d us), " +
        f"max snapshot ${r.maxSnapshotMicros}%d us; close ${r.closeMillis}%d ms${if (r.closeTimedOut) " (release TIMED OUT)" else ""}; its threads left after close ${r.threadsAliveAfterClose}%d")
      if (r.emitted > 1) {
        val span = (r.lastEmitNanos - r.firstEmitNanos) / 1e9
        println(f"            emitting rate, first row to last: ${r.emitted / span}%.0f keys/s over $span%.1f s")
      }
    }
    println(s"  threads alive after the job: bootstrap-ce-* ${Threads.count("bootstrap-ce-")}, fake-amps-* ${Threads.count("fake-amps-")}" +
      (if (Threads.count("bootstrap-ce-") > 0) s" ${Threads.names("bootstrap-ce-").take(6).mkString(", ")}" else ""))
  }

  def main(args: Array[String]): Unit = {
    val which = args.headOption.getOrElse("all")
    if (which == "all" || which == "failover") {
      run("failover: checkpoint the keys already emitted (mailbox side)",
        base.copy(slowMapMicros = 2000, failAfterCheckpoint = 3))
      run("failover: checkpoint the engine's onboarded set (effect side)",
        base.copy(slowMapMicros = 2000, failAfterCheckpoint = 3, snapshotFromEngine = true))
    }
    if (which == "all" || which == "throughput")
      run("throughput: 20,000 keys, 8 in flight, 3 ms per query", base.copy(keys = 20000))
    val lost = base.copy(keys = 5000, lostAckEvery = 5, lostAckAttempts = Int.MaxValue, deadlineMillis = 500, bounded = false)
    if (which == "all" || which == "cancel" || which == "cancel-interruptible")
      run("lost acks then cancel: IO.interruptible", lost, Some(3.seconds))
    if (which == "all" || which == "cancel" || which == "cancel-blocking")
      run("lost acks then cancel: IO.blocking", lost.copy(interruptible = false), Some(3.seconds))
    System.exit(0)
  }
}
