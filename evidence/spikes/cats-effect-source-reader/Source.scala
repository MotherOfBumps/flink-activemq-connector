package spike

import cats.effect.std.{Dispatcher, Queue, Supervisor}
import cats.effect.unsafe.IORuntime
import cats.effect.{IO, Resource}
import org.apache.flink.api.connector.source._
import org.apache.flink.core.io.{InputStatus, SimpleVersionedSerializer}
import org.apache.flink.core.memory.{DataInputDeserializer, DataOutputSerializer}

import java.util.concurrent.CompletableFuture
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger}
import scala.concurrent.duration._
import scala.jdk.CollectionConverters._

final case class BootstrapSplit(onboarded: Set[String]) extends SourceSplit {
  override def splitId(): String = "bootstrap"
}

object SplitSerializer extends SimpleVersionedSerializer[BootstrapSplit] {
  override def getVersion: Int = 1
  override def serialize(split: BootstrapSplit): Array[Byte] = {
    val out = new DataOutputSerializer(64 + split.onboarded.size * 12)
    out.writeInt(split.onboarded.size)
    split.onboarded.foreach(out.writeUTF)
    out.getCopyOfBuffer
  }
  override def deserialize(version: Int, bytes: Array[Byte]): BootstrapSplit = {
    val in = new DataInputDeserializer(bytes)
    val n = in.readInt()
    BootstrapSplit((0 until n).map(_ => in.readUTF()).toSet)
  }
}

object SplitListSerializer extends SimpleVersionedSerializer[java.util.List[BootstrapSplit]] {
  override def getVersion: Int = 1
  override def serialize(splits: java.util.List[BootstrapSplit]): Array[Byte] = {
    val out = new DataOutputSerializer(256)
    out.writeInt(splits.size)
    splits.asScala.foreach { s =>
      val bytes = SplitSerializer.serialize(s)
      out.writeInt(bytes.length)
      out.write(bytes)
    }
    out.getCopyOfBuffer
  }
  override def deserialize(version: Int, bytes: Array[Byte]): java.util.List[BootstrapSplit] = {
    val in = new DataInputDeserializer(bytes)
    (0 until in.readInt()).map { _ =>
      val b = new Array[Byte](in.readInt())
      in.readFully(b)
      SplitSerializer.deserialize(1, b)
    }.toList.asJava
  }
}

final class SingleSplitEnumerator(context: SplitEnumeratorContext[BootstrapSplit], initial: List[BootstrapSplit])
    extends SplitEnumerator[BootstrapSplit, java.util.List[BootstrapSplit]] {
  private var pending: List[BootstrapSplit] = initial
  override def start(): Unit = ()
  override def handleSplitRequest(subtaskId: Int, requesterHostname: String): Unit = ()
  override def addSplitsBack(splits: java.util.List[BootstrapSplit], subtaskId: Int): Unit =
    pending = pending ++ splits.asScala
  override def addReader(subtaskId: Int): Unit = {
    pending.foreach(s => context.assignSplit(s, subtaskId))
    pending = Nil
    context.signalNoMoreSplits(subtaskId)
  }
  override def snapshotState(checkpointId: Long): java.util.List[BootstrapSplit] = pending.asJava
  override def close(): Unit = ()
}

final class CeBootstrapSource(cfg: SpikeConfig) extends Source[RefRow, BootstrapSplit, java.util.List[BootstrapSplit]] {
  override def getBoundedness: Boundedness = if (cfg.bounded) Boundedness.BOUNDED else Boundedness.CONTINUOUS_UNBOUNDED
  override def createEnumerator(context: SplitEnumeratorContext[BootstrapSplit]): SplitEnumerator[BootstrapSplit, java.util.List[BootstrapSplit]] =
    new SingleSplitEnumerator(context, List(BootstrapSplit(Set.empty)))
  override def restoreEnumerator(context: SplitEnumeratorContext[BootstrapSplit], checkpoint: java.util.List[BootstrapSplit]): SplitEnumerator[BootstrapSplit, java.util.List[BootstrapSplit]] =
    new SingleSplitEnumerator(context, checkpoint.asScala.toList)
  override def getSplitSerializer: SimpleVersionedSerializer[BootstrapSplit] = SplitSerializer
  override def getEnumeratorCheckpointSerializer: SimpleVersionedSerializer[java.util.List[BootstrapSplit]] = SplitListSerializer
  override def createReader(context: SourceReaderContext): SourceReader[RefRow, BootstrapSplit] = new CeBootstrapReader(cfg)
}

final class ReaderStats(val id: Int) {
  @volatile var threadsAliveAtStart = 0
  @volatile var restoredOnboarded = 0
  @volatile var emitted = 0L
  @volatile var snapshots = 0
  @volatile var lastSnapshotSize = 0
  @volatile var maxPollMicros = 0L
  @volatile var maxCollectMicros = 0L
  @volatile var maxOwnMicros = 0L
  @volatile var firstEmitNanos = 0L
  @volatile var lastEmitNanos = 0L
  @volatile var maxSnapshotMicros = 0L
  @volatile var closeMillis = 0L
  @volatile var closeTimedOut = false
  @volatile var attempts = 0L
  @volatile var callsDuringClose = 0L
  @volatile var issued = 0L
  @volatile var interrupted = 0L
  @volatile var clientTimeouts = 0L
  @volatile var threadsAliveAfterClose = 0
}

object ReaderLog {
  private val counter = new AtomicInteger()
  val readers = new java.util.concurrent.ConcurrentLinkedQueue[ReaderStats]()
  val failureInjected = new AtomicBoolean(false)
  def register(): ReaderStats = { val s = new ReaderStats(counter.incrementAndGet()); readers.add(s); s }
  def reset(): Unit = { readers.clear(); failureInjected.set(false) }
}

object Runtimes {
  def create(prefix: String): IORuntime = {
    val (compute, computeDown) = IORuntime.createWorkStealingComputeThreadPool(
      2, s"$prefix-compute", s"$prefix-blocker", 10.seconds, (t: Throwable) => t.printStackTrace())
    val (blocking, blockingDown) = IORuntime.createDefaultBlockingExecutionContext(s"$prefix-blocking")
    val (scheduler, schedulerDown) = IORuntime.createDefaultScheduler(s"$prefix-scheduler")
    IORuntime.builder()
      .setCompute(compute, computeDown)
      .setBlocking(blocking, blockingDown)
      .setScheduler(scheduler, schedulerDown)
      .build()
  }
}

final class CeBootstrapReader(cfg: SpikeConfig) extends SourceReader[RefRow, BootstrapSplit] {

  private final case class Running(engine: Engine[IO], dispatcher: Dispatcher[IO], release: IO[Unit], client: FakeAckClient, feed: Thread)

  private val stats = ReaderLog.register()
  private val prefix = s"bootstrap-ce-${stats.id}"
  private val handoff = new Handoff[RefRow](cfg.handoffCapacity)
  private val emitted = new java.util.HashSet[String]()
  private var restored: Set[String] = Set.empty
  private var splitArrived = false
  private var noMoreSplits = false
  @volatile private var engineDone = false
  @volatile private var failArmed = false
  private var runtime: IORuntime = _
  private var running: Option[Running] = None

  override def start(): Unit = {
    stats.threadsAliveAtStart = Threads.count("bootstrap-ce-")
    runtime = Runtimes.create(prefix)
    if (splitArrived) launch()
  }

  override def addSplits(splits: java.util.List[BootstrapSplit]): Unit = {
    splits.asScala.foreach(s => restored = restored ++ s.onboarded)
    splitArrived = true
    stats.restoredOnboarded = restored.size
    if (runtime != null && running.isEmpty) launch()
  }

  override def notifyNoMoreSplits(): Unit = {
    noMoreSplits = true
    handoff.signal()
  }

  private def launch(): Unit = {
    val client = new FakeAckClient(cfg, s"fake-amps-${stats.id}")
    val query: ReferenceQuery[IO] =
      if (cfg.interruptible) (key: String) => IO.interruptible(client.issue(key))
      else (key: String) => IO.blocking(client.issue(key))
    val handOff: RefRow => IO[Unit] =
      row => IO(handoff.offer(row)).flatMap(accepted => if (accepted) IO.unit else IO.interruptible(handoff.put(row)))
    val settings = EngineSettings(cfg.permits, cfg.deadlineMillis.millis, cfg.retryBaseMillis.millis, cfg.retryCapMillis.millis)

    def watchCompletion(engine: Engine[IO]): IO[Unit] =
      engine.onboarded.get.flatMap { done =>
        if (done.size >= cfg.keys) IO { engineDone = true; handoff.signal() }
        else IO.sleep(20.millis) >> watchCompletion(engine)
      }

    val program = for {
      dispatcher <- Dispatcher.parallel[IO](await = false)
      supervisor <- Supervisor[IO](await = false)
      interest   <- Resource.eval(Queue.unbounded[IO, String])
      engine     <- Resource.eval(Engine.create[IO](settings, query, handOff, restored))
      _          <- engine.run(interest, supervisor).background
      _          <- (if (cfg.bounded) watchCompletion(engine) else IO.never[Unit]).background
    } yield (engine, dispatcher, interest)

    val ((engine, dispatcher, interest), release) = program.allocated.unsafeRunSync()(runtime)
    val feed = FakeInterestFeed.start(cfg, s"fake-amps-${stats.id}-receive", key => dispatcher.unsafeRunAndForget(interest.offer(key)))
    running = Some(Running(engine, dispatcher, release, client, feed))
  }

  override def pollNext(output: ReaderOutput[RefRow]): InputStatus = {
    if (failArmed && ReaderLog.failureInjected.compareAndSet(false, true))
      throw new RuntimeException(s"injected failure after checkpoint ${cfg.failAfterCheckpoint}")
    val t0 = System.nanoTime()
    var collectNanos = 0L
    val row = handoff.poll()
    val status =
      if (row != null) {
        val c0 = System.nanoTime()
        output.collect(row)
        collectNanos = System.nanoTime() - c0
        stats.maxCollectMicros = math.max(stats.maxCollectMicros, collectNanos / 1000)
        emitted.add(row.key)
        stats.emitted += 1
        if (stats.firstEmitNanos == 0L) stats.firstEmitNanos = System.nanoTime()
        stats.lastEmitNanos = System.nanoTime()
        InputStatus.MORE_AVAILABLE
      } else if (noMoreSplits && engineDone && handoff.isEmpty) InputStatus.END_OF_INPUT
      else InputStatus.NOTHING_AVAILABLE
    val total = System.nanoTime() - t0
    stats.maxPollMicros = math.max(stats.maxPollMicros, total / 1000)
    stats.maxOwnMicros = math.max(stats.maxOwnMicros, (total - collectNanos) / 1000)
    status
  }

  override def isAvailable: CompletableFuture[Void] = handoff.availability()

  override def snapshotState(checkpointId: Long): java.util.List[BootstrapSplit] = {
    if (!splitArrived) return java.util.Collections.emptyList()
    val t0 = System.nanoTime()
    val onboarded: Set[String] = running match {
      case Some(r) if cfg.snapshotFromEngine => r.dispatcher.unsafeRunSync(r.engine.onboarded.get)
      case _                                  => restored ++ emitted.asScala
    }
    stats.snapshots += 1
    stats.lastSnapshotSize = onboarded.size
    stats.maxSnapshotMicros = math.max(stats.maxSnapshotMicros, (System.nanoTime() - t0) / 1000)
    java.util.Collections.singletonList(BootstrapSplit(onboarded))
  }

  override def notifyCheckpointComplete(checkpointId: Long): Unit =
    if (cfg.failAfterCheckpoint > 0 && checkpointId >= cfg.failAfterCheckpoint && !ReaderLog.failureInjected.get) failArmed = true

  override def close(): Unit = {
    val t0 = System.nanoTime()
    running.foreach { r =>
      r.feed.interrupt()
      val callsBeforeClose = r.client.issued.get
      stats.closeTimedOut = r.release.unsafeRunTimed(60.seconds)(runtime).isEmpty
      stats.attempts = r.engine.attempts.get.unsafeRunSync()(runtime)
      stats.callsDuringClose = r.client.issued.get - callsBeforeClose
      r.client.close()
      stats.issued = r.client.issued.get
      stats.interrupted = r.client.interrupted.get
      stats.clientTimeouts = r.client.clientTimeouts.get
    }
    if (runtime != null) runtime.shutdown()
    stats.closeMillis = (System.nanoTime() - t0) / 1000000
    Thread.sleep(300)
    stats.threadsAliveAfterClose = Threads.count(prefix)
  }
}
