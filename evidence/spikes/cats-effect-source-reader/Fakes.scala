package spike

import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger, AtomicLong}
import java.util.concurrent.locks.ReentrantLock
import java.util.concurrent.{ConcurrentHashMap, Executors, TimeUnit, TimeoutException}

final class FakeAckClient(cfg: SpikeConfig, threadPrefix: String) {
  private val acker = Executors.newScheduledThreadPool(2, Threads.named(threadPrefix + "-acker"))
  private val attempts = new ConcurrentHashMap[String, AtomicInteger]()
  val issued = new AtomicLong()
  val interrupted = new AtomicLong()
  val clientTimeouts = new AtomicLong()
  val ackedNanos = new AtomicLong()
  val acked = new AtomicLong()

  def issue(key: String): RefRow = {
    issued.incrementAndGet()
    val attempt = attempts.computeIfAbsent(key, _ => new AtomicInteger()).getAndIncrement()
    val lost = cfg.lostAckEvery > 0 && Keys.index(key) % cfg.lostAckEvery == 0 && attempt < cfg.lostAckAttempts
    val lock = new ReentrantLock()
    val acked = lock.newCondition()
    val done = new AtomicBoolean(false)
    if (!lost) {
      acker.schedule((() => {
        lock.lock()
        try { done.set(true); acked.signalAll() } finally lock.unlock()
      }): Runnable, cfg.latencyMillis, TimeUnit.MILLISECONDS)
    }
    val started = System.nanoTime()
    val deadline = started + TimeUnit.MILLISECONDS.toNanos(cfg.clientTimeoutMillis)
    lock.lock()
    try {
      while (!done.get()) {
        if (System.nanoTime() > deadline) {
          clientTimeouts.incrementAndGet()
          throw new TimeoutException(s"client command timeout for $key")
        }
        try acked.await(1, TimeUnit.SECONDS)
        catch {
          case e: InterruptedException =>
            interrupted.incrementAndGet()
            throw e
        }
      }
    } finally lock.unlock()
    ackedNanos.addAndGet(System.nanoTime() - started)
    this.acked.incrementAndGet()
    RefRow(key, 1L, s"payload-$key")
  }

  def close(): Unit = acker.shutdownNow()
}

object FakeInterestFeed {
  def start(cfg: SpikeConfig, threadName: String, onKey: String => Unit): Thread = {
    val t = new Thread((() => {
      try {
        var i = 1
        while (i <= cfg.keys && !Thread.currentThread().isInterrupted) {
          try onKey(Keys.name(i))
          catch { case _: IllegalStateException => Thread.currentThread().interrupt() }
          if (i % 500 == 0) Thread.sleep(1)
          i += 1
        }
      } catch { case _: InterruptedException => () }
    }): Runnable, threadName)
    t.setDaemon(true)
    t.start()
    t
  }
}
