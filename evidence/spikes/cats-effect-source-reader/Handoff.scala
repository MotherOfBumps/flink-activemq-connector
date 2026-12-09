package spike

import java.util.concurrent.{ArrayBlockingQueue, CompletableFuture}

final class Handoff[A <: AnyRef](capacity: Int) {
  private val queue = new ArrayBlockingQueue[A](capacity)
  private val lock = new Object
  private var available: CompletableFuture[Void] = CompletableFuture.completedFuture(null)

  def put(a: A): Unit = {
    queue.put(a)
    signal()
  }

  def offer(a: A): Boolean = {
    val ok = queue.offer(a)
    if (ok) signal()
    ok
  }

  def poll(): A = queue.poll()

  def isEmpty: Boolean = queue.isEmpty

  def size: Int = queue.size

  def signal(): Unit = lock.synchronized {
    if (!available.isDone) available.complete(null)
  }

  def availability(): CompletableFuture[Void] = lock.synchronized {
    if (!queue.isEmpty) CompletableFuture.completedFuture(null)
    else {
      if (available.isDone) available = new CompletableFuture[Void]()
      available
    }
  }
}
