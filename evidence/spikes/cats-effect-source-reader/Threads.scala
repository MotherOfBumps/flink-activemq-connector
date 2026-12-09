package spike

import java.util.concurrent.ThreadFactory
import java.util.concurrent.atomic.AtomicInteger
import scala.jdk.CollectionConverters._

object Threads {
  def named(prefix: String): ThreadFactory = {
    val n = new AtomicInteger()
    (r: Runnable) => {
      val t = new Thread(r, s"$prefix-${n.incrementAndGet()}")
      t.setDaemon(true)
      t
    }
  }

  def count(prefix: String): Int =
    Thread.getAllStackTraces.keySet.asScala.count(t => t.isAlive && t.getName.startsWith(prefix))

  def names(prefix: String): List[String] =
    Thread.getAllStackTraces.keySet.asScala.filter(t => t.isAlive && t.getName.startsWith(prefix)).map(_.getName).toList.sorted
}
