package example

import org.apache.flink.api.common.eventtime.WatermarkStrategy
import org.apache.flink.api.common.functions.{OpenContext, RichMapFunction}
import org.apache.flink.api.common.state.{CheckpointListener, ValueState, ValueStateDescriptor}
import org.apache.flink.api.common.typeinfo.TypeInformation
import org.apache.flink.api.connector.source.util.ratelimit.RateLimiterStrategy
import org.apache.flink.configuration.Configuration
import org.apache.flink.connector.datagen.source.{DataGeneratorSource, GeneratorFunction}
import org.apache.flink.streaming.api.functions.KeyedProcessFunction
import org.apache.flink.streaming.api.functions.sink.v2.DiscardingSink
import org.apache.flink.util.Collector
import org.apache.flinkx.api._
import org.apache.flinkx.api.semiauto._

import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger}
import scala.reflect.runtime.universe.TypeTag

final case class EntityVersion[T](entity: Option[T], asOfEpochMillis: Long, deletedAsOfEpochMillis: Long)
object EntityVersion {
  implicit def typeInfo[T: TypeInformation: TypeTag]: TypeInformation[EntityVersion[T]] = deriveTypeInformation
}

final class LatestVersionFunction[T](versionOf: T => Long, stateInfo: TypeInformation[EntityVersion[T]])
    extends KeyedProcessFunction[String, T, T] {

  @transient private var current: ValueState[EntityVersion[T]] = _

  override def open(openContext: OpenContext): Unit = {
    current = getRuntimeContext.getState(new ValueStateDescriptor[EntityVersion[T]]("entity-version", stateInfo))
    ExampleState.opens.incrementAndGet()
    ExampleState.stateTypeInfo = stateInfo.toString
  }

  override def processElement(e: T, ctx: KeyedProcessFunction[String, T, T]#Context, out: Collector[T]): Unit = {
    val version = versionOf(e)
    if (Option(current.value()).forall(_.asOfEpochMillis < version)) {
      current.update(EntityVersion(Some(e), version, 0L))
      out.collect(e)
    }
  }
}

object Framework {
  def latestVersions[T: TypeInformation: TypeTag](in: DataStream[T], keyOf: T => String, versionOf: T => Long): DataStream[T] =
    in.keyBy(keyOf).process(new LatestVersionFunction[T](versionOf, implicitly[TypeInformation[EntityVersion[T]]]))
}

final case class Position(id: String, version: Long, quantity: Long)
object Position {
  implicit val typeInfo: TypeInformation[Position] = deriveTypeInformation
}

object ExampleState {
  val opens = new AtomicInteger()
  val armed = new AtomicBoolean(false)
  val failed = new AtomicBoolean(false)
  val lastVersion = new ConcurrentHashMap[String, java.lang.Long]()
  @volatile var stateTypeInfo: String = ""
}

final class FailOnceAfterCheckpoint extends RichMapFunction[Position, Position] with CheckpointListener {
  override def map(p: Position): Position = {
    if (ExampleState.armed.get() && ExampleState.failed.compareAndSet(false, true))
      throw new RuntimeException("injected failure, to force a restore from the last checkpoint")
    ExampleState.lastVersion.merge(p.id, java.lang.Long.valueOf(p.version),
      (a: java.lang.Long, b: java.lang.Long) => java.lang.Long.valueOf(math.max(a.longValue, b.longValue)))
    p
  }
  override def notifyCheckpointComplete(checkpointId: Long): Unit =
    if (checkpointId >= 2) ExampleState.armed.set(true)
}

object GenericStateExample {
  def main(args: Array[String]): Unit = {
    val conf = Configuration.fromMap(java.util.Map.of(
      "pipeline.generic-types", "false",
      "restart-strategy.type", "fixed-delay",
      "restart-strategy.fixed-delay.attempts", "3",
      "restart-strategy.fixed-delay.delay", "200 ms",
      "execution.checkpointing.interval", "200 ms"))
    val env = StreamExecutionEnvironment.createLocalEnvironment(1, conf)

    val generate: GeneratorFunction[java.lang.Long, Position] =
      (i: java.lang.Long) => Position(s"P${i % 20}", i.longValue, i.longValue * 10)
    val updates: DataStream[Position] = env.fromSource(
      new DataGeneratorSource[Position](generate, 2000L, RateLimiterStrategy.perSecond(400), Position.typeInfo),
      WatermarkStrategy.noWatermarks[Position](), "positions")

    Framework.latestVersions(updates, (p: Position) => p.id, (p: Position) => p.version)
      .map(new FailOnceAfterCheckpoint)
      .sinkTo(new DiscardingSink[Position]())

    env.execute("generic-state-example")

    val wrong = (0 until 20).filter(k => ExampleState.lastVersion.get(s"P$k") != java.lang.Long.valueOf(1980L + k))
    println(s"state type information: ${ExampleState.stateTypeInfo}")
    println(s"operator opened ${ExampleState.opens.get} times (1 = no restore); injected failure fired: ${ExampleState.failed.get}")
    println(s"keys with a wrong final version: ${if (wrong.isEmpty) "none" else wrong.mkString(", ")}")
  }
}
