package opcore

import org.apache.flink.api.common.functions.OpenContext
import org.apache.flink.api.common.state.{ValueState, ValueStateDescriptor}
import org.apache.flink.api.common.typeinfo.TypeInformation
import org.apache.flink.streaming.api.TimerService
import org.apache.flink.streaming.api.functions.KeyedProcessFunction
import org.apache.flink.util.Collector

final case class SnapshotRow[T](entity: T, asOf: Long)

final class SnapshotDeltaFunction[T](stateInfo: TypeInformation[EntityVersion[T]])(
    implicit V: Versioned[T], C: ChangeDetector[T], M: Terminal[T])
    extends KeyedProcessFunction[String, SnapshotRow[T], T] {

  @transient private var current: ValueState[EntityVersion[T]] = _

  override def open(openContext: OpenContext): Unit =
    current = getRuntimeContext.getState(new ValueStateDescriptor[EntityVersion[T]]("entity-version", stateInfo))

  override def processElement(row: SnapshotRow[T], ctx: KeyedProcessFunction[String, SnapshotRow[T], T]#Context,
                              out: Collector[T]): Unit =
    run(SnapshotDelta.onRow(load(), row.entity, row.asOf), ctx.timerService(), out)

  override def onTimer(timestamp: Long, ctx: KeyedProcessFunction[String, SnapshotRow[T], T]#OnTimerContext,
                       out: Collector[T]): Unit = {
    val watermark = ctx.timerService().currentWatermark()
    if (watermark != Long.MaxValue)
      run(SnapshotDelta.onRelease(load(), ctx.getCurrentKey, watermark - 1), ctx.timerService(), out)
  }

  private def load(): Option[KeyState[T]] = Option(current.value()).flatMap(KeyStateWire.fromWire)

  private def run(step: Either[Violation, Step[T]], timers: TimerService, out: Collector[T]): Unit = step match {
    case Left(violation) => throw new IllegalStateException(violation.toString)
    case Right(s) =>
      s.write match {
        case Write.Keep         => ()
        case Write.Put(state)   => current.update(KeyStateWire.toWire(state))
        case Write.Clear        => current.clear()
      }
      s.emitted.foreach(out.collect)
      s.timer.foreach(timers.registerEventTimeTimer)
  }
}
