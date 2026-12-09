package opcore

trait Versioned[T] {
  def id(t: T): String
  def version(t: T): Long
}

trait ChangeDetector[T] {
  def changed(before: T, after: T): Boolean
}
object ChangeDetector {
  def by[T, B](business: T => B): ChangeDetector[T] = (before: T, after: T) => business(before) != business(after)
}

trait Terminal[T] {
  def markTerminal(last: T, at: Long): T
  def isTerminal(t: T): Boolean
}

sealed trait KeyState[+T]
object KeyState {
  final case class Live[T](entity: T, seenAt: Long) extends KeyState[T]
  final case class Tombstoned[T](entity: T, seenAt: Long, deletedAt: Long) extends KeyState[T]
}

sealed trait Write[+T]
object Write {
  case object Keep extends Write[Nothing]
  final case class Put[T](state: KeyState[T]) extends Write[T]
  case object Clear extends Write[Nothing]
}

sealed trait Outcome
object Outcome {
  case object New extends Outcome
  case object Resurrected extends Outcome
  case object Changed extends Outcome
  case object Unchanged extends Outcome
  case object Absorbed extends Outcome
  case object Swept extends Outcome
  case object Purged extends Outcome
  case object Idle extends Outcome
}

final case class Step[+T](write: Write[T], emitted: Option[T], timer: Option[Long], outcome: Outcome)

sealed trait Violation
object Violation {
  final case class VersionNotFromAsOf(id: String, version: Long, asOf: Long) extends Violation
  final case class BadTerminal(key: String, releasing: Long, got: String) extends Violation
}

final case class EntityVersion[T](entity: Option[T], asOfEpochMillis: Long, deletedAsOfEpochMillis: Long)

object KeyStateWire {
  def toWire[T](s: KeyState[T]): EntityVersion[T] = s match {
    case KeyState.Live(e, seen)          => EntityVersion(Some(e), seen, 0L)
    case KeyState.Tombstoned(e, seen, d) => EntityVersion(Some(e), seen, d)
  }
  def fromWire[T](w: EntityVersion[T]): Option[KeyState[T]] =
    w.entity.map { e =>
      if (w.deletedAsOfEpochMillis == 0L) KeyState.Live(e, w.asOfEpochMillis)
      else KeyState.Tombstoned(e, w.asOfEpochMillis, w.deletedAsOfEpochMillis)
    }
}

object SnapshotDelta {
  val SweepOffset = 2L

  def onRow[T](state: Option[KeyState[T]], row: T, asOf: Long)(
      implicit V: Versioned[T], C: ChangeDetector[T]): Either[Violation, Step[T]] =
    if (V.version(row) != asOf) Left(Violation.VersionNotFromAsOf(V.id(row), V.version(row), asOf))
    else Right(state match {
      case Some(s) if absorbs(s, asOf)       => Step(Write.Keep, None, None, Outcome.Absorbed)
      case None                              => accept(row, asOf, emit = true, Outcome.New)
      case Some(_: KeyState.Tombstoned[T])   => accept(row, asOf, emit = true, Outcome.Resurrected)
      case Some(KeyState.Live(before, _))    =>
        if (C.changed(before, row)) accept(row, asOf, emit = true, Outcome.Changed)
        else accept(row, asOf, emit = false, Outcome.Unchanged)
    })

  def onRelease[T](state: Option[KeyState[T]], key: String, releasing: Long)(
      implicit V: Versioned[T], M: Terminal[T]): Either[Violation, Step[T]] =
    state match {
      case Some(KeyState.Tombstoned(_, _, deletedAt)) if deletedAt < releasing =>
        Right(Step(Write.Clear, None, None, Outcome.Purged))
      case Some(KeyState.Live(entity, seenAt)) if seenAt < releasing =>
        val marked = M.markTerminal(entity, releasing)
        if (V.id(marked) != key || V.version(marked) != releasing || !M.isTerminal(marked))
          Left(Violation.BadTerminal(key, releasing, s"id=${V.id(marked)} version=${V.version(marked)} terminal=${M.isTerminal(marked)}"))
        else
          Right(Step(Write.Put(KeyState.Tombstoned(entity, seenAt, releasing)), Some(marked), Some(releasing + SweepOffset), Outcome.Swept))
      case _ =>
        Right(Step(Write.Keep, None, None, Outcome.Idle))
    }

  private def absorbs[T](s: KeyState[T], asOf: Long): Boolean = s match {
    case KeyState.Live(_, seen)                 => asOf <= seen
    case KeyState.Tombstoned(_, seen, deletedAt) => asOf <= math.max(seen, deletedAt)
  }

  private def accept[T](row: T, asOf: Long, emit: Boolean, outcome: Outcome): Step[T] =
    Step(Write.Put(KeyState.Live(row, asOf)), if (emit) Some(row) else None, Some(asOf + SweepOffset), outcome)
}
