package opcore

import org.scalacheck.Prop.forAll
import org.scalacheck.{Gen, Prop, Test}

final case class Pos(id: String, version: Long, terminal: Boolean, instrument: String)
object Pos {
  implicit val versioned: Versioned[Pos] = new Versioned[Pos] {
    def id(p: Pos): String = p.id
    def version(p: Pos): Long = p.version
  }
  implicit val changes: ChangeDetector[Pos] = ChangeDetector.by(_.instrument)
  implicit val terminal: Terminal[Pos] = new Terminal[Pos] {
    def markTerminal(last: Pos, at: Long): Pos = last.copy(version = at, terminal = true)
    def isTerminal(p: Pos): Boolean = p.terminal
  }
}

final case class Snapshot(asOf: Long, rows: Map[String, String])

object Sim {
  final case class World(states: Map[String, KeyState[Pos]], timers: Set[(String, Long)], watermark: Long, out: Vector[Pos])
  val empty: World = World(Map.empty, Set.empty, Long.MinValue, Vector.empty)

  def snapshot(w0: World, s: Snapshot, order: List[(String, String)]): World = {
    val fed = order.foldLeft(w0) { case (w, (id, instrument)) => row(w, id, Pos(id, s.asOf, terminal = false, instrument), s.asOf) }
    release(fed, s.asOf)
  }

  def row(w: World, key: String, entity: Pos, asOf: Long): World =
    SnapshotDelta.onRow(w.states.get(key), entity, asOf).fold(v => throw new AssertionError(v.toString), applyStep(w, key, _))

  def release(w: World, asOf: Long): World = {
    val watermark = asOf + 1
    if (watermark <= w.watermark) w
    else {
      def due(x: World) = x.timers.filter(_._2 <= watermark).toList.sortBy(_._2)
      var world = w.copy(watermark = watermark)
      var pending = due(world)
      while (pending.nonEmpty) {
        val (key, ts) = pending.head
        world = world.copy(timers = world.timers - ((key, ts)))
        world = SnapshotDelta.onRelease(world.states.get(key), key, watermark - 1)
          .fold(v => throw new AssertionError(v.toString), applyStep(world, key, _))
        pending = due(world)
      }
      world
    }
  }

  private def applyStep(w: World, key: String, s: Step[Pos]): World = {
    val states = s.write match {
      case Write.Keep     => w.states
      case Write.Put(k)   => w.states.updated(key, k)
      case Write.Clear    => w.states - key
    }
    w.copy(states = states, timers = s.timer.fold(w.timers)(t => w.timers + ((key, t))), out = w.out ++ s.emitted)
  }
}

object DeltaProps {
  private val ids = (0 until 8).map(i => s"E$i").toList
  private val instruments = List("I1", "I2", "I3")

  val genRows: Gen[Map[String, String]] =
    Gen.listOfN(ids.size, Gen.option(Gen.oneOf(instruments))).map(opts => ids.zip(opts).collect { case (id, Some(i)) => id -> i }.toMap)

  val genSnapshots: Gen[List[Snapshot]] = for {
    n    <- Gen.choose(1, 8)
    gaps <- Gen.listOfN(n, Gen.choose(1L, 5L))
    rows <- Gen.listOfN(n, genRows)
  } yield gaps.scanLeft(1000L)(_ + _).tail.zip(rows).map { case (asOf, r) => Snapshot(asOf, r) }

  private def runAll(snaps: List[Snapshot], shuffleSeed: Option[Long] = None): (Sim.World, List[Map[String, String]]) = {
    val rnd = shuffleSeed.map(new scala.util.Random(_))
    var view = Map.empty[String, String]
    var seen = 0
    val views = List.newBuilder[Map[String, String]]
    val world = snaps.foldLeft(Sim.empty) { (w, s) =>
      val order = rnd.fold(s.rows.toList.sortBy(_._1))(r => r.shuffle(s.rows.toList))
      val next = Sim.snapshot(w, s, order)
      next.out.drop(seen).foreach(p => if (p.terminal) view -= p.id else view += (p.id -> p.instrument))
      seen = next.out.size
      views += view
      next
    }
    (world, views.result())
  }

  val changeStreamRebuildsEverySnapshot: Prop = forAll(genSnapshots) { snaps =>
    runAll(snaps)._2 == snaps.map(_.rows)
  }

  val unchangedRowsEmitNothing: Prop = forAll(genRows, Gen.choose(1L, 5L)) { (rows, gap) =>
    val first = Snapshot(1000L, rows)
    val (w1, _) = runAll(List(first))
    val (w2, _) = runAll(List(first, Snapshot(1000L + gap, rows)))
    w2.out.size == w1.out.size
  }

  val rowOrderDoesNotMatter: Prop = forAll(genSnapshots, Gen.long) { (snaps, seed) =>
    val (a, _) = runAll(snaps)
    val (b, _) = runAll(snaps, Some(seed))
    def multiset(out: Vector[Pos]) = out.groupBy(identity).view.mapValues(_.size).toMap
    a.states == b.states && multiset(a.out) == multiset(b.out)
  }

  val replayingTheLatestSnapshotChangesNothing: Prop = forAll(genSnapshots) { snaps =>
    val (w, _) = runAll(snaps)
    val last = snaps.last
    val replayed = Sim.snapshot(w, last, last.rows.toList.sortBy(_._1))
    replayed.out == w.out && replayed.states == w.states
  }

  val replayingAnyEarlierSnapshotChangesNothing: Prop = forAll(genSnapshots, Gen.choose(0, 7)) { (snaps, k) =>
    val (w, _) = runAll(snaps)
    val old = snaps(k % snaps.size)
    val replayed = old.rows.toList.sortBy(_._1).foldLeft(w) { case (x, (id, i)) => Sim.row(x, id, Pos(id, old.asOf, terminal = false, i), old.asOf) }
    replayed.out == w.out
  }

  def changeDetectorIgnoresVersion(implicit C: ChangeDetector[Pos]): Prop =
    forAll(Gen.oneOf(ids), Gen.oneOf(instruments), Gen.choose(1L, 1000000L), Gen.choose(1L, 1000000L)) { (id, i, v1, v2) =>
      !C.changed(Pos(id, v1, terminal = false, i), Pos(id, v2, terminal = false, i))
    }

  val terminalMarkerLaw: Prop =
    forAll(Gen.oneOf(ids), Gen.oneOf(instruments), Gen.choose(1L, 1000000L), Gen.choose(1L, 1000000L)) { (id, i, v, at) =>
      val m = Pos.terminal.markTerminal(Pos(id, v, terminal = false, i), at)
      m.id == id && m.version == at && Pos.terminal.isTerminal(m)
    }

  val wireRoundTrip: Prop =
    forAll(Gen.oneOf(ids), Gen.oneOf(instruments), Gen.choose(1L, 1000000L), Gen.choose(0L, 1000000L)) { (id, i, seen, deleted) =>
      val e = Pos(id, seen, terminal = false, i)
      val s: KeyState[Pos] = if (deleted == 0L) KeyState.Live(e, seen) else KeyState.Tombstoned(e, seen, deleted)
      KeyStateWire.fromWire(KeyStateWire.toWire(s)).contains(s)
    }

  private def check(name: String, p: Prop): Unit = {
    val r = Test.check(Test.Parameters.default.withMinSuccessfulTests(1000).withWorkers(1), p)
    val verdict = if (r.passed) "PASS" else "FAIL"
    println(f"  $verdict $name%-62s ${r.succeeded}%d cases")
    r.status match {
      case Test.Failed(args, _)          => println(s"         counterexample: ${args.map(_.arg).mkString(", ")}")
      case Test.PropException(args, e, _) => println(s"         exception: $e on ${args.map(_.arg).mkString(", ")}")
      case _                              => ()
    }
  }

  def main(args: Array[String]): Unit = {
    println("The snapshot delta's behaviour, as properties of its pure core (1,000 generated cases each):")
    check("the change stream rebuilds every snapshot", changeStreamRebuildsEverySnapshot)
    check("unchanged rows emit nothing", unchangedRowsEmitNothing)
    check("row order within a snapshot does not matter", rowOrderDoesNotMatter)
    check("replaying the latest snapshot changes nothing", replayingTheLatestSnapshotChangesNothing)
    check("replaying ANY earlier snapshot straight into the delta changes nothing", replayingAnyEarlierSnapshotChangesNothing)
    println("Laws for the contracts the job supplies:")
    check("change detector ignores version()", changeDetectorIgnoresVersion(Pos.changes))
    check("terminal marker keeps the id, stamps the release, marks terminal", terminalMarkerLaw)
    check("state survives the wire form", wireRoundTrip)
    println("The same law against a detector that wrongly compares version() too:")
    check("change detector ignores version()", changeDetectorIgnoresVersion(ChangeDetector.by[Pos, (String, Long)](p => (p.instrument, p.version))))

    val state: Option[KeyState[Pos]] = Some(KeyState.Live(Pos("E1", 4L, terminal = false, "I1"), 4L))
    val row = Pos("E1", 5L, terminal = false, "I1")
    var sink = 0L
    def loop(n: Int): Unit = { var i = 0; while (i < n) { sink += SnapshotDelta.onRow(state, row, 5L).fold(_ => 0, _.outcome.hashCode); i += 1 } }
    loop(3000000)
    val t0 = System.nanoTime(); loop(10000000); val ns = (System.nanoTime() - t0) / 10000000.0
    println(f"Cost of the pure decision per row: $ns%.1f ns (10 million calls, after warm-up; checksum $sink%d)")
  }
}
