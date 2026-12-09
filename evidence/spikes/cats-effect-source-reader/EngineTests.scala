package spike

import cats.effect.std.{Queue, Supervisor}
import cats.effect.testkit.TestControl
import cats.effect.unsafe.implicits.global
import cats.effect.{IO, Ref}
import cats.syntax.all._

import scala.concurrent.duration._

object EngineTests {

  final class PureFake(latency: FiniteDuration, lostAttempts: Map[String, Int], calls: Ref[IO, Map[String, Int]]) extends ReferenceQuery[IO] {
    def query(key: String): IO[RefRow] =
      calls.modify(m => (m.updated(key, m.getOrElse(key, 0) + 1), m.getOrElse(key, 0))).flatMap { n =>
        if (n < lostAttempts.getOrElse(key, 0)) IO.never else IO.sleep(latency).as(RefRow(key, 1L, "p"))
      }
  }

  final case class Outcome(onboarded: Int, attempts: Long, handedOff: Int, elapsed: FiniteDuration)

  private def waitUntil(cond: IO[Boolean]): IO[Unit] =
    cond.flatMap(ok => if (ok) IO.unit else IO.sleep(1.milli) >> waitUntil(cond))

  def scenario(keys: List[String], restored: Set[String], settings: EngineSettings, latency: FiniteDuration,
               lost: Map[String, Int]): IO[Outcome] =
    for {
      calls    <- Ref.of[IO, Map[String, Int]](Map.empty)
      handed   <- Ref.of[IO, Int](0)
      engine   <- Engine.create[IO](settings, new PureFake(latency, lost, calls), _ => handed.update(_ + 1), restored)
      interest <- Queue.unbounded[IO, String]
      t0       <- IO.monotonic
      outcome  <- Supervisor[IO](await = false).use { supervisor =>
                    engine.run(interest, supervisor).background.use { _ =>
                      keys.traverse_(interest.offer) >>
                        waitUntil(engine.onboarded.get.map(_.size >= keys.size)) >>
                        (engine.onboarded.get, engine.attempts.get, handed.get, IO.monotonic).mapN { (o, a, h, t) =>
                          Outcome(o.size, a, h, t - t0)
                        }
                    }
                  }
    } yield outcome

  private def check(name: String, o: Outcome, ok: Outcome => Boolean): Boolean = {
    val pass = ok(o)
    println(f"  ${if (pass) "PASS" else "FAIL"} $name%-58s onboarded ${o.onboarded}%d, attempts ${o.attempts}%d, handed off ${o.handedOff}%d, virtual ${o.elapsed.toMillis}%d ms")
    pass
  }

  def main(args: Array[String]): Unit = {
    val keys300 = (1 to 300).map(Keys.name).toList
    val settings = EngineSettings(permits = 8, deadline = 400.millis, retryBase = 200.millis, retryCap = 2.seconds)
    val started = System.nanoTime()
    val results = List(
      check("300 keys, 8 permits, 150 ms each: deadline inside the permit",
        TestControl.executeEmbed(scenario(keys300, Set.empty, settings, 150.millis, Map.empty)).unsafeRunSync(),
        o => o.onboarded == 300 && o.attempts == 300 && o.elapsed >= 5700.millis && o.elapsed <= 5701.millis),
      check("a key whose first 2 acks are lost: deadline, backoff, retry",
        TestControl.executeEmbed(scenario(List(Keys.name(1)), Set.empty, settings, 150.millis, Map(Keys.name(1) -> 2))).unsafeRunSync(),
        o => o.onboarded == 1 && o.attempts == 3 && o.elapsed >= 1550.millis && o.elapsed <= 1551.millis),
      check("100 of 300 keys restored as onboarded: only 200 queried",
        TestControl.executeEmbed(scenario(keys300, keys300.take(100).toSet, settings, 150.millis, Map.empty)).unsafeRunSync(),
        o => o.onboarded == 300 && o.attempts == 200 && o.handedOff == 200)
    )
    println(f"  ${results.count(identity)}%d of ${results.size}%d passed in ${(System.nanoTime() - started) / 1000000}%d ms of real time")
  }
}
