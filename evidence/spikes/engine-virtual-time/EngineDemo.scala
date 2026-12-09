//> using scala 2.13.17
//> using dep org.typelevel::cats-effect:3.7.1
//> using dep org.typelevel::cats-effect-testkit:3.7.1

package demo

import cats.effect.std.Semaphore
import cats.effect.testkit.TestControl
import cats.effect.{IO, IOApp, Temporal}
import cats.effect.instances.spawn._
import cats.effect.syntax.all._
import cats.syntax.all._

import scala.concurrent.duration._

trait ReferenceQuery[F[_]] {
  def maxInFlight: Int
  def query(key: String): F[Unit]
}

final class SlowServer[F[_]: Temporal](latency: FiniteDuration, val maxInFlight: Int) extends ReferenceQuery[F] {
  def query(key: String): F[Unit] = Temporal[F].sleep(latency)
}

object Engine {
  def deadlineAroundThePermit[F[_]: Temporal](q: ReferenceQuery[F], deadline: FiniteDuration)(keys: List[String]): F[Int] =
    Semaphore[F](q.maxInFlight.toLong).flatMap { permits =>
      keys.parTraverse(k => permits.permit.use(_ => q.query(k)).timeout(deadline).attempt).map(_.count(_.isRight))
    }

  def deadlineInsideThePermit[F[_]: Temporal](q: ReferenceQuery[F], deadline: FiniteDuration)(keys: List[String]): F[Int] =
    Semaphore[F](q.maxInFlight.toLong).flatMap { permits =>
      keys.parTraverse(k => permits.permit.use(_ => q.query(k).timeout(deadline)).attempt).map(_.count(_.isRight))
    }
}

object EngineDemo extends IOApp.Simple {
  private val keys   = (1 to 300).map(i => s"K$i").toList
  private val server = new SlowServer[IO](150.millis, maxInFlight = 8)

  private def run(label: String, program: IO[Int]): IO[Unit] =
    for {
      started <- IO.realTime
      result  <- TestControl.executeEmbed(program.product(IO.monotonic))
      ended   <- IO.realTime
      _ <- IO.println(f"  $label%-28s ${result._1}%3d of ${keys.size} onboarded, virtual ${result._2.toMillis}%5d ms, real ${(ended - started).toMillis}%4d ms")
    } yield ()

  def run: IO[Unit] =
    IO.println("300 keys, 8 in flight, 150 ms per query, 400 ms deadline, on TestControl's virtual clock") >>
      run("deadline around the permit", Engine.deadlineAroundThePermit(server, 400.millis)(keys)) >>
      run("deadline inside the permit", Engine.deadlineInsideThePermit(server, 400.millis)(keys))
}
