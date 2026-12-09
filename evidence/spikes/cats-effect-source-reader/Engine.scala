package spike

import cats.effect.{Ref, Temporal}
import cats.effect.std.{Queue, Semaphore, Supervisor}
import cats.effect.syntax.all._
import cats.syntax.all._

import scala.concurrent.duration._

trait ReferenceQuery[F[_]] {
  def query(key: String): F[RefRow]
}

final case class EngineSettings(permits: Int, deadline: FiniteDuration, retryBase: FiniteDuration, retryCap: FiniteDuration)

final class Engine[F[_]] private (
    settings: EngineSettings,
    query: ReferenceQuery[F],
    handOff: RefRow => F[Unit],
    permits: Semaphore[F],
    val onboarded: Ref[F, Set[String]],
    started: Ref[F, Set[String]],
    val attempts: Ref[F, Long])(implicit F: Temporal[F]) {

  def run(interest: Queue[F, String], supervisor: Supervisor[F]): F[Nothing] =
    interest.take.flatMap(admit(_, supervisor)).foreverM

  private def admit(key: String, supervisor: Supervisor[F]): F[Unit] =
    started.modify(s => if (s.contains(key)) (s, false) else (s + key, true)).flatMap { fresh =>
      if (fresh) supervisor.supervise(onboard(key)).void else F.unit
    }

  private def onboard(key: String): F[Unit] = {
    def attempt(n: Int): F[Unit] =
      permits.permit.use { _ =>
        attempts.update(_ + 1) >>
          query.query(key).timeout(settings.deadline).attempt.flatMap {
            case Right(row) => handOff(row).as(true)
            case Left(_)    => F.pure(false)
          }
      }.flatMap { ok =>
        if (ok) onboarded.update(_ + key) else F.sleep(backoff(n)) >> attempt(n + 1)
      }
    attempt(0)
  }

  private def backoff(n: Int): FiniteDuration =
    (settings.retryBase * (1L << math.min(n, 20))).min(settings.retryCap)
}

object Engine {
  def create[F[_]](settings: EngineSettings, query: ReferenceQuery[F], handOff: RefRow => F[Unit], restored: Set[String])(
      implicit F: Temporal[F]): F[Engine[F]] =
    for {
      permits   <- Semaphore[F](settings.permits.toLong)
      onboarded <- Ref.of[F, Set[String]](restored)
      started   <- Ref.of[F, Set[String]](restored)
      attempts  <- Ref.of[F, Long](0L)
    } yield new Engine[F](settings, query, handOff, permits, onboarded, started, attempts)
}
