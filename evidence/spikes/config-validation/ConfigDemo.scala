//> using scala 2.13.17
//> using dep com.github.pureconfig::pureconfig-core:0.17.12
//> using dep com.github.pureconfig::pureconfig-generic:0.17.12
//> using dep org.typelevel::cats-core:2.13.0

package demo

import cats.data.{EitherNec, NonEmptyChain}
import cats.syntax.all._
import pureconfig._
import pureconfig.error.ConvertFailure
import pureconfig.generic.semiauto._

import scala.concurrent.duration._

final case class AmpsQueryConfig(topic: String, fallbackTopics: List[String], issuerThreads: Int)
final case class BootstrapConfig(maxInFlightQueries: Int, queryTimeout: FiniteDuration)
final case class PlaneConfig(refType: String, amps: AmpsQueryConfig, bootstrap: BootstrapConfig)
final case class JobConfig(planes: List[PlaneConfig])

object JobConfig {
  implicit val ampsReader: ConfigReader[AmpsQueryConfig] = deriveReader
  implicit val bootstrapReader: ConfigReader[BootstrapConfig] = deriveReader
  implicit val planeReader: ConfigReader[PlaneConfig] = deriveReader
  implicit val jobReader: ConfigReader[JobConfig] = deriveReader
}

final case class Invalid(path: String, reason: String)

object Validate {
  type V[A] = EitherNec[Invalid, A]

  def atLeast(path: String, min: Int, n: Int): V[Int] =
    if (n >= min) n.rightNec else Invalid(path, s"must be >= $min, got $n").leftNec

  def positive(path: String, d: FiniteDuration): V[FiniteDuration] =
    if (d > Duration.Zero) d.rightNec else Invalid(path, s"must be > 0, got $d").leftNec

  def distinct(path: String, xs: List[String]): V[List[String]] = {
    val dups = xs.diff(xs.distinct).distinct
    if (dups.isEmpty) xs.rightNec else Invalid(path, s"duplicates: ${dups.mkString(", ")}").leftNec
  }

  def amps(p: String, c: AmpsQueryConfig): V[AmpsQueryConfig] =
    (c.topic.rightNec[Invalid],
     distinct(s"$p.fallback-topics", c.topic :: c.fallbackTopics).map(_.tail),
     atLeast(s"$p.issuer-threads", 1, c.issuerThreads)).parMapN(AmpsQueryConfig)

  def bootstrap(p: String, c: BootstrapConfig): V[BootstrapConfig] =
    (atLeast(s"$p.max-in-flight-queries", 1, c.maxInFlightQueries),
     positive(s"$p.query-timeout", c.queryTimeout)).parMapN(BootstrapConfig)

  def plane(p: String, c: PlaneConfig): V[PlaneConfig] =
    (c.refType.rightNec[Invalid], amps(s"$p.amps", c.amps), bootstrap(s"$p.bootstrap", c.bootstrap)).parMapN(PlaneConfig)

  def job(c: JobConfig): V[JobConfig] =
    (c.planes.zipWithIndex.parTraverse { case (pl, i) => plane(s"planes[$i]", pl) },
     distinct("planes.ref-type", c.planes.map(_.refType))).parMapN((planes, _) => JobConfig(planes))
}

object ConfigDemo {
  def load(hocon: String): EitherNec[Invalid, JobConfig] =
    ConfigSource.string(hocon).load[JobConfig]
      .leftMap(fs => NonEmptyChain(fs.head, fs.tail: _*).map {
        case ConvertFailure(reason, _, path) => Invalid(path, reason.description)
        case other                           => Invalid("?", other.description)
      })
      .flatMap(c => Validate.job(c))

  def show(label: String, r: EitherNec[Invalid, JobConfig]): Unit = {
    println(s"== $label")
    r.fold(errs => errs.toList.foreach(e => println(s"  INVALID ${e.path}: ${e.reason}")),
           ok => println(s"  OK $ok"))
  }

  def main(args: Array[String]): Unit = {
    show("well-formed and valid", load(
      """planes = [ { ref-type = instrument
        |             amps { topic = refs, fallback-topics = [refs-archive], issuer-threads = 8 }
        |             bootstrap { max-in-flight-queries = 256, query-timeout = 30s } } ]""".stripMargin))
    show("structurally wrong: a missing field and a wrong type, reported together", load(
      """planes = [ { ref-type = instrument
        |             amps { topic = refs, issuer-threads = eight }
        |             bootstrap { max-in-flight-queries = 256, query-timeout = 30s } } ]""".stripMargin))
    show("well-formed but invalid: every rule reported in one pass", load(
      """planes = [ { ref-type = instrument
        |             amps { topic = refs, fallback-topics = [refs], issuer-threads = 0 }
        |             bootstrap { max-in-flight-queries = 0, query-timeout = 0s } },
        |           { ref-type = instrument
        |             amps { topic = refs2, fallback-topics = [], issuer-threads = 4 }
        |             bootstrap { max-in-flight-queries = 64, query-timeout = 10s } } ]""".stripMargin))
  }
}
