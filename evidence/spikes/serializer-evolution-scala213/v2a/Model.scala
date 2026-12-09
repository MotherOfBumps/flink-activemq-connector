package proto.model

import org.apache.flink.api.common.typeinfo.TypeInformation
import org.apache.flinkx.api.semiauto._
import scala.reflect.runtime.universe.TypeTag

final case class EntityId(value: String) extends AnyVal
object EntityId {
  implicit val typeInfo: TypeInformation[EntityId] = deriveTypeInformation
}

sealed trait Ref extends Product with Serializable
object Ref {
  final case class Instrument(id: String, ccy: String) extends Ref
  final case class Counterparty(id: String, name: String) extends Ref
  final case class Analytics(id: String, value: Double) extends Ref
  implicit val typeInfo: TypeInformation[Ref] = deriveTypeInformation
}

final case class Position(id: EntityId, version: Long, qty: Long, note: String = "none")
object Position {
  implicit val typeInfo: TypeInformation[Position] = deriveTypeInformation
}

final case class EntityVersion[T](entity: Option[T], asOf: Long, deletedAsOf: Long)
object EntityVersion {
  implicit def typeInfo[T: TypeInformation: TypeTag]: TypeInformation[EntityVersion[T]] = deriveTypeInformation
}
