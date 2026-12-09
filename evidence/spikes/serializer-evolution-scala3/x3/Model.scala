package proto.model

import org.apache.flink.api.common.typeinfo.TypeInformation
import org.apache.flinkx.api.semiauto.*

final case class EntityId(value: String)
object EntityId:
  given TypeInformation[EntityId] = deriveTypeInformation

sealed trait Ref extends Product with Serializable
object Ref:
  final case class Instrument(id: String, ccy: String) extends Ref
  final case class Counterparty(id: String, name: String) extends Ref
  given TypeInformation[Ref] = deriveTypeInformation

final case class Position(id: EntityId, version: Long, qty: Long)
object Position:
  given TypeInformation[Position] = deriveTypeInformation

final case class EntityVersion[T](entity: Option[T], asOf: Long, deletedAsOf: Long)
object EntityVersion:
  given [T: TypeInformation]: TypeInformation[EntityVersion[T]] = deriveTypeInformation
