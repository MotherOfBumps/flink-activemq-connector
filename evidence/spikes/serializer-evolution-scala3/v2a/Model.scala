package proto.model

import org.apache.flink.api.common.typeinfo.{BasicTypeInfo, TypeInformation}
import org.apache.flinkx.api.semiauto.*

object ids:
  opaque type EntityId = String
  object EntityId:
    def apply(s: String): EntityId = s
    given TypeInformation[EntityId] = BasicTypeInfo.STRING_TYPE_INFO

import ids.EntityId

final case class EntityVersion[T](entity: Option[T], asOf: Long, deletedAsOf: Long)
object EntityVersion:
  given [T: TypeInformation]: TypeInformation[EntityVersion[T]] = deriveTypeInformation

sealed trait Ref extends Product with Serializable
object Ref:
  final case class Instrument(id: String, ccy: String) extends Ref
  final case class Counterparty(id: String, name: String) extends Ref
  final case class Pnl(id: String, value: Double) extends Ref
  given TypeInformation[Ref] = deriveTypeInformation

final case class Position(id: EntityId, version: Long, qty: Long, note: String = "none")
object Position:
  given TypeInformation[Position] = deriveTypeInformation
