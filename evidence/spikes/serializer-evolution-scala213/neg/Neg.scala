package proto.neg

import org.apache.flink.api.common.typeinfo.TypeInformation
import org.apache.flinkx.api.semiauto._

class Handle(val n: Int)

final case class Holder(id: String, handle: Handle)
object Holder {
  implicit val typeInfo: TypeInformation[Holder] = deriveTypeInformation
}
