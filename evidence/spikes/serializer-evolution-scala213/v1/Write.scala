package proto

import proto.model._
import org.apache.flink.api.common.typeinfo.TypeInformation

object Write {
  def main(args: Array[String]): Unit = {
    val dir = args(0)
    val refs: Seq[Ref] = Seq(Ref.Instrument("I1", "GBP"), Ref.Counterparty("C1", "Acme"))
    Harness.write(dir, "ref", implicitly[TypeInformation[Ref]], refs)
    Harness.write(dir, "position", implicitly[TypeInformation[Position]], Seq(Position(EntityId("E1"), 10L, 500L)))
    Harness.write(dir, "versionOfPos", implicitly[TypeInformation[EntityVersion[Position]]],
      Seq(EntityVersion(Some(Position(EntityId("E1"), 10L, 500L)), 10L, 0L), EntityVersion[Position](None, 11L, 12L)))
    Harness.write(dir, "versionOfRef", implicitly[TypeInformation[EntityVersion[Ref]]],
      Seq(EntityVersion[Ref](Some(Ref.Counterparty("C2", "Beta")), 5L, 0L)))
    val ser = Harness.serializer(implicitly[TypeInformation[Ref]]).asInstanceOf[org.apache.flinkx.api.serializer.CoproductSerializer[Ref]]
    println(s"  subtype order on the wire: ${ser.subtypeClasses.map(_.getSimpleName).mkString(", ")}")
  }
}
