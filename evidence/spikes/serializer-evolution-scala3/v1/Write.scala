package proto

import proto.model.*
import proto.model.ids.EntityId
import org.apache.flink.api.common.typeinfo.TypeInformation

@main def write(dir: String): Unit =
  val refs: Seq[Ref] = Seq(Ref.Instrument("I1", "GBP"), Ref.Counterparty("C1", "Acme"))
  Harness.write(dir, "ref", summon[TypeInformation[Ref]], refs)
  Harness.write(dir, "position", summon[TypeInformation[Position]], Seq(Position(EntityId("E1"), 10L, 500L)))
  Harness.write(dir, "versionOfPos", summon[TypeInformation[EntityVersion[Position]]],
    Seq(EntityVersion(Some(Position(EntityId("E1"), 10L, 500L)), 10L, 0L), EntityVersion[Position](None, 11L, 12L)))
  Harness.write(dir, "versionOfRef", summon[TypeInformation[EntityVersion[Ref]]],
    Seq(EntityVersion[Ref](Some(Ref.Counterparty("C2", "Beta")), 5L, 0L)))
  val a = summon[TypeInformation[Ref]]
  val b = summon[TypeInformation[Ref]]
  println(s"  two summons of TypeInformation[Ref] equal: ${a == b}")
  println(s"  TypeInformation.of(classOf[Position]) -> " +
    scala.util.Try(TypeInformation.of(classOf[Position])).fold(e => s"THROWS ${e.getClass.getSimpleName}: ${e.getMessage.take(140)}", t => t.toString))
