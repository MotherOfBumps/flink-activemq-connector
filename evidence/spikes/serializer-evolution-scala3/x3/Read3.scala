package proto

import proto.model.*
import org.apache.flink.api.common.typeinfo.TypeInformation

@main def read3(dir: String): Unit =
  println("== scala 3 reads state written by scala 2.13 (same model)")
  Harness.read(dir, "ref", summon[TypeInformation[Ref]])
  Harness.read(dir, "position", summon[TypeInformation[Position]])
  Harness.read(dir, "versionOfPos", summon[TypeInformation[EntityVersion[Position]]])
  Harness.read(dir, "versionOfRef", summon[TypeInformation[EntityVersion[Ref]]])
  val ser = Harness.serializer(summon[TypeInformation[Ref]]).asInstanceOf[org.apache.flinkx.api.serializer.CoproductSerializer[Ref]]
  println(s"  subtype order on the wire (scala 3): ${ser.subtypeClasses.map(_.getSimpleName).mkString(", ")}")
