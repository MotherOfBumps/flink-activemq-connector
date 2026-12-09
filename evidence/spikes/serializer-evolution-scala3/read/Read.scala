package proto

import proto.model.*
import org.apache.flink.api.common.typeinfo.TypeInformation

@main def read(dir: String, label: String): Unit =
  println(s"== $label")
  Harness.read(dir, "ref", summon[TypeInformation[Ref]])
  Harness.read(dir, "position", summon[TypeInformation[Position]])
  Harness.read(dir, "versionOfPos", summon[TypeInformation[EntityVersion[Position]]])
  Harness.read(dir, "versionOfRef", summon[TypeInformation[EntityVersion[Ref]]])
