package proto

import proto.model._
import org.apache.flink.api.common.typeinfo.TypeInformation

object Read {
  def main(args: Array[String]): Unit = {
    val dir = args(0)
    println(s"== ${args(1)}")
    Harness.read(dir, "ref", implicitly[TypeInformation[Ref]])
    Harness.read(dir, "position", implicitly[TypeInformation[Position]])
    Harness.read(dir, "versionOfPos", implicitly[TypeInformation[EntityVersion[Position]]])
    Harness.read(dir, "versionOfRef", implicitly[TypeInformation[EntityVersion[Ref]]])
    val ser = Harness.serializer(implicitly[TypeInformation[Ref]]).asInstanceOf[org.apache.flinkx.api.serializer.CoproductSerializer[Ref]]
    println(s"  subtype order on the wire: ${ser.subtypeClasses.map(_.getSimpleName).mkString(", ")}")
  }
}
