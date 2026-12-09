package spike

import org.apache.flink.api.common.typeinfo.TypeInformation
import org.apache.flinkx.api.semiauto._

final case class RefRow(key: String, version: Long, payload: String)
object RefRow {
  implicit val typeInfo: TypeInformation[RefRow] = deriveTypeInformation
}

final case class Mark(version: Long, updates: Int)
object Mark {
  implicit val typeInfo: TypeInformation[Mark] = deriveTypeInformation
}

final case class SpikeConfig(
    keys: Int,
    latencyMillis: Long,
    lostAckEvery: Int,
    lostAckAttempts: Int,
    permits: Int,
    deadlineMillis: Long,
    retryBaseMillis: Long,
    retryCapMillis: Long,
    handoffCapacity: Int,
    interruptible: Boolean,
    snapshotFromEngine: Boolean,
    bounded: Boolean,
    failAfterCheckpoint: Long,
    slowMapMicros: Long,
    clientTimeoutMillis: Long)

object Keys {
  def name(i: Int): String = f"K$i%06d"
  def index(key: String): Int = key.substring(1).toInt
}
