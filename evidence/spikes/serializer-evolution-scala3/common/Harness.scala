package proto

import org.apache.flink.api.common.ExecutionConfig
import org.apache.flink.api.common.typeinfo.TypeInformation
import org.apache.flink.api.common.typeutils.{TypeSerializer, TypeSerializerSnapshot}
import org.apache.flink.core.memory.{DataInputDeserializer, DataOutputSerializer}

import java.nio.file.{Files, Paths}
import scala.util.Try

object Harness:
  def serializer[T](ti: TypeInformation[T]): TypeSerializer[T] =
    ti.createSerializer(new ExecutionConfig().getSerializerConfig)

  def write[T](dir: String, name: String, ti: TypeInformation[T], values: Seq[T]): Unit =
    val ser = serializer(ti)
    val snap = new DataOutputSerializer(256)
    TypeSerializerSnapshot.writeVersionedSnapshot(snap, ser.snapshotConfiguration())
    Files.write(Paths.get(dir, s"$name.snapshot"), snap.getCopyOfBuffer)
    val data = new DataOutputSerializer(256)
    data.writeInt(values.size)
    values.foreach(v => ser.serialize(v, data))
    Files.write(Paths.get(dir, s"$name.data"), data.getCopyOfBuffer)
    println(f"  wrote $name%-14s ${ti.getClass.getSimpleName}%-28s ${values.mkString(", ")}")

  def read[T](dir: String, name: String, ti: TypeInformation[T]): Unit =
    val result = Try {
      val newSer = serializer(ti)
      val snapIn = new DataInputDeserializer(Files.readAllBytes(Paths.get(dir, s"$name.snapshot")))
      val old: TypeSerializerSnapshot[T] =
        TypeSerializerSnapshot.readVersionedSnapshot(snapIn, getClass.getClassLoader)
      val compat = newSer.snapshotConfiguration().resolveSchemaCompatibility(old)
      val reader: Option[TypeSerializer[T]] =
        if compat.isCompatibleAsIs then Some(newSer)
        else if compat.isCompatibleAfterMigration || compat.isCompatibleWithReconfiguredSerializer then
          Some(if compat.isCompatibleWithReconfiguredSerializer then compat.getReconfiguredSerializer else old.restoreSerializer())
        else None
      val values = reader.map { r =>
        val in = new DataInputDeserializer(Files.readAllBytes(Paths.get(dir, s"$name.data")))
        val n = in.readInt()
        Try((1 to n).map(_ => r.deserialize(in)).mkString(", ")).fold(e => s"READ FAILED: $e", identity)
      }.getOrElse("(not read)")
      s"${compatName(compat)} -> $values"
    }.fold(e => s"RESTORE FAILED: $e", identity)
    println(f"  $name%-14s $result")

  private def compatName(c: org.apache.flink.api.common.typeutils.TypeSerializerSchemaCompatibility[?]): String =
    if c.isCompatibleAsIs then "COMPATIBLE_AS_IS"
    else if c.isCompatibleAfterMigration then "COMPATIBLE_AFTER_MIGRATION"
    else if c.isCompatibleWithReconfiguredSerializer then "COMPATIBLE_RECONFIGURED"
    else if c.isIncompatible then "INCOMPATIBLE"
    else c.toString
