package org.apache.spark.sql.util

import java.lang.invoke.{MethodHandle, MethodHandles, MethodType}

import org.apache.arrow.vector.types.pojo.Schema
import org.apache.spark.sql.types.StructType

object __THIS_IS_THE_ROAD_TO_CLOWNTOWN__ArrowUtils {
  // TODO:
  // This is defeating encapsulation and should be avoided if possible.
  //  Sorry, I'm a clown.
  val rootAllocator = org.apache.spark.sql.util.ArrowUtils.rootAllocator

  // Spark 4.3 replaced toArrowSchema(schema, timeZoneId,
  // errorOnDuplicatedFieldNames, largeVarTypes) with a version that has a
  // 5th argument with a default value. Code compiled against the 4-argument
  // version fails on Spark 4.3 with NoSuchMethodError, so find the version
  // that exists at runtime.
  private lazy val toArrowSchemaHandle: MethodHandle = {
    val utils = org.apache.spark.sql.util.ArrowUtils
    val lookup = MethodHandles.publicLookup()
    val bool = java.lang.Boolean.TYPE
    val fourArgs = MethodType.methodType(
      classOf[Schema], classOf[StructType], classOf[String], bool, bool)
    try {
      lookup.findVirtual(utils.getClass, "toArrowSchema", fourArgs).bindTo(utils)
    } catch {
      case _: NoSuchMethodException =>
        val fifthDefault = lookup
          .findVirtual(utils.getClass, "toArrowSchema$default$5", MethodType.methodType(bool))
          .invokeWithArguments(utils)
        val fiveArgs = fourArgs.appendParameterTypes(bool)
        MethodHandles.insertArguments(
          lookup.findVirtual(utils.getClass, "toArrowSchema", fiveArgs).bindTo(utils),
          4,
          fifthDefault)
    }
  }

  def toArrowSchema(
    schema: StructType,
    timeZoneId: String,
    errorOnDuplicatedFieldNames: Boolean,
    largeVarTypes: Boolean): Schema = {
    toArrowSchemaHandle.invokeWithArguments(
      schema,
      timeZoneId,
      Boolean.box(errorOnDuplicatedFieldNames),
      Boolean.box(largeVarTypes)
    ).asInstanceOf[Schema]
  }
}
