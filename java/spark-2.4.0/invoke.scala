package sparklyr

import java.io.{BufferedInputStream, DataInputStream, EOFException}
import java.lang.invoke.{MethodHandles, MethodType}
import java.lang.reflect.InvocationTargetException

import scala.collection.mutable.{ArrayBuffer, HashMap, HashSet}
import scala.language.existentials

// Finds public methods by reading class files, not by reflection. Reflection
// loads the types of all the methods in a class, and fails if one of the types
// cannot load. This reader loads only the types of the methods it returns.
object ClassFileMethods {
  case class Candidate(owner: Class[_], methodType: MethodType, isStatic: Boolean)

  private val AccPublic = 0x0001
  private val AccStatic = 0x0008

  // Returns the public methods named `name` that `cls` declares or inherits.
  // Methods whose types cannot load are left out.
  def find(cls: Class[_], name: String): Array[Candidate] = {
    val found = ArrayBuffer[Candidate]()
    val descriptors = HashSet[String]()
    val visited = HashSet[Class[_]]()

    def visit(c: Class[_], isSuperInterface: Boolean): Unit = {
      if (c == null || !visited.add(c)) return
      val methods = try {
        declaredMethods(c)
      } catch {
        case _: Exception => Seq.empty
      }
      methods.foreach { case (access, methodName, descriptor) =>
        val isStatic = (access & AccStatic) != 0
        // Like getMethods, leave out static methods of superinterfaces, and
        // keep only the first (most derived) method for each descriptor.
        if (methodName == name && (access & AccPublic) != 0 &&
            !(isStatic && isSuperInterface) && descriptors.add(descriptor)) {
          try {
            val methodType = MethodType.fromMethodDescriptorString(descriptor, c.getClassLoader)
            found += Candidate(c, methodType, isStatic)
          } catch {
            case _: LinkageError =>
            case _: TypeNotPresentException =>
          }
        }
      }
      visit(c.getSuperclass, false)
      c.getInterfaces.foreach(i => visit(i, true))
    }

    visit(cls, false)
    found.toArray
  }

  // Returns (access flags, name, descriptor) for each method in the class
  // file of `cls`.
  def declaredMethods(cls: Class[_]): Seq[(Int, String, String)] = {
    val stream = cls.getResourceAsStream("/" + cls.getName.replace('.', '/') + ".class")
    if (stream == null) return Seq.empty
    val in = new DataInputStream(new BufferedInputStream(stream))
    try {
      skip(in, 8) // magic, minor version, major version
      val poolSize = in.readUnsignedShort()
      val utf8 = new Array[String](poolSize)
      var i = 1
      while (i < poolSize) {
        in.readUnsignedByte() match {
          case 1 => utf8(i) = in.readUTF()
          case 3 | 4 => skip(in, 4)
          case 5 | 6 => skip(in, 8); i += 1 // 8-byte constants use two entries
          case 7 | 8 | 16 | 19 | 20 => skip(in, 2)
          case 9 | 10 | 11 | 12 | 17 | 18 => skip(in, 4)
          case 15 => skip(in, 3)
          case tag => throw new IllegalStateException(s"unknown constant pool tag $tag")
        }
        i += 1
      }
      skip(in, 6) // access flags, this class, super class
      skip(in, 2 * in.readUnsignedShort()) // interfaces
      val fieldCount = in.readUnsignedShort()
      (0 until fieldCount).foreach { _ =>
        skip(in, 6) // access flags, name, descriptor
        skipAttributes(in)
      }
      val methodCount = in.readUnsignedShort()
      (0 until methodCount).map { _ =>
        val access = in.readUnsignedShort()
        val name = utf8(in.readUnsignedShort())
        val descriptor = utf8(in.readUnsignedShort())
        skipAttributes(in)
        (access, name, descriptor)
      }.toList
    } finally {
      in.close()
    }
  }

  private def skipAttributes(in: DataInputStream): Unit = {
    val count = in.readUnsignedShort()
    (0 until count).foreach { _ =>
      skip(in, 2) // name
      skip(in, in.readInt())
    }
  }

  private def skip(in: DataInputStream, n: Int): Unit = {
    var left = n
    while (left > 0) {
      val skipped = in.skipBytes(left)
      if (skipped <= 0) throw new EOFException()
      left -= skipped
    }
  }
}

class Invoke {
  // Find a matching method signature in an array of signatures of constructors
  // or methods of the same name according to the passed arguments. Arguments
  // may be converted in order to match a signature.
  //
  // Note that in Java reflection, constructors and normal methods are of different
  // classes, and share no parent class that provides methods for reflection uses.
  // There is no unified way to handle them in this function. So an array of signatures
  // is passed in instead of an array of candidate constructors or methods.
  //
  // Returns an Option[Int] which is the index of the matched signature in the array.
  def findMatchedSignature(
    parameterTypesOfMethods: Array[Array[Class[_]]],
    args: Array[Object],
    logger: Logger): Option[Int] = {
      val numArgs = args.length
      var mismatches = Array("")

      for (index <- 0 until parameterTypesOfMethods.length) {
        val parameterTypes = parameterTypesOfMethods(index)

        if (parameterTypes.length == numArgs) {
          var argMatched = true
          var i = 0
          while (i < numArgs && argMatched) {
            val parameterType = parameterTypes(i)

            if (parameterType.isAssignableFrom(classOf[Seq[Any]]) &&
                args(i) != null && args(i).getClass.isArray) {
              // The case that the parameter type is a Scala Seq and the argument
              // is a Java array is considered matching. The array will be converted
              // to a Seq later if this method is matched.
            } else if (parameterTypes(i).isAssignableFrom(classOf[Array[Float]]) &&
              (args(i) != null && args(i).getClass == classOf[Array[java.lang.Float]])) {
              // Array[java.lang.Float] is compatible with Array[scala.Float]
            } else if ((parameterType == classOf[Char] ||
                        parameterType == classOf[java.lang.Character]) &&
                       args(i) != null && args(i).isInstanceOf[String]) {
              // Pparameter type is Char and argument is String.
              // Check that the string has length 1.
              if (args(i).asInstanceOf[String].length != 1) argMatched = false
            } else if (parameterType == classOf[Short] && args(i) != null &&
                       args(i).isInstanceOf[Integer]) {
              // Parameter type is Short and argument is Integer.
            } else if (parameterType == classOf[Long] && args(i) != null &&
                       args(i).isInstanceOf[Integer]) {
              // Parameter type is Long and argument is Integer.
              // This is done for backwards compatibility.
            } else if (args(i) != null &&
                      ((args(i).isInstanceOf[java.lang.Float] && parameterType == classOf[Float]) ||
                       (args(i).isInstanceOf[Float] && parameterType == classOf[java.lang.Float]))) {
              // Consider java.lang.Float as compatible with scala.Float
            } else {
              var parameterWrapperType = parameterType

              // Convert native parameters to Object types as args is Array[Object] here
              if (parameterType.isPrimitive) {
                parameterWrapperType = parameterType match {
                  case java.lang.Integer.TYPE => classOf[java.lang.Integer]
                  case java.lang.Long.TYPE => classOf[java.lang.Double]
                  case java.lang.Double.TYPE => classOf[java.lang.Double]
                  case java.lang.Boolean.TYPE => classOf[java.lang.Boolean]
                  case _ => parameterType
                }
              }
              if (args(i) != null &&
                  parameterWrapperType.isAssignableFrom(args(i).getClass)) {
                // If the parameter type in question is assignable from args(i), then
                // consider args(i) a match.
              } else if ((parameterType.isPrimitive || args(i) != null) &&
                  !parameterWrapperType.isInstance(args(i))) {
                argMatched = false

                mismatches = mismatches ++ Array("method instance " + index + " with " + parameterTypes.length + " parameters for parameter " + i)
              }
            }

            i = i + 1
          }

          if (argMatched) {
            // Convert args if needed
            val parameterTypes = parameterTypesOfMethods(index)

            (0 until numArgs).map { i =>
              if (parameterTypes(i) == classOf[Seq[Any]] &&
                  args(i) != null && args(i).getClass.isArray) {
                // Convert a Java array to scala Seq
                args(i) = args(i).asInstanceOf[Array[_]].toSeq
              } else if (parameterTypes(i).isAssignableFrom(classOf[Array[Float]]) &&
                (args(i) != null && args(i).getClass == classOf[Array[java.lang.Float]])) {
                args(i) = args(i).asInstanceOf[Array[java.lang.Float]].map(x => x.asInstanceOf[Float]).toArray
              } else if ((parameterTypes(i) == classOf[Char] ||
                          parameterTypes(i) == classOf[java.lang.Character]) &&
                         args(i) != null && args(i).isInstanceOf[String]) {
                // Convert String to Char
                args(i) = new java.lang.Character(args(i).asInstanceOf[String](0))
              } else if (parameterTypes(i) == classOf[Short] &&
                         args(i) != null && args(i).isInstanceOf[Integer]) {
                // Convert Integer to Short
                val argInt = args(i).asInstanceOf[Integer]
                if (argInt > Short.MaxValue || argInt < Short.MinValue) {
                  throw new Exception("Unable to cast integer to Short: out of range.")
                }
                args(i) = new java.lang.Short(argInt.toShort)
              } else if (parameterTypes(i) == classOf[Long] &&
                         args(i) != null && args(i).isInstanceOf[Double]) {
                // Try to convert Double to Long
                val argDouble = args(i).asInstanceOf[Double]
                if (argDouble > Long.MaxValue || argDouble < Long.MinValue) {
                  throw new Exception("Unable to cast numeric to Long: out of range.")
                }
                args(i) = new java.lang.Long(argDouble.toLong)
              } else if (parameterTypes(i) == classOf[Long] &&
                          args(i) != null && args(i).isInstanceOf[Integer]) {
                args(i) = new java.lang.Long(args(i).asInstanceOf[Integer].toLong)
              }
            }

            return Some(index)
          }
        }
      }

      logger.logWarning(s"Failed to match" + mismatches.mkString(", ") + ".")

      None
    }

  // Calls one of the candidates from ClassFileMethods through a MethodHandle.
  // Like Method.invoke, errors from the method are wrapped in
  // InvocationTargetException.
  def invokeCandidate(
    cls: Class[_],
    candidates: Array[ClassFileMethods.Candidate],
    obj: Object,
    methodName: String,
    args: Array[Object],
    logger: Logger): Object = {

    val index = findMatchedSignature(
      candidates.map(_.methodType.parameterArray),
      args,
      logger)

    if (index.isEmpty) {
      logger.logWarning(
        s"cannot find matching method ${cls}.$methodName. " +
        s"Candidates are:")
      candidates.foreach { c =>
        logger.logWarning(s"$methodName(${c.methodType.parameterArray.mkString(",")})")
      }
      throw new Exception(s"No matched method found for $cls.$methodName")
    }

    val candidate = candidates(index.get)
    val lookup = MethodHandles.publicLookup()
    val handle = if (candidate.isStatic) {
      lookup.findStatic(candidate.owner, methodName, candidate.methodType).asFixedArity()
    } else {
      lookup.findVirtual(candidate.owner, methodName, candidate.methodType).asFixedArity().bindTo(obj)
    }

    try {
      handle.invokeWithArguments(args: _*)
    } catch {
      case t: Throwable => throw new InvocationTargetException(t)
    }
  }

  def invoke(
    cls: Class[_],
    objId: String, // for logging purpose only
    obj: Object,
    methodName: String,
    args: Array[Object],
    logger: Logger): Object = {

    val methods = try {
      cls.getMethods
    } catch {
      // getMethods loads the types of every public method. If one of those
      // types cannot load (for example, a missing dependency), use the class
      // file to find the methods with this name.
      case e: LinkageError =>
        val candidates = ClassFileMethods.find(cls, methodName)
        if (candidates.nonEmpty) {
          return invokeCandidate(cls, candidates, obj, methodName, args, logger)
        }
        Array.empty[java.lang.reflect.Method]
    }
    val selectedMethods = methods.filter(m => m.getName == methodName)
    if (selectedMethods.length > 0) {
      val index = findMatchedSignature(
        selectedMethods.map(_.getParameterTypes),
        args,
        logger)

      if (index.isEmpty) {
        logger.logWarning(
          s"cannot find matching method ${cls}.$methodName. " +
          s"Candidates are:")
        selectedMethods.foreach { method =>
          logger.logWarning(s"$methodName(${method.getParameterTypes.mkString(",")})")
        }
        throw new Exception(s"No matched method found for $cls.$methodName")
      }

      return selectedMethods(index.get).invoke(obj, args : _*)
    } else if (methodName == "<init>") {
      // methodName should be "<init>" for constructor
      val ctors = cls.getConstructors
      val index = findMatchedSignature(
        ctors.map(_.getParameterTypes),
        args,
        logger)

      if (index.isEmpty) {
        logger.logWarning(
          s"cannot find matching constructor for ${cls}. " +
          s"Candidates are:")
        ctors.foreach { ctor =>
          logger.logWarning(s"$cls(${ctor.getParameterTypes.mkString(",")})")
        }
        throw new Exception(s"No matched constructor found for $cls")
      }

      return ctors(index.get).newInstance(args : _*).asInstanceOf[Object]
    } else {
      val fields = cls.getFields
      val selectedField = fields.filter(m => m.getName == methodName)
      if (selectedField.length == 1) {
        return selectedField(0).get(obj)
      }
      else {
        throw new IllegalArgumentException("invalid method " + methodName + " for object " + objId + "/" + cls.getName + " fields " + fields.length + " selected " + selectedField.length)
      }
    }
  }
}
