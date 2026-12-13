package io.flinkt.ksp

import io.flinkt.ksp.KspTestSupport.codecFor
import io.flinkt.ksp.KspTestSupport.compile
import io.flinkt.ksp.KspTestSupport.compileSingle
import io.flinkt.ksp.KspTestSupport.deserialize
import io.flinkt.ksp.KspTestSupport.hex
import io.flinkt.ksp.KspTestSupport.roundTrip
import io.flinkt.ksp.KspTestSupport.serialize
import io.flinkt.registry.TypeRegistry
import io.flinkt.schema.FieldSchema
import io.flinkt.schema.RecordSchema
import io.flinkt.schema.SchemaType
import io.flinkt.testing.ClassFiles
import io.flinkt.testing.compile.KotlinCompiler
import io.flinkt.testing.compile.Origin
import io.flinkt.testing.compile.SourceFile
import java.io.File
import java.time.Duration
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertInstanceOf
import org.junit.jupiter.api.Assertions.assertNotSame
import org.junit.jupiter.api.Assertions.assertSame
import org.junit.jupiter.api.Assertions.assertTimeoutPreemptively
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.EnumSource

/**
 * End-to-end KSP code generation, golden bytes, schema metadata, positive rule-table forms, runtime without
 * `kotlin-reflect`, and minimum Kotlin language version warnings.
 */
class KspCodecGenerationTest {
    @Test
    fun `published flinkt-ksp classes target Java 8 and carry Kotlin metadata 2_4_0`() {
        assertEquals(52, ClassFiles.majorVersion(FlinktSymbolProcessorProvider::class.java))
        assertEquals("2.4.0", ClassFiles.kotlinMetadataVersion(FlinktSymbolProcessorProvider::class.java))
    }

    @ParameterizedTest
    @EnumSource(KotlinCompiler::class)
    fun `User(id, name) compiles, matches #5 golden bytes, registers schema, and runs without kotlin-reflect`(
        compiler: KotlinCompiler,
    ) {
        val result = compileSingle(
            """
            package com.example

            import io.flinkt.FlinkType
            import io.flinkt.codec.GeneratedCodec
            import io.flinkt.registry.Resolution
            import io.flinkt.registry.TypeRegistry
            import io.flinkt.registry.resolve
            import java.io.ByteArrayInputStream
            import java.io.ByteArrayOutputStream
            import java.io.DataInputStream
            import java.io.DataOutputStream

            @FlinkType
            data class User(val id: Long, val name: String)

            @FlinkType
            data class Order(val id: Long, val user: User)

            object IsolatedRoundTrip {
                @JvmStatic
                fun run(): String {
                    val loader = User::class.java.classLoader
                    try {
                        Class.forName("kotlin.reflect.jvm.internal.KClassImpl", false, loader)
                        error("kotlin-reflect must not be on the isolated runtime classpath")
                    } catch (_: ClassNotFoundException) {
                        // expected
                    }
                    try {
                        Class.forName("kotlin.reflect.full.KClasses", false, loader)
                        error("kotlin-reflect must not be on the isolated runtime classpath")
                    } catch (_: ClassNotFoundException) {
                        // expected
                    }
                    val registry = TypeRegistry.load(loader)
                    @Suppress("UNCHECKED_CAST")
                    val orderCodec = (registry.resolve<Order>() as Resolution.Codec).codec as GeneratedCodec<Order>
                    val original = Order(7L, User(42L, "Ada"))
                    val bytes = ByteArrayOutputStream().also { orderCodec.serialize(original, DataOutputStream(it)) }.toByteArray()
                    val decoded = orderCodec.deserialize(DataInputStream(ByteArrayInputStream(bytes)))
                    check(decoded == original) { "decoded != original: ${'$'}decoded" }
                    check(orderCodec.copy(original) == original) { "copy != original" }
                    return bytes.joinToString(" ") { "%02x".format(it.toInt() and 0xff) }
                }
            }
            """,
            compiler = compiler,
        ).assertSuccess()

        // Run the full SPI resolution and round trip in a class loader with ONLY kotlin-stdlib, flinkt-core, and the
        // compiled classes (no kotlin-reflect, no Gradle TestKit, no KSP).
        val coreRuntime = System.getProperty("flinkt.test.coreRuntimeClasspath")
            .split(File.pathSeparatorChar)
            .map(::File)
        val isolatedUrls = (listOf(result.classesDir) + coreRuntime).map { it.toURI().toURL() }.toTypedArray()
        java.net.URLClassLoader(isolatedUrls, ClassLoader.getPlatformClassLoader()).use { isolated ->
            val runner = isolated.loadClass("com.example.IsolatedRoundTrip")
            val hexBytes = runner.getMethod("run").invoke(null) as String
            assertEquals("00 00 00 00 00 00 00 07 00 00 00 00 00 00 00 2a 04 41 64 61", hexBytes)
        }

        val loader = result.classLoader()
        val registry = TypeRegistry.load(loader)
        assertEquals(1, registry.modules.size)
        val userClass = loader.loadClass("com.example.User")
        val decl = registry.declaration(userClass)!!
        assertEquals(
            RecordSchema(
                typeName = "com.example.User",
                fields = listOf(
                    FieldSchema("id", SchemaType.ClassType("kotlin.Long")),
                    FieldSchema("name", SchemaType.ClassType("kotlin.String")),
                ),
            ),
            decl.schema,
        )

        val codec = codecFor(registry, loader, "com.example.User")
        val user = userClass.getConstructor(Long::class.javaPrimitiveType, String::class.java).newInstance(42L, "Ada")
        val bytes = serialize(codec, user)
        // Exact #5 golden bytes for User(42, "Ada")
        assertEquals("00 00 00 00 00 00 00 2a 04 41 64 61", hex(bytes))
        assertEquals(user, deserialize(codec, bytes))
        // Deeply immutable record (all val scalars) returns itself from copy().
        assertSame(user, codec.copy(user))
    }

    @ParameterizedTest
    @EnumSource(KotlinCompiler::class)
    fun `every primitive type and String match #5 golden bytes at boundary values`(compiler: KotlinCompiler) {
        val result = compileSingle(
            """
            package com.example

            import io.flinkt.FlinkType

            @FlinkType
            data class Scalars(
                val z: Boolean,
                val b: Byte,
                val s: Short,
                val i: Int,
                val l: Long,
                val f: Float,
                val d: Double,
                val c: Char,
                val t: String,
            )
            """,
            compiler = compiler,
        ).assertSuccess()

        val loader = result.classLoader()
        val registry = TypeRegistry.load(loader)
        val codec = codecFor(registry, loader, "com.example.Scalars")
        val ctor = loader.loadClass("com.example.Scalars").getConstructor(
            Boolean::class.javaPrimitiveType,
            Byte::class.javaPrimitiveType,
            Short::class.javaPrimitiveType,
            Int::class.javaPrimitiveType,
            Long::class.javaPrimitiveType,
            Float::class.javaPrimitiveType,
            Double::class.javaPrimitiveType,
            Char::class.javaPrimitiveType,
            String::class.java,
        )

        val sample1 = ctor.newInstance(
            true, (-1).toByte(), Short.MIN_VALUE, Int.MIN_VALUE, Long.MAX_VALUE,
            -0.0f, Double.MIN_VALUE, '\uD800', "\uDE00",
        )
        val bytes1 = serialize(codec, sample1)
        assertEquals(
            "01 ff 80 00 80 00 00 00 7f ff ff ff ff ff ff ff 80 00 00 00 00 00 00 00 00 00 00 01 d8 00 02 80 bc 03",
            hex(bytes1),
        )
        assertEquals(sample1, deserialize(codec, bytes1))

        val doubleNaN = java.lang.Double.longBitsToDouble(0x7ff0000000000001L)
        val floatNaN = java.lang.Float.intBitsToFloat(0x7f800001)
        val sample2 = ctor.newInstance(
            false, Byte.MAX_VALUE, Short.MAX_VALUE, Int.MAX_VALUE, Long.MIN_VALUE,
            floatNaN, doubleNaN, Char.MAX_VALUE, "😀",
        )
        val bytes2 = serialize(codec, sample2)
        assertEquals(
            "00 7f 7f ff 7f ff ff ff 80 00 00 00 00 00 00 00 7f c0 00 00 7f f8 00 00 00 00 00 00 ff ff 03 bd b0 03 80 bc 03",
            hex(bytes2),
        )
        assertEquals(sample2, deserialize(codec, bytes2))
    }

    @ParameterizedTest
    @EnumSource(KotlinCompiler::class)
    fun `nested generated types compose via CodecContext without copying layout, including nested classes and root package`(
        compiler: KotlinCompiler,
    ) {
        val result = compile(
            compiler,
            SourceFile(
                "com/example/Address.kt",
                """
                package com.example

                import io.flinkt.FlinkType

                @FlinkType
                data class Address(val city: String, var zip: Int)
                """.trimIndent() + "\n",
            ),
            SourceFile(
                "com/example/Order.kt",
                """
                package com.example

                import io.flinkt.FlinkType

                @FlinkType
                data class Order(val id: Long, val shipping: Address, val billing: Address)

                class OuterA {
                    @FlinkType
                    data class Inner(val x: Int)
                }

                class OuterB {
                    @FlinkType
                    data class Inner(val y: Long)
                }

                @FlinkType
                data class OuterA_1Inner(val z: String)
                """.trimIndent() + "\n",
            ),
            SourceFile(
                "RootRecord.kt",
                """
                import io.flinkt.FlinkType

                @FlinkType
                data class RootRecord(val id: Long, val order: com.example.Order)
                """.trimIndent() + "\n",
            ),
        ).assertSuccess()

        // Generated Order codec references Address by type and never copies Address's fields.
        val orderCodecSource = File(result.workDir, "ksp/kotlin/com/example/Order_FlinktCodec.kt").readText()
        assertFalse("city" in orderCodecSource, "Order codec must not inline Address's fields:\n$orderCodecSource")
        assertFalse("zip" in orderCodecSource, "Order codec must not inline Address's fields:\n$orderCodecSource")
        // Address is used twice in Order, but imported and resolved in Factory.create only once.
        assertEquals(1, Regex("import com\\.example\\.Address as _flinktType0\n").findAll(orderCodecSource).count())
        assertEquals(1, Regex("context\\._flinktCodec<_flinktType\\d+>\\(\\)").findAll(orderCodecSource).count())

        val loader = result.classLoader()
        val registry = TypeRegistry.load(loader)

        val addressClass = loader.loadClass("com.example.Address")
        val orderClass = loader.loadClass("com.example.Order")
        val rootClass = loader.loadClass("RootRecord")

        // Verify schema uses JVM binary names (OuterA$Inner).
        assertEquals(
            "com.example.OuterA\$Inner",
            registry.declaration(loader.loadClass("com.example.OuterA\$Inner"))!!.schema.typeName,
        )
        assertEquals(
            "com.example.OuterB\$Inner",
            registry.declaration(loader.loadClass("com.example.OuterB\$Inner"))!!.schema.typeName,
        )
        assertEquals(
            "com.example.OuterA_1Inner",
            registry.declaration(loader.loadClass("com.example.OuterA_1Inner"))!!.schema.typeName,
        )

        val addr1 = addressClass.getConstructor(String::class.java, Int::class.javaPrimitiveType).newInstance("Berlin", 10115)
        val addr2 = addressClass.getConstructor(String::class.java, Int::class.javaPrimitiveType).newInstance("Munich", 80331)
        val order = orderClass.getConstructor(Long::class.javaPrimitiveType, addressClass, addressClass)
            .newInstance(99L, addr1, addr2)
        val root = rootClass.getConstructor(Long::class.javaPrimitiveType, orderClass).newInstance(7L, order)

        val orderCodec = codecFor(registry, loader, "com.example.Order")
        val rootCodec = codecFor(registry, loader, "RootRecord")
        assertEquals(order, roundTrip(orderCodec, order))
        assertEquals(root, roundTrip(rootCodec, root))

        // Copy deep-copies nested mutable records: mutating original Address doesn't affect copied Order.
        val copiedOrder = orderCodec.copy(order)
        assertEquals(order, copiedOrder)
        assertNotSame(order, copiedOrder)
        addressClass.getMethod("setZip", Int::class.javaPrimitiveType).invoke(addr1, 99999)
        val copiedShipping = orderClass.getMethod("getShipping").invoke(copiedOrder)
        assertEquals(10115, addressClass.getMethod("getZip").invoke(copiedShipping))
    }

    @ParameterizedTest
    @EnumSource(KotlinCompiler::class)
    fun `a record in a named package nests records of the root package, top-level and nested`(compiler: KotlinCompiler) {
        val result = compile(
            compiler,
            SourceFile(
                "Root.kt",
                """
                import io.flinkt.FlinkType

                @FlinkType
                data class Root(val n: Int)

                class RootOuter {
                    @FlinkType
                    data class Part(var m: Int)
                }
                """.trimIndent() + "\n",
            ),
            SourceFile(
                "sample/Wrapper.kt",
                """
                package sample

                import Root
                import RootOuter
                import io.flinkt.FlinkType

                // A same-package class named like the root-package record, which the generated import must win over.
                class _flinktType0

                @FlinkType
                data class Wrapper(val nested: Root, val part: RootOuter.Part, val again: Root)
                """.trimIndent() + "\n",
            ),
        ).assertSuccess()

        val loader = result.classLoader()
        val registry = TypeRegistry.load(loader)
        val root = loader.loadClass("Root")
        val part = loader.loadClass("RootOuter\$Part")
        val rootValue = root.getConstructor(Int::class.javaPrimitiveType).newInstance(1)
        val partValue = part.getConstructor(Int::class.javaPrimitiveType).newInstance(2)
        val wrapper = loader.loadClass("sample.Wrapper").getConstructor(root, part, root)
            .newInstance(rootValue, partValue, root.getConstructor(Int::class.javaPrimitiveType).newInstance(3))
        val codec = codecFor(registry, loader, "sample.Wrapper")
        assertEquals("00 00 00 01 00 00 00 02 00 00 00 03", hex(serialize(codec, wrapper)))
        assertEquals(wrapper, roundTrip(codec, wrapper))

        val copied = codec.copy(wrapper)
        part.getMethod("setM", Int::class.javaPrimitiveType).invoke(partValue, 9)
        assertEquals("00 00 00 01 00 00 00 02 00 00 00 03", hex(serialize(codec, copied)))
    }

    @ParameterizedTest
    @EnumSource(KotlinCompiler::class)
    fun `names that need backticks compile in generated code, as a class, a nested class, a package and a property`(
        compiler: KotlinCompiler,
    ) {
        val result = compile(
            compiler,
            SourceFile(
                "com/example/Escaped.kt",
                """
                package com.example.`in`

                import io.flinkt.FlinkType

                @FlinkType
                data class `2DPoint`(val x: Int, val y: Int)

                // Named as `2DPoint`'s codec would be if the leading digit were written as it is.
                @FlinkType
                data class _x0032_DPoint(val x: Int)

                class Outer {
                    @FlinkType
                    data class `2D`(val `__`: Long, val `_`: Int, val `class`: Int, val `a b`: Int)
                }

                @FlinkType
                data class Holder(val `1st`: `2DPoint`, val `2nd`: Outer.`2D`)
                """.trimIndent() + "\n",
            ),
        ).assertSuccess()

        val loader = result.classLoader()
        val registry = TypeRegistry.load(loader)
        val int = Int::class.javaPrimitiveType
        val point = loader.loadClass("com.example.in.2DPoint")
        val nested = loader.loadClass("com.example.in.Outer\$2D")
        val pointValue = point.getConstructor(int, int).newInstance(1, 2)
        val nestedValue = nested.getConstructor(Long::class.javaPrimitiveType, int, int, int).newInstance(3L, 4, 5, 6)
        val holder = loader.loadClass("com.example.in.Holder").getConstructor(point, nested).newInstance(pointValue, nestedValue)

        val holderCodec = codecFor(registry, loader, "com.example.in.Holder")
        assertEquals(
            "00 00 00 01 00 00 00 02 00 00 00 00 00 00 00 03 00 00 00 04 00 00 00 05 00 00 00 06",
            hex(serialize(holderCodec, holder)),
        )
        assertEquals(holder, roundTrip(holderCodec, holder))

        val other = loader.loadClass("com.example.in._x0032_DPoint").getConstructor(int).newInstance(7)
        val otherCodec = codecFor(registry, loader, "com.example.in._x0032_DPoint")
        assertEquals("00 00 00 07", hex(serialize(otherCodec, other)))
        assertEquals(other, roundTrip(otherCodec, other))
    }

    @ParameterizedTest
    @EnumSource(KotlinCompiler::class)
    fun `copy isolates a var constructor property that shares its name with a member extension property`(
        compiler: KotlinCompiler,
    ) {
        val result = compileSingle(
            """
            package com.example

            import io.flinkt.FlinkType
            import io.flinkt.PersistedFieldOrder

            @FlinkType
            data class Count(var count: Int) {
                val String.count: Long get() = length.toLong()
            }

            // The extension is declared first, and its type isn't the field's.
            @FlinkType
            data class Pinned(
                @property:PersistedFieldOrder(order = 1) var a: Int,
                @property:PersistedFieldOrder(order = 0) val b: Int,
            ) {
                val String.a: String get() = this
                val Int.b: String get() = toString()
            }
            """,
            compiler,
        ).assertSuccess()

        val loader = result.classLoader()
        val registry = TypeRegistry.load(loader)
        val int = Int::class.javaPrimitiveType
        val countClass = loader.loadClass("com.example.Count")
        val count = countClass.getConstructor(int).newInstance(1)
        val countCodec = codecFor(registry, loader, "com.example.Count")
        val copied = countCodec.copy(count)
        assertNotSame(count, copied)
        countClass.getMethod("setCount", int).invoke(count, 9)
        assertEquals("Count(count=1)", copied.toString())
        assertEquals("00 00 00 01", hex(serialize(countCodec, copied)))
        assertEquals("00 00 00 09", hex(serialize(countCodec, count)))

        val pinnedClass = loader.loadClass("com.example.Pinned")
        val pinned = pinnedClass.getConstructor(int, int).newInstance(1, 2)
        val pinnedCodec = codecFor(registry, loader, "com.example.Pinned")
        assertEquals("00 00 00 02 00 00 00 01", hex(serialize(pinnedCodec, pinned)))
        assertEquals(pinned, roundTrip(pinnedCodec, pinned))
        val pinnedCopy = pinnedCodec.copy(pinned)
        assertNotSame(pinned, pinnedCopy)
        pinnedClass.getMethod("setA", int).invoke(pinned, 9)
        assertEquals("Pinned(a=1, b=2)", pinnedCopy.toString())
    }

    @ParameterizedTest
    @EnumSource(KotlinCompiler::class)
    fun `copy isolates a var constructor property that shares its name with a property with context parameters`(
        compiler: KotlinCompiler,
    ) {
        // KSP 2.3.13 lists such a property like the constructor's: without a receiver or context parameters.
        val result = compileSingle(
            """
            package com.example

            import io.flinkt.FlinkType
            import io.flinkt.PersistedFieldOrder

            @FlinkType
            data class Counter(var count: Int) {
                context(s: String) val count: Int get() = s.length
            }

            @FlinkType
            data class Pinned(
                @property:PersistedFieldOrder(order = 1) var a: Int,
                @property:PersistedFieldOrder(order = 0) var b: Int,
            ) {
                context(s: String) val a: Int get() = s.length
                context(s: String) val b: Int get() = s.length
                context(s: String, n: Int) val b: Int get() = s.length + n
            }
            """,
            compiler,
        ).assertSuccess()

        val loader = result.classLoader()
        val registry = TypeRegistry.load(loader)
        val int = Int::class.javaPrimitiveType
        val counterClass = loader.loadClass("com.example.Counter")
        val counter = counterClass.getConstructor(int).newInstance(1)
        val counterCodec = codecFor(registry, loader, "com.example.Counter")
        val copied = counterCodec.copy(counter)
        assertNotSame(counter, copied)
        counterClass.getMethod("setCount", int).invoke(counter, 9)
        assertEquals("Counter(count=1)", copied.toString())
        assertEquals("00 00 00 01", hex(serialize(counterCodec, copied)))
        assertEquals("00 00 00 09", hex(serialize(counterCodec, counter)))

        val pinnedClass = loader.loadClass("com.example.Pinned")
        val schema = assertInstanceOf(RecordSchema::class.java, registry.declaration(pinnedClass)!!.schema)
        assertEquals(listOf("b", "a"), schema.persistedFields.map { it.name })
        val pinned = pinnedClass.getConstructor(int, int).newInstance(1, 2)
        val pinnedCodec = codecFor(registry, loader, "com.example.Pinned")
        assertEquals("00 00 00 02 00 00 00 01", hex(serialize(pinnedCodec, pinned)))
        assertEquals(pinned, roundTrip(pinnedCodec, pinned))
        val pinnedCopy = pinnedCodec.copy(pinned)
        assertNotSame(pinned, pinnedCopy)
        pinnedClass.getMethod("setA", int).invoke(pinned, 9)
        assertEquals("Pinned(a=1, b=2)", pinnedCopy.toString())
    }

    @ParameterizedTest
    @EnumSource(KotlinCompiler::class)
    fun `no parameter of generated code and no declaration of a record's package changes what a generated name means`(
        compiler: KotlinCompiler,
    ) {
        // deserialize(input), copy(value), register(registry), serialize(…, output) and create(context) each have a
        // parameter that a package's first segment could be taken for. The package `shadow` declares the first segment
        // of each qualified name that generated code imports, and a listOf of its own.
        val parameters = listOf("input", "value", "registry", "output", "context")
        val declarations = mapOf(
            "shadow" to "val io: Int = 1\n\nobject java\n\nobject kotlin\n\nfun <T> listOf(vararg elements: T): Int = 0\n\n",
        )
        val packages = parameters.associateWith { "" } + declarations
        val result = compile(
            compiler,
            *packages.map { (name, declared) ->
                SourceFile(
                    "$name/events/Event.kt",
                    "package $name.events\n\nimport io.flinkt.FlinkType\n\n" + declared +
                        """
                        @FlinkType
                        data class Part(var n: Int)

                        @FlinkType
                        data class Event(var id: Int, val part: Part)
                        """.trimIndent() + "\n",
                )
            }.toTypedArray(),
        ).assertSuccess()

        val loader = result.classLoader()
        val registry = TypeRegistry.load(loader)
        val int = Int::class.javaPrimitiveType
        for (name in packages.keys) {
            val part = loader.loadClass("$name.events.Part")
            val partValue = part.getConstructor(int).newInstance(2)
            val event = loader.loadClass("$name.events.Event").getConstructor(int, part).newInstance(1, partValue)
            val codec = codecFor(registry, loader, "$name.events.Event")
            assertEquals("00 00 00 01 00 00 00 02", hex(serialize(codec, event)), name)
            assertEquals(event, roundTrip(codec, event), name)
            val copied = codec.copy(event)
            part.getMethod("setN", int).invoke(partValue, 9)
            assertEquals("00 00 00 01 00 00 00 02", hex(serialize(codec, copied)), name)
        }
    }

    @Test
    fun `records reached through converging paths share one codec per resolution`() {
        // Top holds Left and Right, which both hold Shared. Below them, a ladder of 25 levels in which both records of
        // each level hold both records of the next: 51 declarations, 2^26 - 1 factory calls if each path created its
        // own codecs.
        val ladder = buildString {
            for (level in 1..25) {
                val next = if (level == 25) listOf("Leaf", "Leaf") else listOf("L${level + 1}A", "L${level + 1}B")
                for (side in listOf("A", "B")) {
                    append("@FlinkType\ndata class L$level$side(val a: ${next[0]}, val b: ${next[1]})\n\n")
                }
            }
            append("@FlinkType\ndata class Leaf(val id: Long)\n")
        }
        val result = compileSingle(
            """
            package com.example

            import io.flinkt.FlinkType

            @FlinkType
            data class Shared(var id: Long)

            @FlinkType
            data class Left(val shared: Shared, val tag: String)

            @FlinkType
            data class Right(val shared: Shared)

            @FlinkType
            data class Top(val left: Left, val right: Right)

            """.trimIndent() + "\n" + ladder,
        ).assertSuccess()

        val loader = result.classLoader()
        val registry = TypeRegistry.load(loader)

        val shared = loader.loadClass("com.example.Shared")
        val left = loader.loadClass("com.example.Left")
        val right = loader.loadClass("com.example.Right")
        val top = loader.loadClass("com.example.Top")
        val value = top.getConstructor(left, right).newInstance(
            left.getConstructor(shared, String::class.java).newInstance(shared.getConstructor(Long::class.javaPrimitiveType).newInstance(1L), "l"),
            right.getConstructor(shared).newInstance(shared.getConstructor(Long::class.javaPrimitiveType).newInstance(2L)),
        )
        val topCodec = codecFor(registry, loader, "com.example.Top")
        assertEquals("00 00 00 00 00 00 00 01 02 6c 00 00 00 00 00 00 00 02", hex(serialize(topCodec, value)))
        assertEquals(value, roundTrip(topCodec, value))
        val copied = topCodec.copy(value)
        assertEquals(value, copied)
        assertNotSame(value, copied)

        // Each of the 51 codecs is created once, so resolving the top of the ladder takes milliseconds, not minutes.
        assertTimeoutPreemptively(Duration.ofSeconds(30)) { codecFor(registry, loader, "com.example.L1A") }
    }

    @Test
    fun `an annotation through a typealias counts as the annotation it names, on a nested record and with field order`() {
        val result = compileSingle(
            """
            package com.example

            import io.flinkt.FlinkType
            import io.flinkt.PersistedFieldOrder

            typealias FT = FlinkType
            typealias Order = PersistedFieldOrder

            @FT
            data class AliasedOnly(val id: Long)

            @FlinkType
            data class HolderOfAliased(val inner: AliasedOnly, val count: Int)

            @FT
            data class AliasedPinned(@property:Order(order = 1) val a: Long, @property:Order(order = 0) val b: Int)
            """,
        ).assertSuccess()

        val loader = result.classLoader()
        val registry = TypeRegistry.load(loader)
        val aliasedOnly = loader.loadClass("com.example.AliasedOnly")
        val holder = loader.loadClass("com.example.HolderOfAliased")
            .getConstructor(aliasedOnly, Int::class.javaPrimitiveType)
            .newInstance(aliasedOnly.getConstructor(Long::class.javaPrimitiveType).newInstance(7L), 2)
        val holderCodec = codecFor(registry, loader, "com.example.HolderOfAliased")
        assertEquals("00 00 00 00 00 00 00 07 00 00 00 02", hex(serialize(holderCodec, holder)))
        assertEquals(holder, roundTrip(holderCodec, holder))

        // Order 0 is b, so b's 4 bytes come before a's 8.
        val pinned = loader.loadClass("com.example.AliasedPinned")
            .getConstructor(Long::class.javaPrimitiveType, Int::class.javaPrimitiveType)
            .newInstance(1L, 2)
        val pinnedCodec = codecFor(registry, loader, "com.example.AliasedPinned")
        assertEquals("00 00 00 02 00 00 00 00 00 00 00 01", hex(serialize(pinnedCodec, pinned)))
        assertEquals(pinned, roundTrip(pinnedCodec, pinned))
    }

    @ParameterizedTest
    @EnumSource(KotlinCompiler::class)
    fun `every allowed row of the persisted-state rule table compiles and round-trips, including explicit-api mode`(
        compiler: KotlinCompiler,
    ) {
        val result = compileSingle(
            """
            package com.example

            import io.flinkt.FlinkType

            public typealias UserIdAlias = Long

            public interface Identifiable {
                public val id: Long
            }

            public abstract class StatelessBase {
                public abstract val id: Long
                public val derivedFromBase: String get() = "id=${'$'}id"
            }

            @FlinkType
            public data class RichRecord(
                public override val id: UserIdAlias,
                public var name: String = "anonymous",
                public val `in`: Int = 0,
            ) : StatelessBase(), Identifiable {
                public val fullLabel: String
                    get() = "${'$'}id:${'$'}name"

                public var computedVar: String
                    get() = name
                    set(v) { name = v }

                public constructor(id: Long) : this(id = id, name = "default", `in` = 1)

                init {
                    require(id >= 0) { "id must be non-negative" }
                }

                public companion object {
                    public const val TAG: String = "rich"
                }
            }

            @FlinkType
            internal data class InternalRecord internal constructor(
                internal val code: Int,
                internal var label: String,
            )
            """,
            compiler = compiler,
            compilerArguments = listOf("-Xexplicit-api=strict"),
        ).assertSuccess()

        val loader = result.classLoader()
        val registry = TypeRegistry.load(loader)

        // RichRecord schema has only its 3 primary-constructor properties (no computed props, no companion const).
        val richClass = loader.loadClass("com.example.RichRecord")
        val richSchema = registry.declaration(richClass)!!.schema as RecordSchema
        assertEquals(listOf("id", "name", "in"), richSchema.fields.map { it.name })
        assertEquals(
            listOf("kotlin.Long", "kotlin.String", "kotlin.Int"),
            richSchema.fields.map { (it.type as SchemaType.ClassType).name },
        )

        val richCodec = codecFor(registry, loader, "com.example.RichRecord")
        val rich = richClass.getConstructor(Long::class.javaPrimitiveType, String::class.java, Int::class.javaPrimitiveType)
            .newInstance(5L, "Ada", 3)
        assertEquals(rich, roundTrip(richCodec, rich))

        // var property causes copy() to allocate an independent copy.
        val copiedRich = richCodec.copy(rich)
        assertEquals(rich, copiedRich)
        assertNotSame(rich, copiedRich)
        richClass.getMethod("setName", String::class.java).invoke(rich, "Changed")
        assertEquals("Ada", richClass.getMethod("getName").invoke(copiedRich))

        // Internal class with internal constructor and internal properties works too.
        val internalClass = loader.loadClass("com.example.InternalRecord")
        val internalCodec = codecFor(registry, loader, "com.example.InternalRecord")
        val internalValue = internalClass.getConstructor(Int::class.javaPrimitiveType, String::class.java).newInstance(7, "ok")
        assertEquals(internalValue, roundTrip(internalCodec, internalValue))
    }

    @Test
    fun `language version 2_3 succeeds with minimum-Kotlin warning, and 2_4 reports no warning`() {
        val code = """
            package com.example

            import io.flinkt.FlinkType

            @FlinkType
            data class User(val id: Long, val name: String)
        """
        val at23 = compileSingle(
            code,
            compiler = KotlinCompiler.BUILD,
            compilerArguments = listOf("-language-version", "2.3"),
        ).assertSuccess()
        val kspWarnings23 = at23.warnings.filter { it.origin == Origin.KSP }
        assertEquals(1, kspWarnings23.size, "Expected one KSP warning at language version 2.3: ${at23.warnings}")
        val warningText = kspWarnings23.single().message
        assertTrue("2.3" in warningText, warningText)
        assertTrue("2.4" in warningText, warningText)
        assertTrue("docs/kotlin-compatibility.md" in warningText, warningText)

        for (compiler in KotlinCompiler.entries) {
            val at24 = compileSingle(code, compiler = compiler).assertSuccess()
            assertEquals(emptyList<Any>(), at24.warnings, "Expected no warnings at 2.4 on $compiler: ${at24.warnings}")
        }
    }
}
