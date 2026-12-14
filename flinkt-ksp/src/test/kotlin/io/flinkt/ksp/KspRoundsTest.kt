package io.flinkt.ksp

import io.flinkt.ksp.KspTestSupport.codecFor
import io.flinkt.ksp.KspTestSupport.hex
import io.flinkt.ksp.KspTestSupport.roundTrip
import io.flinkt.ksp.KspTestSupport.serialize
import io.flinkt.registry.TypeRegistry
import io.flinkt.schema.RecordSchema
import io.flinkt.testing.compile.CompilationResult
import io.flinkt.testing.compile.KotlinCompilation
import io.flinkt.testing.compile.KotlinCompiler
import io.flinkt.testing.compile.SourceFile
import java.io.File
import java.nio.file.Path
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertInstanceOf
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import org.objectweb.asm.ClassReader
import org.objectweb.asm.tree.ClassNode

/**
 * `@FlinkType` declarations that another KSP processor generates, which KSP hands to Flinkt's processor in later
 * rounds. [RoundGeneratingProcessorProvider] plays that other processor.
 */
class KspRoundsTest {
    @TempDir
    lateinit var tempDir: Path

    @Test
    fun `registers and validates records generated in later rounds, and defers a record that waits for one`() {
        val result = compileInRounds(
            // Order's Item is generated in the first round, so Flinkt sees it in the second and defers Order till then.
            handWritten = """
                package com.example

                import io.flinkt.FlinkType

                @FlinkType
                data class User(val id: Long, val name: String)

                @FlinkType
                data class Order(val id: Long, val item: Item)
            """,
            rounds = listOf(
                mapOf(
                    "Item" to """
                        package com.example

                        import io.flinkt.FlinkType

                        @FlinkType
                        data class Item(val sku: String, var owner: User)
                    """,
                ),
                mapOf(
                    "Batch" to """
                        package com.example

                        import io.flinkt.FlinkType

                        @FlinkType
                        data class Batch(val first: Item, val count: Int)
                    """,
                ),
            ),
        ).assertSuccess()

        val modules = File(result.classesDir, "META-INF/services/io.flinkt.registry.GeneratedTypeModule").readLines()
        assertEquals(1, modules.filter { it.isNotBlank() }.size, "one module registers every round's records: $modules")

        val loader = result.classLoader()
        val registry = TypeRegistry.load(loader)
        val user = loader.loadClass("com.example.User")
        val item = loader.loadClass("com.example.Item")
        val order = loader.loadClass("com.example.Order")
        val batch = loader.loadClass("com.example.Batch")
        val itemValue = item.getConstructor(String::class.java, user).newInstance(
            "a",
            user.getConstructor(Long::class.javaPrimitiveType, String::class.java).newInstance(7L, "b"),
        )
        val orderValue = order.getConstructor(Long::class.javaPrimitiveType, item).newInstance(1L, itemValue)
        val batchValue = batch.getConstructor(item, Int::class.javaPrimitiveType).newInstance(itemValue, 2)

        val orderCodec = codecFor(registry, loader, "com.example.Order")
        assertEquals(
            "00 00 00 00 00 00 00 01 02 61 00 00 00 00 00 00 00 07 02 62",
            hex(serialize(orderCodec, orderValue)),
        )
        assertEquals(orderValue, roundTrip(orderCodec, orderValue))
        val batchCodec = codecFor(registry, loader, "com.example.Batch")
        assertEquals("02 61 00 00 00 00 00 00 00 07 02 62 00 00 00 02", hex(serialize(batchCodec, batchValue)))
        assertEquals(batchValue, roundTrip(batchCodec, batchValue))
    }

    @Test
    fun `rejects an unsupported record that another processor generates`() {
        compileInRounds(
            handWritten = """
                package com.example

                class Unrelated
            """,
            rounds = listOf(
                mapOf(
                    "Tagged" to """
                        package com.example

                        import io.flinkt.FlinkType

                        @FlinkType
                        data class Tagged(val tags: Set<String>)
                    """,
                ),
            ),
        ).assertFailure("com.example.Tagged.tags: kotlin.collections.Set<kotlin.String> is an unsupported collection or array type")
    }

    @Test
    fun `rejects a cycle that closes through a record generated in a later round`() {
        compileInRounds(
            handWritten = """
                package com.example

                import io.flinkt.FlinkType

                @FlinkType
                data class Head(val id: Long, val tail: Tail)
            """,
            rounds = listOf(
                mapOf(
                    "Tail" to """
                        package com.example

                        import io.flinkt.FlinkType

                        @FlinkType
                        data class Tail(val head: Head)
                    """,
                ),
            ),
        ).assertFailure("forms a recursive cycle")
    }

    @Test
    fun `reports a field type that no round generates`() {
        KspTestSupport.compileSingle(
            """
            package com.example

            import io.flinkt.FlinkType

            @FlinkType
            data class Ghost(val id: Long, val missing: Missing)
            """,
        ).assertFailure("com.example.Ghost.missing:", "couldn't be resolved")
    }

    @Test
    fun `rejects state inherited from a later round's superclass, through an intermediate superclass or a typealias`() {
        // Mid and the alias resolve in round 1, but the class above them only in round 2, so the children wait.
        val result = compileInRounds(
            handWritten = """
                package com.example

                import io.flinkt.FlinkType

                open class Mid : GeneratedStatefulBase()

                @FlinkType
                data class ChildOfMid(val id: Long) : Mid()

                typealias GeneratedAlias = GeneratedStatefulBase

                @FlinkType
                data class ChildViaAlias(val id: Long) : GeneratedAlias()
            """,
            rounds = listOf(
                mapOf(
                    "GeneratedStatefulBase" to """
                        package com.example

                        open class GeneratedStatefulBase {
                            var hidden: Long = 0
                        }
                    """,
                ),
            ),
        ).assertFailure(
            "com.example.ChildOfMid inherits stored state com.example.GeneratedStatefulBase.hidden",
            "com.example.ChildViaAlias inherits stored state com.example.GeneratedStatefulBase.hidden",
        )
        assertEquals(2, result.errors.size, result.errors.joinToString("\n"))
    }

    @Test
    fun `accepts 64 levels of nested records that end in a later round's record`() {
        // Deep63 waits for the generated Deep64, so Deep1 to Deep62, which nest it, wait too: checked in round 1,
        // Deep1 would count Deep63 as the last level.
        val result = compileInRounds(
            handWritten = chain(1 until 64, last = 64),
            rounds = listOf(mapOf("Deep64" to header + "@FlinkType\ndata class Deep64(val id: Long)\n")),
        ).assertSuccess()
        assertTrue(result.errors.isEmpty(), result.errors.joinToString("\n"))

        val loader = result.classLoader()
        val codec = codecFor(TypeRegistry.load(loader), loader, "com.example.Deep1")
        var value: Any = loader.loadClass("com.example.Deep64")
            .getConstructor(Long::class.javaPrimitiveType).newInstance(42L)
        for (i in 63 downTo 1) {
            value = loader.loadClass("com.example.Deep$i").getConstructor(value.javaClass).newInstance(value)
        }
        assertEquals("00 00 00 00 00 00 00 2a", hex(serialize(codec, value)))
        assertEquals(value, roundTrip(codec, value))
    }

    @Test
    fun `rejects 65 levels of nested records that end in a later round's record`() {
        val result = compileInRounds(
            handWritten = chain(1 until 65, last = 65),
            rounds = listOf(mapOf("Deep65" to header + "@FlinkType\ndata class Deep65(val id: Long)\n")),
        ).assertFailure(
            "com.example.Deep1.next: com.example.Deep2 nests 64 levels of records, so com.example.Deep1 nests 65",
        )
        assertEquals(1, result.errors.size, result.errors.joinToString("\n"))
    }

    @Test
    fun `reports a record that nests a field type no round generates`() {
        // Outer waits for Missing too, so it's reported, even where Inner's own diagnostic isn't.
        KspTestSupport.compileSingle(
            """
            package com.example

            import io.flinkt.FlinkType

            @FlinkType
            data class Outer(val inner: Inner)

            @FlinkType
            data class Inner(val id: Long, val missing: Missing)
            """,
        ).assertFailure(
            "com.example.Inner.missing:",
            "com.example.Outer: it nests com.example.Inner, which has a property type that couldn't be resolved",
        )
    }

    @Test
    fun `order keys that a later round's constants supply give the bytes of the same keys in source`() {
        // Pinned's keys are all unresolved in round 1, and Mixed's only one: neither may fall back to constructor order.
        val records = """
            package com.example

            import io.flinkt.FlinkType
            import io.flinkt.PersistedFieldOrder

            @FlinkType
            data class Pinned(
                @property:PersistedFieldOrder(Orders.A) val a: Int,
                @property:PersistedFieldOrder(Orders.B) val b: Int,
            )

            @FlinkType
            data class Mixed(
                @property:PersistedFieldOrder(1) val a: Int,
                @property:PersistedFieldOrder(Orders.B) val b: Int,
            )
        """
        val orders = """
            package com.example

            object Orders {
                const val A: Int = 1
                const val B: Int = 0
            }
        """
        val inSource = KspTestSupport.compile(
            KotlinCompiler.BUILD,
            SourceFile("com/example/Types.kt", records.trimIndent() + "\n"),
            SourceFile("com/example/Orders.kt", orders.trimIndent() + "\n"),
        )
        val generated = compileInRounds(handWritten = records, rounds = listOf(mapOf("Orders" to orders)))

        for ((build, result) in listOf("constants in source" to inSource, "generated constants" to generated)) {
            result.assertSuccess()
            val loader = result.classLoader()
            val registry = TypeRegistry.load(loader)
            for (name in listOf("com.example.Pinned", "com.example.Mixed")) {
                val type = loader.loadClass(name)
                val schema = assertInstanceOf(RecordSchema::class.java, registry.declaration(type)!!.schema)
                assertEquals(listOf("b", "a"), schema.persistedFields.map { it.name }, "$name, $build")
                val value = type.getConstructor(Int::class.javaPrimitiveType, Int::class.javaPrimitiveType).newInstance(1, 2)
                val codec = codecFor(registry, loader, name)
                assertEquals("00 00 00 02 00 00 00 01", hex(serialize(codec, value)), "$name, $build")
                assertEquals(value, roundTrip(codec, value), "$name, $build")
            }
        }
    }

    @Test
    fun `rejects invalid order keys that a later round's constants supply`() {
        val result = compileInRounds(
            handWritten = """
                package com.example

                import io.flinkt.FlinkType
                import io.flinkt.PersistedFieldOrder

                @FlinkType
                data class Event(
                    @property:PersistedFieldOrder(Orders.A) val a: Int,
                    @property:PersistedFieldOrder(Orders.B) val b: Int,
                )
            """,
            rounds = listOf(
                mapOf(
                    "Orders" to """
                        package com.example

                        object Orders {
                            const val A: Int = -1
                            const val B: Int = -1
                        }
                    """,
                ),
            ),
        ).assertFailure(
            "com.example.Event.a has @PersistedFieldOrder(order = -1): an order is a non-negative Int",
            "com.example.Event.b has @PersistedFieldOrder(order = -1), as com.example.Event.a has: each property's order is unique",
        )
        assertEquals(CompilationResult.KSP_ERROR, result.exitCode)
    }

    @Test
    fun `reports an order key that no round resolves, and never emits a layout for its record`() {
        val result = KspTestSupport.compileSingle(
            """
            package com.example

            import io.flinkt.FlinkType
            import io.flinkt.PersistedFieldOrder

            @FlinkType
            data class Event(
                @property:PersistedFieldOrder(Orders.A) val a: Int,
                @property:PersistedFieldOrder(0) val b: Int,
            )
            """,
        ).assertFailure("com.example.Event.a: the order of its @PersistedFieldOrder couldn't be resolved to an Int constant")
        assertEquals(CompilationResult.KSP_ERROR, result.exitCode)
        assertEquals(1, result.errors.size, result.errors.joinToString("\n"))
        assertFalse(File(result.workDir, "ksp/kotlin/com/example/Event_FlinktCodec.kt").exists())
    }

    @Test
    fun `order keys that a later round rebinds give the bytes of the same declarations in source`() {
        // In the first round the imports of generated.A and generated.B don't resolve, and the keys resolve to the
        // package's own A = 0 and B = 1. The explicit imports win once the second round has their targets, as they do
        // for the compiler. The other records were accepted in the first round too, and are found again by name.
        val records = """
            package com.example

            import generated.A
            import generated.B
            import io.flinkt.FlinkType
            import io.flinkt.PersistedFieldOrder

            @FlinkType
            data class Event(
                @property:PersistedFieldOrder(A) val a: Int,
                @property:PersistedFieldOrder(B) val b: Int,
            )

            @FlinkType
            data class Holder(val event: Event, val count: Int)

            class Outer {
                @FlinkType
                data class `2D`(val x: Int)
            }
        """
        val more = listOf(
            SourceFile("com/example/Fallback.kt", "package com.example\n\nconst val A: Int = 0\nconst val B: Int = 1\n"),
            SourceFile("Root.kt", "import io.flinkt.FlinkType\n\n@FlinkType\ndata class Root(val n: Int)\n"),
        )
        val orders = "package generated\n\nconst val A: Int = 1\nconst val B: Int = 0\n"
        val inSource = KspTestSupport.compile(
            KotlinCompiler.BUILD,
            SourceFile("com/example/Types.kt", records.trimIndent() + "\n"),
            SourceFile("generated/Orders.kt", orders),
            *more.toTypedArray(),
        )
        val generated = compileInRounds(handWritten = records, rounds = listOf(mapOf("Orders" to orders)), more = more)

        val int = Int::class.javaPrimitiveType
        for ((build, result) in listOf("constants in source" to inSource, "generated constants" to generated)) {
            result.assertSuccess()
            val loader = result.classLoader()
            val registry = TypeRegistry.load(loader)
            val event = loader.loadClass("com.example.Event")
            val schema = assertInstanceOf(RecordSchema::class.java, registry.declaration(event)!!.schema)
            assertEquals(listOf("b", "a"), schema.persistedFields.map { it.name }, build)
            // The keys that the compiler wrote into Event's class file are generated.A and generated.B, and the
            // persisted order is theirs. This holds for each build on its own, not only as agreement between them.
            val compiledKeys = compiledFieldOrders(result, "com.example.Event")
            assertEquals(mapOf("a" to 1, "b" to 0), compiledKeys, build)
            assertEquals(compiledKeys.entries.sortedBy { it.value }.map { it.key }, schema.persistedFields.map { it.name }, build)
            val eventValue = event.getConstructor(int, int).newInstance(1, 2)
            val eventCodec = codecFor(registry, loader, "com.example.Event")
            assertEquals("00 00 00 02 00 00 00 01", hex(serialize(eventCodec, eventValue)), build)
            assertEquals(eventValue, roundTrip(eventCodec, eventValue), build)

            val holderValue = loader.loadClass("com.example.Holder").getConstructor(event, int).newInstance(eventValue, 3)
            val holderCodec = codecFor(registry, loader, "com.example.Holder")
            assertEquals("00 00 00 02 00 00 00 01 00 00 00 03", hex(serialize(holderCodec, holderValue)), build)
            for ((name, expected) in listOf("com.example.Outer\$2D" to "00 00 00 07", "Root" to "00 00 00 07")) {
                val value = loader.loadClass(name).getConstructor(int).newInstance(7)
                assertEquals(expected, hex(serialize(codecFor(registry, loader, name), value)), "$name, $build")
            }
        }
    }

    @Test
    fun `rejects state inherited from a superclass that a later round rebinds, as for the same declarations in source`() {
        // In the first round Base is the stateless defaults.Base of the star import, and Event is valid. The package's
        // own Base, which the second round generates, wins over it and has a field.
        val records = """
            package com.example

            import defaults.*
            import io.flinkt.FlinkType

            @FlinkType
            data class Event(val id: Int) : Base()
        """
        val more = listOf(SourceFile("defaults/Base.kt", "package defaults\n\nopen class Base\n"))
        val base = "package com.example\n\nopen class Base {\n    var score: Int = 0\n}\n"
        val inSource = KspTestSupport.compile(
            KotlinCompiler.BUILD,
            SourceFile("com/example/Types.kt", records.trimIndent() + "\n"),
            SourceFile("com/example/Base.kt", base),
            *more.toTypedArray(),
        )
        val generated = compileInRounds(handWritten = records, rounds = listOf(mapOf("Base" to base)), more = more)

        for (result in listOf(inSource, generated)) {
            result.assertFailure(
                "com.example.Event inherits stored state com.example.Base.score from com.example.Base, which " +
                    "wouldn't survive a restore",
            )
            assertEquals(CompilationResult.KSP_ERROR, result.exitCode)
            assertEquals(1, result.errors.size, result.errors.joinToString("\n"))
            assertFalse(File(result.workDir, "ksp/kotlin/com/example").exists())
        }
    }

    @Test
    fun `rejects a field order whose class a later round leaves without @FlinkType, as for the same declarations in source`() {
        // In the first round FT is the star import's defaults.FT, an alias of @FlinkType, so both field orders have a
        // record to order: Event is accepted, and Waiting waits for Later. The package's own FT, which the second
        // round generates, wins over the star import's and isn't Flinkt's.
        val records = """
            package com.example

            import defaults.*
            import io.flinkt.PersistedFieldOrder

            @FT
            data class Event(@property:PersistedFieldOrder(0) val x: Int)

            @FT
            data class Waiting(@property:PersistedFieldOrder(0) val later: Later)
        """
        val more = listOf(SourceFile("defaults/FT.kt", "package defaults\n\ntypealias FT = io.flinkt.FlinkType\n"))
        val late = """
            package com.example

            annotation class FT

            @io.flinkt.FlinkType
            data class Later(val n: Int)
        """
        val inSource = KspTestSupport.compile(
            KotlinCompiler.BUILD,
            SourceFile("com/example/Types.kt", records.trimIndent() + "\n"),
            SourceFile("com/example/Late.kt", late.trimIndent() + "\n"),
            *more.toTypedArray(),
        )
        val generated = compileInRounds(handWritten = records, rounds = listOf(mapOf("Late" to late)), more = more)

        for ((build, result) in listOf("in source" to inSource, "generated" to generated)) {
            result.assertFailure(
                "@PersistedFieldOrder is on com.example.Event.x, and com.example.Event isn't a @FlinkType",
                "@PersistedFieldOrder is on com.example.Waiting.later, and com.example.Waiting isn't a @FlinkType",
            )
            assertEquals(CompilationResult.KSP_ERROR, result.exitCode, build)
            assertEquals(2, result.errors.size, "$build:\n" + result.errors.joinToString("\n"))
            assertFalse(File(result.workDir, "ksp/kotlin/com/example").exists(), build)
        }
    }

    @Test
    fun `annotations that a later round rebinds to Flinkt's give the bytes of the same declarations in source`() {
        // In the first round FT and PO are the star import's annotations, which aren't Flinkt's, so Event is no record
        // and KSP has no reason to offer it again. The package's own FT and PO, which the second round generates, win
        // over them and are aliases of @FlinkType and @PersistedFieldOrder.
        val records = """
            package com.example

            import defaults.*

            @FT
            data class Event(@property:PO(1) val a: Int, @property:PO(0) val b: Int)
        """
        val more = listOf(
            SourceFile(
                "defaults/Annotations.kt",
                "package defaults\n\nannotation class FT\n\nannotation class PO(val order: Int)\n",
            ),
        )
        val aliases = "package com.example\n\n" +
            "typealias FT = io.flinkt.FlinkType\n\ntypealias PO = io.flinkt.PersistedFieldOrder\n"
        val inSource = KspTestSupport.compile(
            KotlinCompiler.BUILD,
            SourceFile("com/example/Types.kt", records.trimIndent() + "\n"),
            SourceFile("com/example/Aliases.kt", aliases),
            *more.toTypedArray(),
        )
        val generated = compileInRounds(handWritten = records, rounds = listOf(mapOf("Aliases" to aliases)), more = more)

        val int = Int::class.javaPrimitiveType
        for ((build, result) in listOf("aliases in source" to inSource, "generated aliases" to generated)) {
            result.assertSuccess()
            val loader = result.classLoader()
            val registry = TypeRegistry.load(loader)
            val event = loader.loadClass("com.example.Event")
            val declaration = checkNotNull(registry.declaration(event)) { "Event isn't registered, $build" }
            val schema = assertInstanceOf(RecordSchema::class.java, declaration.schema)
            assertEquals(listOf("b", "a"), schema.persistedFields.map { it.name }, build)
            val value = event.getConstructor(int, int).newInstance(1, 2)
            val codec = codecFor(registry, loader, "com.example.Event")
            assertEquals("00 00 00 02 00 00 00 01", hex(serialize(codec, value)), build)
            assertEquals(value, roundTrip(codec, value), build)
        }
    }

    @Test
    fun `validates a declaration that a later round rebinds to Flinkt's annotations, as for the same declarations in source`() {
        // As above, but neither declaration is one that the annotations it gains allow.
        val records = """
            package com.example

            import defaults.*

            @FT
            class NotData(val id: Long)

            data class Plain(@property:PO(0) val x: Int)
        """
        val more = listOf(
            SourceFile(
                "defaults/Annotations.kt",
                "package defaults\n\nannotation class FT\n\nannotation class PO(val order: Int)\n",
            ),
        )
        val aliases = "package com.example\n\n" +
            "typealias FT = io.flinkt.FlinkType\n\ntypealias PO = io.flinkt.PersistedFieldOrder\n"
        val inSource = KspTestSupport.compile(
            KotlinCompiler.BUILD,
            SourceFile("com/example/Types.kt", records.trimIndent() + "\n"),
            SourceFile("com/example/Aliases.kt", aliases),
            *more.toTypedArray(),
        )
        val generated = compileInRounds(handWritten = records, rounds = listOf(mapOf("Aliases" to aliases)), more = more)

        for ((build, result) in listOf("aliases in source" to inSource, "generated aliases" to generated)) {
            result.assertFailure(
                "com.example.NotData isn't a data class",
                "@PersistedFieldOrder is on com.example.Plain.x, and com.example.Plain isn't a @FlinkType",
            )
            assertEquals(CompilationResult.KSP_ERROR, result.exitCode, build)
            assertEquals(2, result.errors.size, "$build:\n" + result.errors.joinToString("\n"))
        }
    }

    @Test
    fun `a field order that is known waits for its class's annotation, which a later round generates as an alias`() {
        val result = compileInRounds(
            handWritten = """
                package com.example

                import io.flinkt.PersistedFieldOrder

                @FT
                data class Event(
                    @property:PersistedFieldOrder(1) val a: Int,
                    @property:PersistedFieldOrder(0) val b: Int,
                )
            """,
            rounds = listOf(
                mapOf("Unrelated" to "package com.example\n\nclass Unrelated\n"),
                mapOf("Aliases" to "package com.example\n\ntypealias FT = io.flinkt.FlinkType\n"),
            ),
        ).assertSuccess()

        val loader = result.classLoader()
        val registry = TypeRegistry.load(loader)
        val event = loader.loadClass("com.example.Event")
        val schema = assertInstanceOf(RecordSchema::class.java, registry.declaration(event)!!.schema)
        assertEquals(listOf("b", "a"), schema.persistedFields.map { it.name })
        val value = event.getConstructor(Int::class.javaPrimitiveType, Int::class.javaPrimitiveType).newInstance(1, 2)
        val codec = codecFor(registry, loader, "com.example.Event")
        assertEquals("00 00 00 02 00 00 00 01", hex(serialize(codec, value)))
        assertEquals(value, roundTrip(codec, value))
    }

    @Test
    fun `checks a known field order's target once its class's annotation resolves`() {
        // @FT turns out to be @FlinkType and @Other doesn't, so each order is checked as on any class of that kind.
        val result = compileInRounds(
            handWritten = """
                package com.example

                import io.flinkt.PersistedFieldOrder

                @Other
                data class Plain(@property:PersistedFieldOrder(0) val x: Int)

                @FT
                data class Body(@property:PersistedFieldOrder(0) val id: Long) {
                    @PersistedFieldOrder(1)
                    val display: String get() = "#${'$'}id"
                }
            """,
            rounds = listOf(
                mapOf(
                    "Aliases" to """
                        package com.example

                        typealias FT = io.flinkt.FlinkType

                        annotation class Other
                    """,
                ),
            ),
        ).assertFailure(
            "@PersistedFieldOrder is on com.example.Plain.x, and com.example.Plain isn't a @FlinkType",
            "@PersistedFieldOrder is on com.example.Body.display, which isn't a primary-constructor property",
        )
        assertEquals(CompilationResult.KSP_ERROR, result.exitCode)
        assertEquals(2, result.errors.size, result.errors.joinToString("\n"))
    }

    @Test
    fun `reports a known field order whose class has an annotation that no round resolves`() {
        val result = KspTestSupport.compileSingle(
            """
            package com.example

            import io.flinkt.PersistedFieldOrder

            @Missing
            data class Plain(@property:PersistedFieldOrder(0) val x: Int)
            """,
        ).assertFailure(
            "com.example.Plain.x: an annotation on com.example.Plain couldn't be resolved, so it can't be told from " +
                "the @FlinkType that a property with @PersistedFieldOrder needs on its class",
        )
        assertEquals(CompilationResult.KSP_ERROR, result.exitCode)
        assertEquals(1, result.errors.size, result.errors.joinToString("\n"))
    }

    @Test
    fun `an annotation through a typealias that a later round generates counts as the annotation it names`() {
        // The first two rounds can't tell that @FT is @FlinkType or that @PO is @PersistedFieldOrder: the aliases
        // come in the third, so every declaration that waits for them is deferred twice. @Marker turns out to be
        // neither, on a record that was emitted before it resolved and on a property that waited for it.
        val result = compileInRounds(
            handWritten = """
                package com.example

                import io.flinkt.FlinkType

                @FT
                data class Hidden(val x: Long)

                @FlinkType
                @Marker
                data class Marked(@property:Marker val id: Long)

                @FlinkType
                data class Holder(val hidden: Hidden, val count: Int)

                @FlinkType
                data class Outer(val holder: Holder)

                @FlinkType
                data class Pinned(@property:PO(1) val a: Int, @property:PO(0) val b: Int)

                // Without a use-site target, the annotation is on the property only once its type resolves.
                @FT
                data class Unqualified(@PO(1) val a: Int, @PO(0) val b: Int)

                @FlinkType
                data class UnqualifiedKnown(@PO(1) val a: Int, @PO(0) val b: Int)
            """,
            rounds = listOf(
                mapOf("Unrelated" to "package com.example\n\nclass Unrelated\n"),
                mapOf(
                    "Aliases" to """
                        package com.example

                        typealias FT = io.flinkt.FlinkType
                        typealias PO = io.flinkt.PersistedFieldOrder

                        annotation class Marker
                    """,
                ),
            ),
        ).assertSuccess()

        val loader = result.classLoader()
        val registry = TypeRegistry.load(loader)
        val marked = loader.loadClass("com.example.Marked").getConstructor(Long::class.javaPrimitiveType).newInstance(5L)
        assertEquals("00 00 00 00 00 00 00 05", hex(serialize(codecFor(registry, loader, "com.example.Marked"), marked)))
        val hidden = loader.loadClass("com.example.Hidden")
        val holder = loader.loadClass("com.example.Holder")
        val holderValue = holder.getConstructor(hidden, Int::class.javaPrimitiveType)
            .newInstance(hidden.getConstructor(Long::class.javaPrimitiveType).newInstance(7L), 2)
        val outerValue = loader.loadClass("com.example.Outer").getConstructor(holder).newInstance(holderValue)
        val outerCodec = codecFor(registry, loader, "com.example.Outer")
        assertEquals("00 00 00 00 00 00 00 07 00 00 00 02", hex(serialize(outerCodec, outerValue)))
        assertEquals(outerValue, roundTrip(outerCodec, outerValue))

        // Order 0 is b, so b comes first.
        for (name in listOf("com.example.Pinned", "com.example.Unqualified", "com.example.UnqualifiedKnown")) {
            val value = loader.loadClass(name)
                .getConstructor(Int::class.javaPrimitiveType, Int::class.javaPrimitiveType).newInstance(1, 2)
            val codec = codecFor(registry, loader, name)
            assertEquals("00 00 00 02 00 00 00 01", hex(serialize(codec, value)), name)
            assertEquals(value, roundTrip(codec, value), name)
        }
    }

    @Test
    fun `validates a declaration whose annotation is a typealias that a later round generates`() {
        val result = compileInRounds(
            handWritten = """
                package com.example

                @FT
                class NotData(val id: Long)

                data class Plain(@property:PO(0) val x: Int)

                @FT
                data class Body(@property:PO(0) val id: Long) {
                    @PO(1)
                    val display: String get() = "#${'$'}id"
                }

                fun local() {
                    @FT
                    data class Local(val id: Long)
                }
            """,
            rounds = listOf(
                mapOf(
                    "Aliases" to """
                        package com.example

                        typealias FT = io.flinkt.FlinkType
                        typealias PO = io.flinkt.PersistedFieldOrder
                    """,
                ),
            ),
        ).assertFailure(
            "com.example.NotData isn't a data class",
            "@PersistedFieldOrder is on com.example.Plain.x, and com.example.Plain isn't a @FlinkType",
            "@PersistedFieldOrder is on com.example.Body.display, which isn't a primary-constructor property",
            "@FlinkType can't be applied to local class Local",
        )
        assertEquals(CompilationResult.KSP_ERROR, result.exitCode)
        assertEquals(4, result.errors.size, result.errors.joinToString("\n"))
    }

    @Test
    fun `reports an annotation that no round resolves, on a record's property and on its field's type`() {
        // Either may be an alias of one of Flinkt's annotations, so neither record gets a codec without it.
        val result = KspTestSupport.compileSingle(
            """
            package com.example

            import io.flinkt.FlinkType

            @FlinkType
            data class Tagged(@property:Missing(0) val a: Int, val b: Int)

            @Unknown
            data class Marked(val x: Long)

            @FlinkType
            data class HoldsMarked(val marked: Marked)
            """,
        ).assertFailure(
            "com.example.Tagged.a: an annotation on it couldn't be resolved, so it can't be told from @PersistedFieldOrder",
            "com.example.HoldsMarked.marked: com.example.Marked has an annotation that couldn't be resolved, so it " +
                "can't be told from @FlinkType",
        )
        assertEquals(CompilationResult.KSP_ERROR, result.exitCode)
        assertFalse(File(result.workDir, "ksp/kotlin/com/example").exists())
    }

    /**
     * The `@PersistedFieldOrder` keys that the compiler wrote into [binaryName]'s class file, by property name. The
     * annotation is `BINARY`, so reflection can't read it. Kotlin writes a property's annotations on its synthetic
     * `get<Name>$annotations()` method.
     */
    private fun compiledFieldOrders(result: CompilationResult, binaryName: String): Map<String, Int> {
        val classFile = File(result.classesDir, binaryName.replace('.', '/') + ".class")
        val node = ClassNode().also { ClassReader(classFile.readBytes()).accept(it, 0) }
        return node.methods.filter { it.name.startsWith("get") && it.name.endsWith("\$annotations") }.mapNotNull { method ->
            val order = method.invisibleAnnotations.orEmpty()
                .singleOrNull { it.desc == "Lio/flinkt/PersistedFieldOrder;" } ?: return@mapNotNull null
            val property = method.name.removePrefix("get").removeSuffix("\$annotations").replaceFirstChar { it.lowercase() }
            property to order.values[order.values.indexOf("order") + 1] as Int
        }.toMap()
    }

    private val header = "package com.example\n\nimport io.flinkt.FlinkType\n\n"

    /** `Deep<i>` for each of [levels], each holding the next, the last holding `Deep<last>`. */
    private fun chain(levels: IntRange, last: Int): String = header + levels.joinToString("") { i ->
        "@FlinkType\ndata class Deep$i(val next: Deep${if (i == levels.last) last else i + 1})\n\n"
    }

    /**
     * Compiles [handWritten] and [more] with Flinkt's processor and [RoundGeneratingProcessorProvider], which
     * generates the sources of `rounds[n]`, by file name, in its round `n + 1`.
     */
    private fun compileInRounds(
        handWritten: String,
        rounds: List<Map<String, String>>,
        more: List<SourceFile> = emptyList(),
    ): CompilationResult {
        val roundSources = tempDir.resolve("rounds").toFile()
        for ((index, sources) in rounds.withIndex()) {
            val dir = File(roundSources, (index + 1).toString()).apply { mkdirs() }
            for ((name, code) in sources) File(dir, "$name.kt").writeText(code.trimIndent() + "\n")
        }
        val services = tempDir.resolve("services").toFile()
        File(services, "META-INF/services/com.google.devtools.ksp.processing.SymbolProcessorProvider")
            .apply { parentFile.mkdirs() }
            .writeText(RoundGeneratingProcessorProvider::class.java.name + "\n")
        val testClasses = File(RoundGeneratingProcessorProvider::class.java.protectionDomain.codeSource.location.toURI())

        return KotlinCompilation(
            kspProcessorClasspath = KspTestSupport.processorClasspath + testClasses + services,
            kspProcessorOptions = mapOf(RoundGeneratingProcessorProvider.OPTION to roundSources.path),
        ).compile(SourceFile("com/example/Types.kt", handWritten.trimIndent() + "\n"), *more.toTypedArray())
    }
}
