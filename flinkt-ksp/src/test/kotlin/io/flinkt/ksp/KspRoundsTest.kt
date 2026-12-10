package io.flinkt.ksp

import io.flinkt.ksp.KspTestSupport.codecFor
import io.flinkt.ksp.KspTestSupport.hex
import io.flinkt.ksp.KspTestSupport.roundTrip
import io.flinkt.ksp.KspTestSupport.serialize
import io.flinkt.registry.TypeRegistry
import io.flinkt.testing.compile.CompilationResult
import io.flinkt.testing.compile.KotlinCompilation
import io.flinkt.testing.compile.SourceFile
import java.io.File
import java.nio.file.Path
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir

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

    private val header = "package com.example\n\nimport io.flinkt.FlinkType\n\n"

    /** `Deep<i>` for each of [levels], each holding the next, the last holding `Deep<last>`. */
    private fun chain(levels: IntRange, last: Int): String = header + levels.joinToString("") { i ->
        "@FlinkType\ndata class Deep$i(val next: Deep${if (i == levels.last) last else i + 1})\n\n"
    }

    /**
     * Compiles [handWritten] with Flinkt's processor and [RoundGeneratingProcessorProvider], which generates the
     * sources of `rounds[n]`, by file name, in its round `n + 1`.
     */
    private fun compileInRounds(handWritten: String, rounds: List<Map<String, String>>): CompilationResult {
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
        ).compile(SourceFile("com/example/Types.kt", handWritten.trimIndent() + "\n"))
    }
}
