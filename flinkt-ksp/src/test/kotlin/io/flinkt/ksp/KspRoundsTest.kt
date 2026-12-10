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
