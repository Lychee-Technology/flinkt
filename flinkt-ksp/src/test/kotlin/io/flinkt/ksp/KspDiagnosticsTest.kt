package io.flinkt.ksp

import io.flinkt.ksp.KspTestSupport.compile
import io.flinkt.ksp.KspTestSupport.compileSingle
import io.flinkt.testing.compile.CompilationResult
import io.flinkt.testing.compile.KotlinCompilation
import io.flinkt.testing.compile.KotlinCompiler
import io.flinkt.testing.compile.Origin
import io.flinkt.testing.compile.SourceFile
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.Arguments
import org.junit.jupiter.params.provider.EnumSource
import org.junit.jupiter.params.provider.MethodSource

/**
 * Negative KSP compile tests covering every error row of the persisted-state rule table and every unsupported
 * declaration and field type in the first slice.
 */
class KspDiagnosticsTest {
    @ParameterizedTest
    @EnumSource(KotlinCompiler::class)
    fun `the property diagnostic fixtures are legal Kotlin without the processor`(compiler: KotlinCompiler) {
        // So a failure with the processor can only be the processor's.
        val result = KotlinCompilation(compiler).compile(SourceFile(PROPERTY_FIXTURES_PATH, PROPERTY_FIXTURES))
            .assertSuccess()
        assertTrue(result.errors.isEmpty(), result.errors.joinToString("\n"))
    }

    /**
     * #11: an unsupported declaration fails "with a diagnostic naming the declaration, the property and the type, as
     * in `Bad.value: UnsupportedType`", which covers every error row of its table. Each case's type is the one its
     * fixture declares. One KSP error has to hold all of it, and the wording and punctuation are free. KSP analyzes
     * the source with the same pinned KSP2 under both compilers, which then compile what it generated.
     */
    @ParameterizedTest(name = "{0}: {1}")
    @MethodSource("propertyCases")
    fun `a property's diagnostic names its declaration, the property, and its type`(
        compiler: KotlinCompiler,
        case: PropertyCase,
    ) {
        val result = propertyFixtureResults.getOrPut(compiler) {
            val failed = compileSingle(PROPERTY_FIXTURES, compiler, PROPERTY_FIXTURES_PATH).assertFailure("[ksp]")
            assertEquals(CompilationResult.KSP_ERROR, failed.exitCode)
            assertAllKspErrors(failed)
            failed
        }

        val named = result.errors.filter { case.owner.containsMatchIn(it.message) && case.property.containsMatchIn(it.message) }
        assertTrue(
            named.isNotEmpty(),
            "No KSP error names ${case.declaration} and ${case.propertyName}.\nActual errors:\n" +
                result.errors.joinToString("\n") { "  $it" },
        )
        val checks = listOfNotNull(
            "the type ${case.type}" to case.typeToken,
            "the reason (${case.reason.pattern})" to case.reason,
            case.remedy?.let { "the remedy (${it.pattern})" to it },
        )
        assertTrue(
            named.any { error -> checks.all { (_, regex) -> regex.containsMatchIn(error.message) } },
            "No KSP error about $case holds all of it.\n" + named.joinToString("\n") { error ->
                val missing = checks.filterNot { (_, regex) -> regex.containsMatchIn(error.message) }.map { it.first }
                "  $error\n    missing: ${missing.joinToString()}"
            },
        )
    }

    @Test
    fun `rejects body properties with backing fields, lateinit, delegated properties, and inherited state`() {
        val code = """
            package com.example

            import io.flinkt.FlinkType
            import kotlin.properties.Delegates

            @FlinkType
            data class BodyVal(val id: Long) {
                val createdAt: Long = 1L
            }

            @FlinkType
            data class BodyVar(val id: Long) {
                var count: Int = 0
            }

            @FlinkType
            data class BodyLateinit(val id: Long) {
                lateinit var tag: String
            }

            @FlinkType
            data class DelegatedLazy(val id: Long) {
                val cached: String by lazy { id.toString() }
            }

            @FlinkType
            data class DelegatedObservable(val id: Long) {
                var observed: Int by Delegates.observable(0) { _, _, _ -> }
            }

            open class StatefulBase(val baseId: Long)

            @FlinkType
            data class InheritsCtorState(val id: Long) : StatefulBase(1L)

            abstract class BodyStatefulBase {
                val baseCreated: Long = 1L
            }

            @FlinkType
            data class InheritsBodyState(val id: Long) : BodyStatefulBase()
        """.trimIndent()

        val result = compileSingle(code).assertFailure("backing field", "delegated", "inherits stored state")
        assertEquals(CompilationResult.KSP_ERROR, result.exitCode)
        assertAllKspErrors(result)

        assertErrorContaining(result, "com.example.BodyVal.createdAt", "backing field", "computed getter", "primary-constructor property")
        assertErrorContaining(result, "com.example.BodyVar.count", "backing field", "computed getter", "primary-constructor property")
        assertErrorContaining(result, "com.example.BodyLateinit.tag", "backing field", "computed getter", "primary-constructor property")
        assertErrorContaining(result, "com.example.DelegatedLazy.cached", "delegated property")
        assertErrorContaining(result, "com.example.DelegatedObservable.observed", "delegated property")
        assertErrorContaining(result, "com.example.InheritsCtorState", "com.example.StatefulBase.baseId")
        assertErrorContaining(result, "com.example.InheritsBodyState", "com.example.BodyStatefulBase.baseCreated")
    }

    @Test
    fun `tells a member extension property from the constructor property of its name`() {
        // Each extension shares its name with a constructor property, which it must not stand in for.
        val code = """
            package com.example

            import io.flinkt.FlinkType
            import io.flinkt.PersistedFieldOrder

            @FlinkType
            data class DelegatedExtension(val cached: Long) {
                val String.cached: Int by lazy { 1 }
            }

            @FlinkType
            data class OrderedExtension(val id: Long) {
                @PersistedFieldOrder(order = 0)
                val String.id: Int get() = length
            }
        """.trimIndent()

        val result = compileSingle(code).assertFailure("delegated property", "@PersistedFieldOrder")
        assertEquals(CompilationResult.KSP_ERROR, result.exitCode)
        assertErrorContaining(result, "com.example.DelegatedExtension.cached is a delegated property")
        assertErrorContaining(
            result,
            "@PersistedFieldOrder is on com.example.OrderedExtension.id, which isn't a primary-constructor property",
        )
        assertEquals(2, result.errors.size, result.errors.joinToString("\n"))
    }

    @Test
    fun `tells a property with context parameters from the constructor property of its name`() {
        // Kotlin allows neither a backing field nor a delegate on such a property, so only a field order can be wrong.
        val code = """
            package com.example

            import io.flinkt.FlinkType
            import io.flinkt.PersistedFieldOrder

            @FlinkType
            data class OrderedContextual(var id: Long) {
                @PersistedFieldOrder(order = 0)
                context(s: String) val id: Int get() = s.length
            }
        """.trimIndent()

        val result = compileSingle(code).assertFailure(
            "@PersistedFieldOrder is on com.example.OrderedContextual.id, which isn't a primary-constructor property",
        )
        assertEquals(CompilationResult.KSP_ERROR, result.exitCode)
        assertEquals(1, result.errors.size, result.errors.joinToString("\n"))
    }

    @Test
    fun `rejects a @FlinkType class that is local to a function, and a field order in one`() {
        val code = """
            package com.example

            import io.flinkt.FlinkType
            import io.flinkt.PersistedFieldOrder

            fun main() {
                @FlinkType
                data class Local(val id: Long)

                data class Unannotated(@property:PersistedFieldOrder(order = 0) val id: Long)
            }
        """.trimIndent()

        val result = compileSingle(code).assertFailure("local class")
        assertEquals(CompilationResult.KSP_ERROR, result.exitCode)
        assertErrorContaining(
            result,
            "@FlinkType can't be applied to local class Local",
            "Declare it at the top level or nested in a class",
        )
        assertErrorContaining(result, "@PersistedFieldOrder is on", "Unannotated", "isn't a @FlinkType")
        assertEquals(2, result.errors.size, result.errors.joinToString("\n"))
    }

    @Test
    fun `rejects state inherited through a typealias, directly or through an intermediate superclass`() {
        val code = """
            package com.example

            import io.flinkt.FlinkType

            open class StatefulBase(val hidden: Long)

            typealias BaseAlias = StatefulBase
            typealias BaseAliasAlias = BaseAlias

            @FlinkType
            data class ChildViaAlias(val id: Long) : BaseAlias(1L)

            open class MidBase : BaseAliasAlias(1L)

            @FlinkType
            data class GrandChildViaAlias(val id: Long) : MidBase()

            abstract class VarBase {
                var counter: Int = 0
            }

            typealias VarBaseAlias = VarBase

            @FlinkType
            data class ValOnlyOverVar(val id: Long) : VarBaseAlias()
        """.trimIndent()

        val result = compileSingle(code).assertFailure("inherits stored state")
        assertEquals(CompilationResult.KSP_ERROR, result.exitCode)
        assertAllKspErrors(result)
        assertErrorContaining(result, "com.example.ChildViaAlias inherits stored state com.example.StatefulBase.hidden")
        assertErrorContaining(result, "com.example.GrandChildViaAlias inherits stored state com.example.StatefulBase.hidden")
        assertErrorContaining(result, "com.example.ValOnlyOverVar inherits stored state com.example.VarBase.counter")
        assertEquals(3, result.errors.size, result.errors.joinToString("\n"))
    }

    @Test
    fun `reports a superclass's supertype that doesn't resolve, through a typealias too`() {
        val code = """
            package com.example

            import io.flinkt.FlinkType

            typealias MissingAlias = MissingBase

            @FlinkType
            data class ChildMissingAlias(val id: Long) : MissingAlias()

            open class Mid : MissingGrandBase()

            @FlinkType
            data class ChildOfMid(val id: Long) : Mid()
        """.trimIndent()

        val result = compileSingle(code).assertFailure("couldn't be resolved")
        assertErrorContaining(result, "com.example.ChildMissingAlias: its supertype", "couldn't be resolved")
        assertErrorContaining(
            result,
            "com.example.ChildOfMid: its superclass com.example.Mid's supertype",
            "couldn't be resolved",
        )
        assertEquals(CompilationResult.KSP_ERROR, result.exitCode)
    }

    @Test
    fun `rejects inaccessible constructors, properties, and classes`() {
        val code = """
            package com.example

            import io.flinkt.FlinkType

            @FlinkType
            data class PrivateCtor private constructor(val id: Long)

            @FlinkType
            data class PrivateProp(private val secret: String)

            @FlinkType
            private data class PrivateClass(val id: Long)

            private class PrivateOuter {
                @FlinkType
                data class NestedInPrivate(val id: Long)
            }

            open class OpenOuter {
                @FlinkType
                protected data class ProtectedNested(val id: Long)
            }
        """.trimIndent()

        val result = compileSingle(code).assertFailure("private")
        assertEquals(CompilationResult.KSP_ERROR, result.exitCode)
        assertAllKspErrors(result)

        assertErrorContaining(result, "com.example.PrivateCtor", "private primary constructor")
        assertErrorContaining(result, "com.example.PrivateProp.secret", "private getter")
        assertErrorContaining(result, "com.example.PrivateClass", "is private")
        assertErrorContaining(result, "com.example.PrivateOuter.NestedInPrivate", "PrivateOuter", "is private")
        assertErrorContaining(result, "com.example.OpenOuter.ProtectedNested", "is protected")
    }

    @Test
    fun `rejects declarations that aren't non-generic data classes`() {
        val code = """
            package com.example

            import io.flinkt.FlinkType

            @FlinkType
            class PlainClass(val id: Long)

            @FlinkType
            enum class Color { RED, GREEN }

            @FlinkType
            sealed interface Event

            @FlinkType
            sealed class SealedBase

            @FlinkType
            @JvmInline
            value class UserId(val value: Long)

            @FlinkType
            object PlainObj

            @FlinkType
            data object DataObj

            @FlinkType
            interface SomeInterface

            @FlinkType
            annotation class SomeAnnotation

            @FlinkType
            data class Envelope<T>(val payload: T)
        """.trimIndent()

        val result = compileSingle(code).assertFailure("data class")
        assertEquals(CompilationResult.KSP_ERROR, result.exitCode)
        assertAllKspErrors(result)

        assertErrorContaining(result, "com.example.PlainClass", "isn't a data class")
        assertErrorContaining(result, "com.example.Color", "enum")
        assertErrorContaining(result, "com.example.Event", "sealed")
        assertErrorContaining(result, "com.example.SealedBase", "sealed")
        assertErrorContaining(result, "com.example.UserId", "value class")
        assertErrorContaining(result, "com.example.PlainObj", "object")
        assertErrorContaining(result, "com.example.DataObj", "object")
        assertErrorContaining(result, "com.example.SomeInterface", "interface")
        assertErrorContaining(result, "com.example.SomeAnnotation", "annotation class")
        assertErrorContaining(result, "com.example.Envelope<T>", "generic")
    }

    @Test
    fun `rejects every unsupported field type naming declaration, property, and type`() {
        val code = """
            package com.example

            import io.flinkt.FlinkType
            import java.math.BigDecimal
            import java.util.UUID

            typealias MaybeName = String?

            @FlinkType
            data class Address(val city: String)

            data class Unannotated(val x: Int)

            @JvmInline
            value class UserId(val value: Long)

            enum class Color { RED }

            sealed interface Event

            data object Shutdown

            @FlinkType
            data class Envelope<T>(val payload: T)

            @FlinkType
            data class BadFields(
                val nullableInt: Int?,
                val nullableString: String?,
                val nullableAddress: Address?,
                val nullableAlias: MaybeName,
                val listField: List<String>,
                val mapField: Map<String, Long>,
                val mutableListField: MutableList<String>,
                val mutableMapField: MutableMap<String, Long>,
                val setField: Set<Int>,
                val collectionField: Collection<String>,
                val iterableField: Iterable<String>,
                val arrayField: Array<String>,
                val intArrayField: IntArray,
                val valueClassField: UserId,
                val enumField: Color,
                val sealedField: Event,
                val objectField: Shutdown,
                val genericField: Envelope<String>,
                val unannotatedField: Unannotated,
                val uuidField: UUID,
                val decimalField: BigDecimal,
                val anyField: Any,
            )
        """.trimIndent()

        val result = compileSingle(code).assertFailure("BadFields")
        assertEquals(CompilationResult.KSP_ERROR, result.exitCode)
        assertAllKspErrors(result)

        val expectedFields = listOf(
            "com.example.BadFields.nullableInt: kotlin.Int?" to "nullable",
            "com.example.BadFields.nullableString: kotlin.String?" to "nullable",
            "com.example.BadFields.nullableAddress: com.example.Address?" to "nullable",
            "com.example.BadFields.nullableAlias: kotlin.String?" to "nullable",
            "com.example.BadFields.listField: kotlin.collections.List<kotlin.String>" to "collections",
            "com.example.BadFields.mapField: kotlin.collections.Map<kotlin.String, kotlin.Long>" to "collections",
            "com.example.BadFields.mutableListField: kotlin.collections.MutableList<kotlin.String>" to "collection",
            "com.example.BadFields.mutableMapField: kotlin.collections.MutableMap<kotlin.String, kotlin.Long>" to "collection",
            "com.example.BadFields.setField: kotlin.collections.Set<kotlin.Int>" to "collection",
            "com.example.BadFields.collectionField: kotlin.collections.Collection<kotlin.String>" to "collection",
            "com.example.BadFields.iterableField: kotlin.collections.Iterable<kotlin.String>" to "collection",
            "com.example.BadFields.arrayField: kotlin.Array<kotlin.String>" to "array",
            "com.example.BadFields.intArrayField: kotlin.IntArray" to "array",
            "com.example.BadFields.valueClassField: com.example.UserId" to "value class",
            "com.example.BadFields.enumField: com.example.Color" to "enum",
            "com.example.BadFields.sealedField: com.example.Event" to "sealed",
            "com.example.BadFields.objectField: com.example.Shutdown" to "object",
            "com.example.BadFields.genericField: com.example.Envelope<kotlin.String>" to "generic",
            "com.example.BadFields.unannotatedField: com.example.Unannotated" to "@FlinkType",
            "com.example.BadFields.uuidField: java.util.UUID" to "@FlinkType",
            "com.example.BadFields.decimalField: java.math.BigDecimal" to "@FlinkType",
            "com.example.BadFields.anyField: kotlin.Any" to "@FlinkType",
        )
        for ((prefix, reason) in expectedFields) {
            assertErrorContaining(result, prefix, reason)
        }
    }

    @Test
    fun `rejects recursive @FlinkType data classes directly and mutually`() {
        val code = """
            package com.example

            import io.flinkt.FlinkType

            @FlinkType
            data class DirectLoop(val next: DirectLoop)

            @FlinkType
            data class NodeA(val b: NodeB)

            @FlinkType
            data class NodeB(val a: NodeA)
        """.trimIndent()

        val result = compileSingle(code).assertFailure("recursive cycle")
        assertEquals(CompilationResult.KSP_ERROR, result.exitCode)
        assertAllKspErrors(result)

        assertErrorContaining(result, "com.example.DirectLoop.next", "com.example.DirectLoop -> com.example.DirectLoop")
        assertErrorContaining(result, "com.example.NodeA.b", "com.example.NodeA -> com.example.NodeB -> com.example.NodeA")
        assertErrorContaining(result, "com.example.NodeB.a", "com.example.NodeB -> com.example.NodeA -> com.example.NodeB")
    }

    @Test
    fun `rejects a recursive ring of any length, longer than the nesting budget included`() {
        // A ring of 65 reaches its start only past 64 levels, and one of 200 far past them.
        val code = "package com.example\n\nimport io.flinkt.FlinkType\n\n" + ring("Ring", 65) + ring("Long", 200)

        val result = compileSingle(code).assertFailure("recursive cycle")
        assertAllKspErrors(result)

        for ((prefix, size) in listOf("Ring" to 65, "Long" to 200)) {
            for (i in 0 until size) {
                val cycle = (0..size).joinToString(" -> ") { "com.example.$prefix${(i + it) % size}" }
                assertErrorContaining(result, "com.example.$prefix$i.next", "($cycle)")
            }
        }
        assertEquals(265, result.errors.size, result.errors.joinToString("\n"))
    }

    @Test
    fun `finds a short cycle that a long branch reaches first`() {
        // From Root, the walk reaches X through 61 records on Hub.long before it tries Hub.short. A search that stops
        // at 64 levels marks X visited on the long branch and never looks past it again.
        val chain = (1..61).joinToString("") { i ->
            val next = if (i == 61) "X" else "C${i + 1}"
            "@FlinkType\ndata class C$i(val next: $next)\n\n"
        }
        val code = """
            package com.example

            import io.flinkt.FlinkType

            @FlinkType
            data class Root(val hub: Hub)

            @FlinkType
            data class Hub(val long: C1, val short: X)

            @FlinkType
            data class X(val y: Y1)

            @FlinkType
            data class Y1(val y: Y2)

            @FlinkType
            data class Y2(val root: Root)

        """.trimIndent() + "\n" + chain

        val result = compileSingle(code).assertFailure("recursive cycle")
        assertAllKspErrors(result)
        assertErrorContaining(
            result,
            "com.example.Root.hub",
            "(com.example.Root -> com.example.Hub -> com.example.X -> com.example.Y1 -> com.example.Y2 -> com.example.Root)",
        )
    }

    @Test
    fun `accepts 64 levels of nested records and rejects 65`() {
        val atBudget = compileSingle(chain("Deep", 64)).assertSuccess()
        assertTrue(atBudget.errors.isEmpty(), atBudget.errors.joinToString("\n"))

        val result = compileSingle(chain("Deep", 65)).assertFailure("more than the 64 levels")
        assertAllKspErrors(result)
        assertEquals(1, result.errors.size, result.errors.joinToString("\n"))
        assertErrorContaining(
            result,
            "com.example.Deep1.next: com.example.Deep2 nests 64 levels of records, so com.example.Deep1 nests 65",
        )
    }

    @Test
    fun `rejects cross-module @FlinkType field references explicitly until #24`() {
        val dependency = KotlinCompilation(KotlinCompiler.BUILD).compile(
            SourceFile(
                "com/external/ExternalAddress.kt",
                """
                package com.external

                import io.flinkt.FlinkType

                @FlinkType
                data class ExternalAddress(val city: String)
                """.trimIndent() + "\n",
            ),
        ).assertSuccess()

        val result = compile(
            KotlinCompiler.BUILD,
            SourceFile(
                "com/example/LocalUser.kt",
                """
                package com.example

                import com.external.ExternalAddress
                import io.flinkt.FlinkType

                @FlinkType
                data class LocalUser(val id: Long, val address: ExternalAddress)
                """.trimIndent() + "\n",
            ),
            extraClasspath = listOf(dependency.classesDir),
        ).assertFailure("com.example.LocalUser.address", "com.external.ExternalAddress", "another module")
        assertEquals(CompilationResult.KSP_ERROR, result.exitCode)
        assertAllKspErrors(result)
    }

    /** `prefix0` holds `prefix1`, and so on, and the last holds `prefix0`. */
    private fun ring(prefix: String, size: Int): String = (0 until size).joinToString("") { i ->
        "@FlinkType\ndata class $prefix$i(val next: $prefix${(i + 1) % size})\n\n"
    }

    /** `levels` records, each holding the next, the last holding a `Long`: `prefix1` nests `levels` levels. */
    private fun chain(prefix: String, levels: Int): String = buildString {
        append("package com.example\n\nimport io.flinkt.FlinkType\n\n")
        for (i in 1 until levels) append("@FlinkType\ndata class $prefix$i(val next: $prefix${i + 1})\n\n")
        append("@FlinkType\ndata class $prefix$levels(val id: Long)\n")
    }

    private fun assertAllKspErrors(result: CompilationResult) {
        assertTrue(result.errors.isNotEmpty(), "Expected at least one error")
        for (error in result.errors) {
            assertEquals(Origin.KSP, error.origin, "Expected KSP diagnostic, got: $error")
        }
    }

    private fun assertErrorContaining(result: CompilationResult, vararg parts: String) {
        val matched = result.errors.any { err -> parts.all { part -> part in err.message } }
        assertTrue(
            matched,
            "Expected a KSP error containing ${parts.joinToString { "\"$it\"" }}.\nActual errors:\n" +
                result.errors.joinToString("\n") { "  $it" },
        )
    }

    /** A rejected property of [PROPERTY_FIXTURES], the type its source declares, and what its error must say. */
    class PropertyCase(
        val declaration: String,
        val propertyName: String,
        val type: String,
        val reason: Regex,
        val remedy: Regex? = null,
    ) {
        val owner: Regex = token(declaration)
        val property: Regex = token(propertyName)

        /** The type, `kotlin.`-qualified or not, as a whole: `String` isn't in `String?`, `Strings` or `Lazy<String>`. */
        val typeToken: Regex = Regex("""(?<![\w$.<])(?:kotlin\.)?${Regex.escape(type)}(?![\w$?<>]|\.\w)""")

        override fun toString(): String = "$declaration.$propertyName: $type"

        private fun token(name: String) = Regex("""(?<![\w$])(?<!kotlin\.)${Regex.escape(name)}(?![\w$])""")
    }

    companion object {
        private const val PROPERTY_FIXTURES_PATH = "proof/PropertyFixtures.kt"

        // Each declaration's types differ, so a type can't be matched from another property of its declaration.
        private val PROPERTY_FIXTURES = """
            package proof

            import io.flinkt.FlinkType
            import kotlin.properties.Delegates

            @FlinkType
            data class Access(private val secret: String)

            @FlinkType
            data class Restricted(protected val hidden: Long)

            @FlinkType
            data class Body(val id: Int) {
                val extra: Boolean = true
            }

            @FlinkType
            data class Late(val id: Int) {
                lateinit var label: String
            }

            @FlinkType
            data class Lazy(val id: Int) {
                val cached: Char by lazy { 'Q' }
            }

            @FlinkType
            data class Observed(val id: Int) {
                var level: Short by Delegates.observable(0.toShort()) { _, _, _ -> }
            }

            open class Base {
                var score: Double = 1.0
            }

            @FlinkType
            data class Child(val id: Int) : Base()

            open class RankBase(val rank: Float)

            @FlinkType
            data class Ranked(val id: Int) : RankBase(1f)

            @FlinkType
            data class Nullable(val note: String?)
        """.trimIndent() + "\n"

        private val STORED = Regex("(?i)backing field|stored|survive|restore|persist")
        private val REMEDY = Regex("(?i)computed getter|constructor property")
        private val DELEGATED = Regex("(?i)delegat")
        private val INHERITED = Regex("(?i)inherit|superclass")

        private val PROPERTY_CASES = listOf(
            PropertyCase("Access", "secret", "String", Regex("""(?i)\bprivate\b""")),
            PropertyCase("Restricted", "hidden", "Long", Regex("""(?i)\bprotected\b""")),
            PropertyCase("Body", "extra", "Boolean", STORED, REMEDY),
            PropertyCase("Late", "label", "String", STORED, REMEDY),
            PropertyCase("Lazy", "cached", "Char", DELEGATED),
            PropertyCase("Observed", "level", "Short", DELEGATED),
            PropertyCase("Child", "score", "Double", INHERITED),
            PropertyCase("Ranked", "rank", "Float", INHERITED),
            // Already names its type: the control that the oracle accepts a complete diagnostic.
            PropertyCase("Nullable", "note", "String?", Regex("(?i)null")),
        )

        /** One compilation per compiler, shared by its cases. */
        private val propertyFixtureResults = mutableMapOf<KotlinCompiler, CompilationResult>()

        @JvmStatic
        fun propertyCases(): List<Arguments> =
            KotlinCompiler.entries.flatMap { compiler -> PROPERTY_CASES.map { Arguments.of(compiler, it) } }
    }
}
