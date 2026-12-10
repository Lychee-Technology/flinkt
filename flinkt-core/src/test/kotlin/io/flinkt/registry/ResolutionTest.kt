package io.flinkt.registry

import io.flinkt.codec.CodecContext
import io.flinkt.codec.GeneratedCodec
import io.flinkt.codec.codec
import io.flinkt.example.Color
import io.flinkt.example.Contact
import io.flinkt.example.Envelope
import io.flinkt.example.Event
import io.flinkt.example.Loop
import io.flinkt.example.Order
import io.flinkt.example.OrderCodec
import io.flinkt.example.Plain
import io.flinkt.example.Shutdown
import io.flinkt.example.StandInTypes
import io.flinkt.example.Unregistered
import io.flinkt.example.User
import io.flinkt.example.UserCodec
import io.flinkt.example.UserCodecFactory
import io.flinkt.example.UserId
import io.flinkt.schema.FieldSchema
import io.flinkt.schema.RecordSchema
import io.flinkt.schema.SchemaType
import io.flinkt.schema.ValueClassSchema
import io.flinkt.types.BuiltInKind
import io.flinkt.types.FlinktType
import io.flinkt.types.TypeShape
import io.flinkt.types.UnsupportedTypeException
import io.flinkt.types.kTypeOf
import java.io.ByteArrayInputStream
import java.io.ByteArrayOutputStream
import java.io.DataInputStream
import java.io.DataOutputStream
import kotlin.reflect.KClass
import kotlin.reflect.KType
import kotlin.reflect.typeOf
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertInstanceOf
import org.junit.jupiter.api.Assertions.assertNotEquals
import org.junit.jupiter.api.Assertions.assertNotSame
import org.junit.jupiter.api.Assertions.assertSame
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows

/**
 * Supported resolution: a built-in resolves to its kind and a non-generic generated record to its codec, and every
 * other shape fails explicitly.
 */
class ResolutionTest {
    private val registry = TypeRegistry.of(StandInTypes())

    private val user = User::class.java.name

    @Test
    fun `every built-in resolves to its kind, with no module registering anything for it`() {
        val builtIns = mapOf(
            typeOf<Boolean>() to BuiltInKind.BOOLEAN,
            typeOf<Byte>() to BuiltInKind.BYTE,
            typeOf<Short>() to BuiltInKind.SHORT,
            typeOf<Int>() to BuiltInKind.INT,
            typeOf<Long>() to BuiltInKind.LONG,
            typeOf<Float>() to BuiltInKind.FLOAT,
            typeOf<Double>() to BuiltInKind.DOUBLE,
            typeOf<Char>() to BuiltInKind.CHAR,
            typeOf<String>() to BuiltInKind.STRING,
        )
        assertEquals(BuiltInKind.entries.toSet(), builtIns.values.toSet(), "every built-in kind is resolved here")
        // ServiceLoader finds no GeneratedTypeModule through the test's own class loader, so nothing is registered.
        val loaded = TypeRegistry.load(javaClass.classLoader)
        assertEquals(emptyList<GeneratedTypeModule>(), loaded.modules)

        for ((type, kind) in builtIns) {
            for (registry in listOf(loaded, registry)) {
                val resolution = registry.resolve(type)
                assertEquals(Resolution.BuiltIn(registry.model(type), kind), resolution)
                assertEquals(kind.kotlinName, resolution.type.toString())
            }
        }
        assertEquals(BuiltInKind.LONG, assertInstanceOf(Resolution.BuiltIn::class.java, loaded.resolve<Long>()).kind)
    }

    @Test
    fun `a generated record resolves to its codec`() {
        val resolution = registry.resolve<User>()
        val codec = registry.codecOf<User>()

        assertEquals(registry.model<User>(), resolution.type)
        assertSame(UserCodec, codec)
        assertEquals(User(7, "Ada"), roundTrip(codec, User(7, "Ada")))
    }

    @Test
    fun `a record's codec takes its nested codecs once, when it's created`() {
        val before = UserCodecFactory.created.get()
        val codec = registry.codecOf<Order>()
        assertEquals(before + 1, UserCodecFactory.created.get())

        assertInstanceOf(OrderCodec::class.java, codec)
        repeat(3) { i -> assertEquals(Order(i.toLong(), User(1, "Ada")), roundTrip(codec, Order(i.toLong(), User(1, "Ada")))) }
        assertEquals(before + 1, UserCodecFactory.created.get(), "serializing looked no codec up")
    }

    @Test
    fun `a type reached through several paths gets one codec, created once per resolution`() {
        // Below the top, both records of each level hold both records of the next, so the paths to the bottom double at
        // every level: 191 factory calls if each path created its own codecs, for 14 types.
        val levels: List<List<Pair<KClass<*>, KType>>> = listOf(
            listOf(D0::class to typeOf<D0>()),
            listOf(D1A::class to typeOf<D1A>(), D1B::class to typeOf<D1B>()),
            listOf(D2A::class to typeOf<D2A>(), D2B::class to typeOf<D2B>()),
            listOf(D3A::class to typeOf<D3A>(), D3B::class to typeOf<D3B>()),
            listOf(D4A::class to typeOf<D4A>(), D4B::class to typeOf<D4B>()),
            listOf(D5A::class to typeOf<D5A>(), D5B::class to typeOf<D5B>()),
            listOf(D6A::class to typeOf<D6A>(), D6B::class to typeOf<D6B>()),
            listOf(DLeaf::class to typeOf<DLeaf>()),
        )
        val calls = HashMap<KClass<*>, Int>()
        val converging = TypeRegistry.of(
            module { registry ->
                for ((index, level) in levels.withIndex()) {
                    val next = levels.getOrNull(index + 1).orEmpty()
                    for ((type, _) in level) registry.node(type, next.map { it.second }, calls)
                }
            },
        )

        val top = converging.codecOf<D0>() as NodeCodec<*>
        assertEquals(levels.flatten().associate { it.first to 1 }, calls, "each factory ran once")
        val (a, b) = top.children.map { it as NodeCodec<*> }
        assertSame(a.children[0], b.children[0], "D1A and D1B share the codec of D2A")
        assertSame(a.children[1], b.children[1], "D1A and D1B share the codec of D2B")

        // Nothing outlives a resolution: the next one creates every codec again.
        val again = converging.codecOf<D0>() as NodeCodec<*>
        assertEquals(levels.flatten().associate { it.first to 2 }, calls, "each factory ran once more")
        assertNotSame(top.children[0], again.children[0])
    }

    @Test
    fun `a codec context can't be used after its codec is created`() {
        var kept: CodecContext? = null
        val leaky = TypeRegistry.of(
            object : GeneratedTypeModule {
                override fun register(registry: MutableTypeRegistry) {
                    registry.register(Plain::class, RecordSchema(Plain::class.java.name, emptyList())) { context ->
                        kept = context
                        PlainCodec
                    }
                }
            },
        )
        leaky.resolve<Plain>()

        // Plain itself resolves through this registry, so only the closed context fails.
        val error = assertThrows<IllegalStateException> { kept!!.codec(typeOf<Plain>()) }
        assertContains(error.message, "used after its codec was created")
    }

    @Test
    fun `a codec can't ask for a built-in's codec, because Flinkt has none`() {
        val asking = TypeRegistry.of(
            module {
                it.register(Plain::class, plainSchema("id")) { context ->
                    context.codec<Long>()
                    error("unreachable: a built-in has no codec")
                }
            },
        )

        val error = assertThrows<UnsupportedTypeException> { asking.resolve<Plain>() }
        assertEquals(Plain::class.java.name, error.canonicalType)
        assertContains(
            error.message,
            "its codec asks for a codec of kotlin.Long, a built-in type, and Flinkt has no codec for a built-in type yet",
        )
    }

    @Test
    fun `a platform type from Java resolves as the non-null type`() {
        val resolution = registry.resolve(kTypeOf(System.getProperty("java.version")))

        assertEquals(Resolution.BuiltIn(registry.model<String>(), BuiltInKind.STRING), resolution)
        assertEquals("kotlin.String", resolution.type.toString())
    }

    @Test
    fun `nullable, collection and generic types are modeled but fail with their canonical type`() {
        assertUnsupported(typeOf<User?>(), "Flinkt can't resolve $user?: nullable types aren't supported yet")
        assertUnsupported(
            typeOf<List<User>>(),
            "Flinkt can't resolve kotlin.collections.List<$user>: List and Map aren't supported yet",
        )
        assertUnsupported(
            typeOf<Envelope<List<User?>>>(),
            "Flinkt can't resolve ${Envelope::class.java.name}<kotlin.collections.List<$user?>>: " +
                "generic classes aren't supported yet",
        )
        assertUnsupported(typeOf<Int?>(), "Flinkt can't resolve kotlin.Int?: nullable types aren't supported yet")
    }

    @Test
    fun `every other modeled shape fails explicitly`() {
        assertUnsupported(typeOf<UserId>(), "${UserId::class.java.name}: value classes aren't supported yet")
        assertUnsupported(typeOf<Color>(), "${Color::class.java.name}: enums aren't supported yet")
        assertUnsupported(typeOf<Event>(), "${Event::class.java.name}: sealed types aren't supported yet")
        assertUnsupported(typeOf<Shutdown>(), "${Shutdown::class.java.name}: objects aren't supported yet")
        assertUnsupported(
            typeOf<MutableList<User>>(),
            "kotlin.collections.MutableList<$user>: of the collection types, Flinkt models only the read-only List and Map",
        )
        assertUnsupported(typeOf<Set<Int>>(), "kotlin.collections.Set<kotlin.Int>: of the collection types")
        assertUnsupported(typeOf<IntArray>(), "kotlin.IntArray: of the collection types")
        assertUnsupported(typeOf<Any>(), "kotlin.Any: it isn't a built-in type, and it isn't annotated with @FlinkType")
        assertUnsupported(typeOf<Plain>(), "${Plain::class.java.name}: it isn't a built-in type, and it isn't annotated with @FlinkType")
        assertUnsupported(
            typeOf<Unregistered>(),
            "${Unregistered::class.java.name}: it's annotated with @FlinkType, but no GeneratedTypeModule that this " +
                "registry found registers it",
        )
        assertUnsupported(typeOf<List<Nothing>>().arguments.single().type!!, "kotlin.Nothing: it isn't a built-in type")
    }

    @Test
    fun `a type parameter fails, because its type isn't known`() {
        assertUnsupported(typeParameter<User>(), "Flinkt can't resolve T: it's a type parameter, so its type isn't known here")
    }

    @Test
    fun `a record whose field can't be resolved fails with both types`() {
        assertUnsupported(
            typeOf<Contact>(),
            "Flinkt can't resolve ${Contact::class.java.name}: it contains $user?, which Flinkt can't resolve: " +
                "nullable types aren't supported yet",
        )
    }

    @Test
    fun `a record that contains itself fails instead of recursing`() {
        val loop = Loop::class.java.name
        assertUnsupported(typeOf<Loop>(), "its codec needs itself ($loop -> $loop), and recursive types aren't supported yet")
    }

    @Test
    fun `a model from another registry resolves only if this registry has its declaration`() {
        val model = registry.model<User>()

        assertSame(UserCodec, TypeRegistry.of(StandInTypes()).codecOf(model))
        val error = assertThrows<UnsupportedTypeException> { TypeRegistry.of().resolve(model) }
        assertContains(error.message, "it's annotated with @FlinkType, but no GeneratedTypeModule that this registry found registers it")
        assertFalse("another class loader" in error.message!!, error.message)
    }

    @Test
    fun `a model built without a declaration resolves with this registry's declaration`() {
        val bare = TypeRegistry.of()
        val model = bare.model<User>()
        assertEquals(TypeShape.ClassifierOnly, model.shape)

        assertSame(UserCodec, registry.codecOf(model))
        assertInstanceOf(OrderCodec::class.java, registry.codecOf(bare.model<Order>()))
    }

    @Test
    fun `a model's schema from another registry doesn't select a declaration this registry doesn't support`() {
        val record = TypeRegistry.of(module { it.register(Plain::class, plainSchema("id")) { PlainCodec } })
        val model = record.model<Plain>()
        val generic = TypeRegistry.of(
            module { it.register(Plain::class, RecordSchema(Plain::class.java.name, emptyList(), listOf("T"))) { error("unsupported") } },
        )
        val valueClass = TypeRegistry.of(
            module { it.register(Plain::class, ValueClassSchema(Plain::class.java.name, FieldSchema("id", LONG))) { error("unsupported") } },
        )

        assertSame(PlainCodec, record.codecOf(model))
        val plain = Plain::class.java.name
        assertContains(assertThrows<UnsupportedTypeException> { generic.resolve(model) }.message, "$plain: generic classes aren't supported yet")
        assertContains(assertThrows<UnsupportedTypeException> { valueClass.resolve(model) }.message, "$plain: value classes aren't supported yet")
    }

    @Test
    fun `a factory gets the model with its own registry's schema`() {
        val own = plainSchema("key")
        var seen: FlinktType? = null
        val receiving = TypeRegistry.of(
            module {
                it.register(Plain::class, own) { context ->
                    seen = context.type
                    PlainCodec
                }
            },
        )
        val sending = TypeRegistry.of(module { it.register(Plain::class, plainSchema("id")) { PlainCodec } })

        assertSame(PlainCodec, receiving.codecOf(sending.model<Plain>()))
        assertEquals(TypeShape.Generated(own), seen!!.shape)
    }

    @Test
    fun `a model is reconciled at every depth, and a model of this registry is kept as it is`() {
        val bare = TypeRegistry.of()
        val foreign = bare.model<Map<Long, Envelope<List<User?>>>>()
        val own = registry.model<Map<Long, Envelope<List<User?>>>>()
        assertNotEquals(own, foreign)

        assertEquals(own, registry.reconcile(foreign))
        assertEquals(foreign, bare.reconcile(own))
        assertSame(own, registry.reconcile(own))
    }

    private fun assertUnsupported(type: KType, expected: String) {
        val error = assertThrows<UnsupportedTypeException> { registry.resolve(type) }
        assertContains(error.message, expected)
        assertEquals(registry.model(type).toString(), error.canonicalType)
    }

    private fun <T> typeParameter(): KType = typeOf<List<T>>().arguments.single().type!!

    private fun plainSchema(field: String) = RecordSchema(Plain::class.java.name, listOf(FieldSchema(field, LONG)))

    private fun module(body: (MutableTypeRegistry) -> Unit) = object : GeneratedTypeModule {
        override fun register(registry: MutableTypeRegistry) = body(registry)
    }

    private fun <T : Any> MutableTypeRegistry.node(type: KClass<T>, children: List<KType>, calls: MutableMap<KClass<*>, Int>) {
        val fields = children.mapIndexed { i, child -> FieldSchema("f$i", SchemaType.ClassType((child.classifier as KClass<*>).java.name)) }
        register(type, RecordSchema(type.java.name, fields)) { context ->
            calls.merge(type, 1, Int::plus)
            NodeCodec<T>(children.map(context::codec))
        }
    }

    private companion object {
        val LONG = SchemaType.ClassType("kotlin.Long")
    }

    /** A codec that only records the codecs its factory got. */
    private class NodeCodec<T>(val children: List<GeneratedCodec<*>>) : GeneratedCodec<T> {
        override fun serialize(value: T, output: java.io.DataOutput): Unit = throw UnsupportedOperationException()

        override fun deserialize(input: java.io.DataInput): T = throw UnsupportedOperationException()

        override fun copy(value: T): T = value
    }

    private object PlainCodec : GeneratedCodec<Plain> {
        override fun serialize(value: Plain, output: java.io.DataOutput): Unit = output.writeLong(value.id)

        override fun deserialize(input: java.io.DataInput): Plain = Plain(input.readLong())

        override fun copy(value: Plain): Plain = value
    }
}

/** The codec that [type] resolves to, failing the test if it resolves to anything else. */
internal fun TypeRegistry.codecOf(type: KType): GeneratedCodec<*> = resolve(type).expectCodec()

/** The codec that [type] resolves to, failing the test if it resolves to anything else. */
internal fun TypeRegistry.codecOf(type: FlinktType): GeneratedCodec<*> = resolve(type).expectCodec()

/** The codec that [T] resolves to, failing the test if it resolves to anything else. */
@Suppress("UNCHECKED_CAST")
internal inline fun <reified T> TypeRegistry.codecOf(): GeneratedCodec<T> = codecOf(typeOf<T>()) as GeneratedCodec<T>

private fun Resolution.expectCodec(): GeneratedCodec<*> = assertInstanceOf(Resolution.Codec::class.java, this).codec

internal fun assertContains(actual: String?, expected: String) {
    assertTrue(actual != null && expected in actual, "Expected \"$expected\" in:\n$actual")
}

internal fun <T> roundTrip(codec: GeneratedCodec<T>, value: T): T {
    val bytes = ByteArrayOutputStream().also { codec.serialize(value, DataOutputStream(it)) }.toByteArray()
    val input = DataInputStream(ByteArrayInputStream(bytes))
    return codec.deserialize(input).also { assertEquals(-1, input.read(), "the codec read every byte it wrote") }
}

// A converging graph of records: see `a type reached through several paths gets one codec, created once per resolution`.
private class D0
private class D1A
private class D1B
private class D2A
private class D2B
private class D3A
private class D3B
private class D4A
private class D4B
private class D5A
private class D5B
private class D6A
private class D6B
private class DLeaf
