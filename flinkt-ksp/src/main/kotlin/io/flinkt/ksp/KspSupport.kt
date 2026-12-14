package io.flinkt.ksp

import com.google.devtools.ksp.processing.Resolver
import com.google.devtools.ksp.symbol.ClassKind
import com.google.devtools.ksp.symbol.KSAnnotated
import com.google.devtools.ksp.symbol.KSAnnotation
import com.google.devtools.ksp.symbol.KSClassDeclaration
import com.google.devtools.ksp.symbol.KSDeclaration
import com.google.devtools.ksp.symbol.KSFile
import com.google.devtools.ksp.symbol.KSFunctionDeclaration
import com.google.devtools.ksp.symbol.KSPropertyDeclaration
import com.google.devtools.ksp.symbol.KSPropertyGetter
import com.google.devtools.ksp.symbol.KSPropertySetter
import com.google.devtools.ksp.symbol.KSType
import com.google.devtools.ksp.symbol.KSTypeAlias
import com.google.devtools.ksp.symbol.KSTypeArgument
import com.google.devtools.ksp.symbol.KSTypeParameter
import com.google.devtools.ksp.symbol.Variance
import java.security.MessageDigest

/**
 * Every symbol of [files] that has an annotation, in source order. These are the symbols that
 * `Resolver.getSymbolsWithAnnotation(inDepth = true)` searches, but in every file given: KSP's search covers only a
 * round's new files and the symbols a processor deferred, so it never looks again at a declaration of an earlier
 * round whose annotation a later round's declaration gives another meaning.
 *
 * As in KSP's search, the declarations inside a function or a property accessor are the statements of its body, and
 * none in a lambda, a nested block, an initializer or an `init` block, because KSP 2.3.13 lists no others. A symbol is
 * listed for its own annotations only: for a property's `@all:` annotation KSP's search also lists the property's
 * accessors and its setter's parameter, which this doesn't.
 */
internal fun annotatedSymbols(files: Sequence<KSFile>): List<KSAnnotated> {
    val symbols = ArrayList<KSAnnotated>()
    fun visit(symbol: KSAnnotated) {
        if (symbol.annotations.any()) symbols += symbol
        when (symbol) {
            is KSFile -> symbol.declarations.forEach(::visit)
            is KSClassDeclaration -> {
                symbol.typeParameters.forEach(::visit)
                symbol.declarations.forEach(::visit)
            }
            is KSFunctionDeclaration -> {
                symbol.typeParameters.forEach(::visit)
                symbol.parameters.forEach(::visit)
                symbol.declarations.forEach(::visit)
            }
            is KSPropertyDeclaration -> {
                symbol.typeParameters.forEach(::visit)
                symbol.getter?.let(::visit)
                symbol.setter?.let(::visit)
            }
            is KSPropertyGetter -> symbol.declarations.forEach(::visit)
            is KSPropertySetter -> {
                visit(symbol.parameter)
                symbol.declarations.forEach(::visit)
            }
        }
    }
    files.forEach(::visit)
    return symbols
}

/**
 * The annotation class's qualified name, through any `typealias`es, so `@FT` with `typealias FT = FlinkType` is
 * `io.flinkt.FlinkType`, as `Resolver.getSymbolsWithAnnotation` sees it.
 */
internal fun KSAnnotation.qualifiedName(): String? =
    annotationType.resolve().declaration.expandTypeAliases().qualifiedName?.asString()

internal fun KSAnnotated.hasAnnotation(qualifiedName: String): Boolean =
    annotations.any { it.qualifiedName() == qualifiedName }

/**
 * Whether one of [this]'s annotations has a type that doesn't resolve, through any `typealias`es. Such an annotation
 * may be an alias of one of Flinkt's that another processor generates in a later round.
 */
internal fun KSAnnotated.hasUnresolvedAnnotation(): Boolean = annotations.any { it.isUnresolved() }

internal fun KSAnnotation.isUnresolved(): Boolean {
    var type = annotationType.resolve()
    val seen = HashSet<String>()
    while (!type.isError) {
        val alias = type.declaration as? KSTypeAlias ?: return false
        if (!seen.add(alias.qualifiedName?.asString() ?: alias.simpleName.asString())) return false
        type = alias.type.resolve()
    }
    return true
}

/**
 * Whether [this] is declared in a function, a property accessor or an initializer, itself or one of its enclosing
 * classes. Such a class has no name that code outside its function can reference.
 */
internal fun KSClassDeclaration.isLocalClass(): Boolean =
    qualifiedName == null || generateSequence(parentDeclaration) { it.parentDeclaration }.any { it !is KSClassDeclaration }

/** The name of [this] within its package, such as `User` or `Outer.Inner`. */
internal fun KSClassDeclaration.nestedName(): String =
    generateSequence(this) { it.parentDeclaration as? KSClassDeclaration }
        .toList()
        .reversed()
        .joinToString(".") { it.simpleName.asString() }

/** The JVM binary class name, matching `Class.getName()`, such as `com.example.User` or `com.example.Outer$Inner`. */
internal fun KSClassDeclaration.binaryName(): String {
    val pkg = packageName.asString()
    val nested = nestedName().replace('.', '$')
    return if (pkg.isEmpty()) nested else "$pkg.$nested"
}

/** Fully qualified Kotlin source reference, such as `com.example.Outer.Inner` or `User` in the unnamed package. */
internal fun KSClassDeclaration.kotlinReference(): String {
    val pkg = packageName.asString()
    val nested = nestedName().split('.').joinToString(".", transform = ::identifier)
    return if (pkg.isEmpty()) nested else "${qualified(pkg)}.$nested"
}

/**
 * Collision-free simple name for the generated codec file and class of [this] within its package.
 *
 * Uses an injective encoding over nesting segments (`_` -> `_0`, non-alphanumeric -> `_x<hex>_`, nesting `.` -> `_1`),
 * so `Outer.Inner` (`Outer_1Inner_FlinktCodec`) and `Outer_1Inner` (`Outer_01Inner_FlinktCodec`) can never collide,
 * while typical top-level names stay readable (`User_FlinktCodec`). A digit that would start the name is encoded like
 * a non-alphanumeric character, so the name is a Kotlin identifier that needs no backticks, whatever the class is
 * called: ``class `2D` `` gets `_x0032_D_FlinktCodec`, which no other name encodes to, because `_x` is only ever
 * written for an encoded character.
 */
internal fun KSClassDeclaration.codecSimpleName(): String {
    val mangled = nestedName().split('.').withIndex().joinToString("_1") { (index, segment) ->
        buildString(segment.length) {
            for ((position, ch) in segment.withIndex()) {
                when {
                    ch == '_' -> append("_0")
                    ch in '0'..'9' && index == 0 && position == 0 -> appendEncoded(ch)
                    ch in 'A'..'Z' || ch in 'a'..'z' || ch in '0'..'9' -> append(ch)
                    else -> appendEncoded(ch)
                }
            }
        }
    }
    return "${mangled}_FlinktCodec"
}

/** Appends [ch] as `_x<hex>_`, its UTF-16 code unit in four hex digits. */
private fun StringBuilder.appendEncoded(ch: Char) {
    val code = ch.code
    append("_x")
    append(HEX_DIGITS[(code ushr 12) and 0xf])
    append(HEX_DIGITS[(code ushr 8) and 0xf])
    append(HEX_DIGITS[(code ushr 4) and 0xf])
    append(HEX_DIGITS[code and 0xf])
    append('_')
}

/**
 * The superclasses of [this], nearest first, excluding `kotlin.Any` and `java.lang.Object`, each reached through any
 * `typealias`es. The chain ends where no supertype resolves to a class, as when the superclass doesn't resolve yet,
 * which [unresolvedSupertypes] reports, and at a class it has already listed, which only a cyclic inheritance that the
 * compiler rejects can produce.
 */
internal fun KSClassDeclaration.superclasses(resolver: Resolver): List<KSClassDeclaration> {
    val chain = ArrayList<KSClassDeclaration>()
    val seen = hashSetOf(binaryName())
    var current = this
    while (true) {
        val next = current.superTypes
            .map { it.resolve().unwrapTypeAliases(resolver) }
            .filterNot { it.isError }
            .mapNotNull { it.declaration as? KSClassDeclaration }
            .firstOrNull { it.classKind == ClassKind.CLASS && it.qualifiedName?.asString() !in ANY_NAMES }
            ?: return chain
        if (!seen.add(next.binaryName())) return chain
        chain += next
        current = next
    }
}

/**
 * Each supertype of [this] or of one of its [superclasses] that doesn't resolve, through any `typealias`es, with the
 * class that declares it. Such a type may be a superclass with state of its own, so the classes below it can't be
 * checked for inherited state until it resolves.
 */
internal fun KSClassDeclaration.unresolvedSupertypes(resolver: Resolver): List<Pair<KSClassDeclaration, KSType>> =
    (listOf(this) + superclasses(resolver)).flatMap { declaration ->
        declaration.superTypes
            .map { it.resolve().unwrapTypeAliases(resolver) }
            .filter { it.isError }
            .map { declaration to it }
            .toList()
    }

/** [this], or the declaration its `typealias`es name, followed through every alias layer; a cycle of aliases ends it. */
internal fun KSDeclaration.expandTypeAliases(): KSDeclaration {
    var current = this
    val seen = HashSet<String>()
    while (current is KSTypeAlias) {
        if (!seen.add(current.qualifiedName?.asString() ?: current.simpleName.asString())) break
        current = current.type.resolve().declaration
    }
    return current
}

/** Unwraps nested `typealias`es while preserving nullability from any alias layer. */
internal fun KSType.unwrapTypeAliases(resolver: Resolver): KSType {
    var current = this
    var nullable = current.isMarkedNullable
    val seen = HashSet<String>()
    while (current.declaration is KSTypeAlias) {
        val alias = current.declaration as KSTypeAlias
        val key = alias.qualifiedName?.asString() ?: alias.simpleName.asString()
        if (!seen.add(key)) break
        val expanded = alias.type.resolve()
        nullable = nullable || expanded.isMarkedNullable
        current = if (alias.typeParameters.isNotEmpty() && current.arguments.size == alias.typeParameters.size) {
            substitute(expanded, alias.typeParameters.zip(current.arguments).toMap(), resolver)
        } else {
            expanded
        }
    }
    return if (nullable && !current.isMarkedNullable) current.makeNullable() else current
}

private fun substitute(type: KSType, mapping: Map<KSTypeParameter, KSTypeArgument>, resolver: Resolver): KSType {
    val decl = type.declaration
    if (decl is KSTypeParameter) {
        val replacement = mapping[decl]?.type?.resolve() ?: return type
        return if (type.isMarkedNullable && !replacement.isMarkedNullable) replacement.makeNullable() else replacement
    }
    if (type.arguments.isEmpty()) return type
    var changed = false
    val replacedArgs = type.arguments.map { arg ->
        val argType = arg.type?.resolve() ?: return@map arg
        val newType = substitute(argType, mapping, resolver)
        if (newType == argType) {
            arg
        } else {
            changed = true
            resolver.getTypeArgument(resolver.createKSTypeReferenceFromKSType(newType), arg.variance)
        }
    }
    return if (changed) type.replace(replacedArgs) else type
}

/** Human-readable canonical type description for diagnostics, preserving arguments and `?`. */
internal fun describeType(type: KSType): String {
    if (type.isError) return type.toString()
    val decl = type.declaration
    val name = decl.qualifiedName?.asString() ?: decl.simpleName.asString()
    val args = if (type.arguments.isEmpty()) {
        ""
    } else {
        type.arguments.joinToString(prefix = "<", postfix = ">") { arg ->
            val argType = arg.type?.resolve()
            when {
                arg.variance == Variance.STAR || argType == null -> "*"
                arg.variance == Variance.COVARIANT -> "out ${describeType(argType)}"
                arg.variance == Variance.CONTRAVARIANT -> "in ${describeType(argType)}"
                else -> describeType(argType)
            }
        }
    }
    return name + args + if (type.isMarkedNullable) "?" else ""
}

/**
 * Escapes a Kotlin identifier with backticks if it is a hard keyword, a name of underscores only, which Kotlin
 * reserves, or not a plain identifier.
 */
internal fun identifier(name: String): String =
    if (name in HARD_KEYWORDS || name.all { it == '_' } || !IDENTIFIER.matches(name)) "`$name`" else name

/** Escapes each segment of a dot-separated qualified name. */
internal fun qualified(name: String): String = name.split('.').joinToString(".", transform = ::identifier)

/** Renders [value] as a Kotlin string literal, escaping `$`, `\`, `"`, and control characters. */
internal fun stringLiteral(value: String): String = buildString(value.length + 2) {
    append('"')
    for (ch in value) {
        when (ch) {
            '\\' -> append("\\\\")
            '"' -> append("\\\"")
            '$' -> append("\\$")
            '\n' -> append("\\n")
            '\r' -> append("\\r")
            '\t' -> append("\\t")
            else -> append(ch)
        }
    }
    append('"')
}

/** First 16 lowercase hex chars of SHA-256 over [values], separated by NUL bytes. */
internal fun sha256Hex16(values: List<String>): String {
    val digest = MessageDigest.getInstance("SHA-256")
    for (value in values) {
        digest.update(value.toByteArray(Charsets.UTF_8))
        digest.update(0)
    }
    val bytes = digest.digest()
    return buildString(16) {
        for (i in 0 until 8) {
            val b = bytes[i].toInt() and 0xff
            append(HEX_DIGITS[b ushr 4])
            append(HEX_DIGITS[b and 0xf])
        }
    }
}

private const val HEX_DIGITS: String = "0123456789abcdef"

private val ANY_NAMES: Set<String> = setOf("kotlin.Any", "java.lang.Object")

private val IDENTIFIER: Regex = Regex("[A-Za-z_][A-Za-z0-9_]*")

private val HARD_KEYWORDS: Set<String> = setOf(
    "as", "break", "class", "continue", "do", "else", "false", "for", "fun", "if", "in", "interface", "is", "null",
    "object", "package", "return", "super", "this", "throw", "true", "try", "typealias", "typeof", "val", "var",
    "when", "while",
)
