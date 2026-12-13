package io.flinkt.ksp

import com.google.devtools.ksp.getDeclaredProperties
import com.google.devtools.ksp.getVisibility
import com.google.devtools.ksp.processing.CodeGenerator
import com.google.devtools.ksp.processing.Dependencies
import com.google.devtools.ksp.processing.KSPLogger
import com.google.devtools.ksp.processing.Resolver
import com.google.devtools.ksp.processing.SymbolProcessor
import com.google.devtools.ksp.symbol.AnnotationUseSiteTarget
import com.google.devtools.ksp.symbol.ClassKind
import com.google.devtools.ksp.symbol.KSAnnotated
import com.google.devtools.ksp.symbol.KSAnnotation
import com.google.devtools.ksp.symbol.KSClassDeclaration
import com.google.devtools.ksp.symbol.KSDeclaration
import com.google.devtools.ksp.symbol.KSDeclarationContainer
import com.google.devtools.ksp.symbol.KSFile
import com.google.devtools.ksp.symbol.KSFunctionDeclaration
import com.google.devtools.ksp.symbol.KSPropertyAccessor
import com.google.devtools.ksp.symbol.KSPropertyDeclaration
import com.google.devtools.ksp.symbol.KSPropertySetter
import com.google.devtools.ksp.symbol.KSValueParameter
import com.google.devtools.ksp.symbol.Modifier
import com.google.devtools.ksp.symbol.Visibility

/**
 * KSP processor for `@FlinkType` declarations (first slice: non-generic data classes whose fields are non-null
 * built-in scalars or other `@FlinkType` data classes in the same compilation).
 *
 * KSP may run [process] in several rounds, when another processor generates sources. The compiler compiles the
 * sources of every round together, so a round's view of a record is provisional: a later round's declaration can
 * take a name that the record's file already resolved to something else, as an explicit import does when it starts
 * to resolve, and so change a `@PersistedFieldOrder` key, a field's type or a superclass. Each round therefore
 * validates every record so far again, the ones an earlier round accepted included ([earlierRecords]), and keeps
 * their codecs' sources. Nothing is written before [finish], which writes the last round's codecs and the module
 * registry that lists them.
 *
 * A declaration is deferred to the next round while anything its codec depends on isn't resolvable yet, such as what
 * another processor generates in a later round ([unresolvedIn] lists what): a field's type, a supertype or a
 * superclass's supertype, a `@PersistedFieldOrder` key, or an annotation that may turn out to be
 * `@PersistedFieldOrder` or to make a field's type a `@FlinkType`. One that is still unresolvable after the last
 * round fails. So is every declaration that nests, at any depth, a record whose field isn't resolvable yet, because
 * the type a later round generates may add levels below it or close a cycle through it: a declaration's nesting is
 * checked against a graph without unresolved edges.
 *
 * KSP offers a declaration again only if a processor deferred it, and finds an annotated declaration only once the
 * annotation's type resolves. So each round also defers every class and property with an annotation whose type
 * doesn't resolve yet ([awaitingAnnotations]): if a later round generates that type as a `typealias` of `@FlinkType`
 * or `@PersistedFieldOrder`, the declaration is then processed like any other. A `@PersistedFieldOrder` on a
 * property of such a class waits with it, because its target can't be checked before the class's annotation resolves.
 *
 * Output incremental classification (recorded in `docs/architecture.md`):
 * - Per-type codec file (`<MangledName>_FlinktCodec.kt`): **isolating**, with only that declaration's own containing
 *   file as its root source. Referenced declarations (such as nested `@FlinkType` field types and superclasses) are
 *   reached strictly through KSP symbol/type resolution so KSP tracks those edges via resolution tracing.
 * - Module registry (`FlinktGeneratedTypeModule_<hash>.kt`) and `META-INF/services/io.flinkt.registry.GeneratedTypeModule`:
 *   **aggregating**, with every `@FlinkType` declaration's containing file as root sources.
 */
internal class FlinktSymbolProcessor(
    private val codeGenerator: CodeGenerator,
    private val logger: KSPLogger,
    private val kotlinVersion: KotlinVersion,
) : SymbolProcessor {
    private var checkedKotlinVersion = false

    /**
     * The records that the last round found valid, sorted by binary name, with the codecs that [finish] writes for
     * them: their names, their codecs' sources, and the containing files that its `Dependencies` name. No other
     * symbol outlives its round.
     */
    private var records: List<GeneratedRecord> = emptyList()

    /** What the declarations the last round deferred wait for, which [finish] reports if they're still deferred. */
    private var unresolved: List<String> = emptyList()

    /** Paths of the files with a declaration that the last round deferred for an annotation that doesn't resolve yet. */
    private var filesAwaitingAnnotations: Set<String> = emptySet()

    override fun process(resolver: Resolver): List<KSAnnotated> {
        if (!checkedKotlinVersion) {
            checkedKotlinVersion = true
            checkMinimumKotlinVersion()
        }

        // Both searches look inside functions too, so a local declaration gets its diagnostic instead of no codec.
        // KSP lists the declarations that are statements of a function's or an accessor's body, and none in a lambda,
        // a nested block, an initializer or an init block.
        var hasErrors = false
        val deferred = mutableListOf<KSAnnotated>()
        val unresolvedNow = mutableListOf<String>()
        for (symbol in resolver.getSymbolsWithAnnotation(PERSISTED_FIELD_ORDER, inDepth = true)) {
            when (val target = checkPersistedFieldOrderTarget(symbol)) {
                OrderTarget.Valid -> {}
                OrderTarget.Invalid -> hasErrors = true
                is OrderTarget.Waits -> {
                    deferred += symbol
                    unresolvedNow += target.reason
                }
            }
        }

        // In a later round, KSP lists only the declarations of newly generated files and the ones deferred last round.
        val offered = resolver.getSymbolsWithAnnotation(FLINK_TYPE, inDepth = true).toList()
        val earlier = earlierRecords(resolver, offered)
        if (earlier == null) hasErrors = true
        val annotated = offered + earlier.orEmpty()
        val graph = NestingGraph(resolver)
        val nestsUnresolved = graph.nestingUnresolved(
            annotated.filterIsInstance<KSClassDeclaration>().filterNot { it.isLocalClass() },
        )
        val ready = annotated.filter { symbol ->
            val declaration = symbol as? KSClassDeclaration ?: return@filter true
            // Rejected whatever it waits for.
            if (declaration.isLocalClass()) return@filter true
            val missing = unresolvedIn(declaration, resolver).ifEmpty {
                val nested = nestsUnresolved[declaration.binaryName()] ?: return@ifEmpty emptyList()
                listOf(
                    "${declaration.displayName()}: it nests ${nested.displayName()}, which has a property type that " +
                        "couldn't be resolved, so its nesting can't be checked",
                )
            }
            if (missing.isNotEmpty()) {
                deferred += symbol
                unresolvedNow += missing
            }
            missing.isEmpty()
        }
        unresolved = unresolvedNow

        val validRecords = mutableListOf<ValidatedRecord>()
        for (symbol in ready) {
            val record = validateRecord(symbol, resolver, graph)
            if (record == null) {
                hasErrors = true
            } else {
                validRecords += record
            }
        }

        if (hasErrors) return emptyList()

        val awaiting = awaitingAnnotations(resolver)

        // Every record so far was validated again, so this round's records replace the earlier rounds'. They're
        // sorted by JVM binary name so generated output is reproducible across builds.
        records = validRecords.sortedBy { it.binaryName }.map { record ->
            GeneratedRecord(
                containingFile = record.containingFile,
                packageName = record.packageName,
                qualifiedName = record.qualifiedName,
                binaryName = record.binaryName,
                kotlinReference = record.kotlinReference,
                codecSimpleName = record.codecSimpleName,
                codecSource = recordCodecSource(record),
            )
        }
        return deferred + awaiting
    }

    /**
     * Called once, after the last round, only if no round reported an error. It writes what the last round decided,
     * the only round that saw every source the compiler compiles.
     */
    override fun finish() {
        if (unresolved.isNotEmpty()) {
            for (message in unresolved) logger.error(message)
            return
        }
        if (records.isEmpty()) return
        for (record in records) {
            // Isolating output: only this record's containing file is a root source; referenced types are tracked by
            // KSP's resolution tracing.
            codeGenerator.createNewFile(
                Dependencies(aggregating = false, record.containingFile),
                record.packageName,
                record.codecSimpleName,
            ).bufferedWriter().use { it.write(record.codecSource) }
        }
        emitModuleAndService(records)
    }

    /**
     * This round's declarations of the records that an earlier round accepted and that KSP doesn't offer again in
     * [offered], found by name, or null if an error was logged. A class that a later round's declaration leaves
     * without `@FlinkType`, by taking its annotation's name, is no longer a record and is left out.
     */
    private fun earlierRecords(resolver: Resolver, offered: List<KSAnnotated>): List<KSClassDeclaration>? {
        if (records.isEmpty()) return emptyList()
        val offeredNames = offered.mapNotNullTo(HashSet()) { (it as? KSClassDeclaration)?.qualifiedName?.asString() }
        val earlier = ArrayList<KSClassDeclaration>()
        var found = true
        for (record in records) {
            if (record.qualifiedName in offeredNames) continue
            val declaration = resolver.getClassDeclarationByName(resolver.getKSNameFromString(record.qualifiedName))
            if (declaration == null) {
                logger.error(
                    "${record.qualifiedName} was a @FlinkType record in an earlier round and can't be found in this " +
                        "one, so it can't be validated against the sources that the round added",
                )
                found = false
            } else if (declaration.hasAnnotation(FLINK_TYPE)) {
                earlier += declaration
            }
        }
        return earlier.takeIf { found }
    }

    /**
     * What makes [declaration] wait for a later round, described as the errors [finish] reports if it's never there:
     * - a primary-constructor property type that [unsettledType] describes;
     * - an annotation on a primary-constructor property whose type doesn't resolve, which may be an alias of
     *   `@PersistedFieldOrder`. KSP lists such an annotation on the property even without a use-site target, where
     *   its type's targets would decide between the property and its parameter;
     * - a `@PersistedFieldOrder` whose `order` isn't an `Int` yet, as when it's a constant that doesn't resolve: the
     *   record has no layout until every key is known, and never falls back to constructor order;
     * - a supertype of it or of one of its superclasses that doesn't resolve through its `typealias`es.
     */
    private fun unresolvedIn(declaration: KSClassDeclaration, resolver: Resolver): List<String> {
        val name = declaration.qualifiedName?.asString() ?: declaration.simpleName.asString()
        val properties = constructorProperties(declaration).flatMap { property ->
            val propertyName = "$name.${property.simpleName.asString()}"
            listOfNotNull(
                unsettledType(property, resolver)?.let { "$propertyName: $it" },
                "$propertyName: an annotation on it couldn't be resolved, so it can't be told from @PersistedFieldOrder"
                    .takeIf { property.hasUnresolvedAnnotation() },
                "$propertyName: the order of its @PersistedFieldOrder couldn't be resolved to an Int constant"
                    .takeIf { orderAnnotation(property) != null && orderKey(property) == null },
            )
        }
        val supertypes = declaration.unresolvedSupertypes(resolver).map { (owner, type) ->
            val whose = if (owner == declaration) "its" else "its superclass ${owner.qualifiedName?.asString()}'s"
            "$name: $whose supertype ${describeType(type)} couldn't be resolved"
        }
        return properties + supertypes
    }

    /**
     * Why the type of the primary-constructor property [property] can't be validated yet, or null if it can: it
     * doesn't resolve, through its `typealias`es, or it's a class of this compilation that isn't a `@FlinkType` but
     * has an annotation whose type doesn't resolve, which may be an alias of `@FlinkType`.
     */
    private fun unsettledType(property: KSPropertyDeclaration, resolver: Resolver): String? {
        val resolved = property.type.resolve().unwrapTypeAliases(resolver)
        if (resolved.isError) return "${describeType(resolved)} couldn't be resolved"
        val declaration = resolved.declaration as? KSClassDeclaration ?: return null
        if (declaration.containingFile == null || declaration.hasAnnotation(FLINK_TYPE)) return null
        if (!declaration.hasUnresolvedAnnotation()) return null
        return "${describeType(resolved)} has an annotation that couldn't be resolved, so it can't be told from @FlinkType"
    }

    /**
     * The classes and properties, local ones included, that have an annotation whose type doesn't resolve yet and
     * that this round didn't process as what it may turn out to be: a class without `@FlinkType`, and a property
     * without `@PersistedFieldOrder`. Deferring them makes KSP offer them again in the next round, where
     * `getSymbolsWithAnnotation` finds the ones whose annotation has become an alias of one of Flinkt's.
     *
     * It searches this round's new files and the files that held such a declaration last round, which KSP doesn't
     * list as new again.
     */
    private fun awaitingAnnotations(resolver: Resolver): List<KSDeclaration> {
        val earlier = if (filesAwaitingAnnotations.isEmpty()) {
            emptySequence()
        } else {
            resolver.getAllFiles().filter { it.filePath in filesAwaitingAnnotations }
        }
        val awaiting = ArrayList<KSDeclaration>()
        for (file in (resolver.getNewFiles() + earlier).distinctBy { it.filePath }) collectAwaitingAnnotations(file, awaiting)
        filesAwaitingAnnotations = awaiting.mapNotNullTo(HashSet()) { it.containingFile?.filePath }
        return awaiting
    }

    private fun collectAwaitingAnnotations(container: KSDeclarationContainer, into: MutableList<KSDeclaration>) {
        for (declaration in container.declarations) {
            when (declaration) {
                is KSClassDeclaration -> {
                    if (!declaration.hasAnnotation(FLINK_TYPE) && declaration.hasUnresolvedAnnotation()) into += declaration
                    collectAwaitingAnnotations(declaration, into)
                }
                is KSPropertyDeclaration -> {
                    if (!declaration.hasAnnotation(PERSISTED_FIELD_ORDER) && declaration.hasUnresolvedAnnotation()) {
                        into += declaration
                    }
                    declaration.getter?.let { collectAwaitingAnnotations(it, into) }
                    declaration.setter?.let { collectAwaitingAnnotations(it, into) }
                }
                is KSFunctionDeclaration -> collectAwaitingAnnotations(declaration, into)
            }
        }
    }

    private fun checkMinimumKotlinVersion() {
        if (kotlinVersion < MINIMUM_KOTLIN_VERSION) {
            logger.warn(
                "flinkt-ksp is running with Kotlin language version $kotlinVersion, below the minimum supported " +
                    "version 2.4 (docs/kotlin-compatibility.md). Kotlin 2.4.0 or later is required.",
            )
        }
    }

    /**
     * Checks that [symbol], which KSP lists for `@PersistedFieldOrder`, is a primary-constructor property of a
     * `@FlinkType` record, and logs an error if it isn't. The check waits for a later round while an annotation on the
     * property's class doesn't resolve, because it may be an alias of `@FlinkType` that the round generates.
     */
    private fun checkPersistedFieldOrderTarget(symbol: KSAnnotated): OrderTarget {
        if (isListedForAllTarget(symbol)) return OrderTarget.Valid
        val property = symbol as? KSPropertyDeclaration
        val owner = property?.parentDeclaration as? KSClassDeclaration
        val ownerName = owner?.let { it.qualifiedName?.asString() ?: it.simpleName.asString() }
        val name = property?.let { (ownerName?.let { "$it." } ?: "") + it.simpleName.asString() }
        val problem = when {
            property == null || owner == null -> "${name ?: "a declaration"}, which isn't a property of a class"
            !owner.hasAnnotation(FLINK_TYPE) && owner.hasUnresolvedAnnotation() -> return OrderTarget.Waits(
                "$name: an annotation on $ownerName couldn't be resolved, so it can't be told from the @FlinkType " +
                    "that a property with @PersistedFieldOrder needs on its class",
            )
            !owner.hasAnnotation(FLINK_TYPE) -> "$name, and $ownerName isn't a @FlinkType"
            Modifier.VALUE in owner.modifiers || Modifier.INLINE in owner.modifiers ->
                "$name, the property of a value class, which is persisted as its underlying value and has no field order"
            owner.classKind != ClassKind.CLASS || Modifier.DATA !in owner.modifiers ->
                "$name, and $ownerName isn't a record, whose properties are its fields"
            !isConstructorProperty(owner, property) ->
                "$name, which isn't a primary-constructor property, so it isn't persisted"
            else -> return OrderTarget.Valid
        }
        logger.error("@PersistedFieldOrder is on $problem. $ORDER_RULE", symbol)
        return OrderTarget.Invalid
    }

    /**
     * Whether KSP lists [symbol] for `@PersistedFieldOrder` only because its property has the annotation with the
     * `@all:` use-site target. Kotlin puts such an annotation where its targets allow, which is on the property alone,
     * but KSP 2.3.13 also lists the property's accessors and its setter's parameter, none of which has the annotation
     * among its own. The property is listed too, and is the one that's checked.
     */
    private fun isListedForAllTarget(symbol: KSAnnotated): Boolean {
        val property = when (symbol) {
            is KSPropertyAccessor -> symbol.receiver
            is KSValueParameter -> (symbol.parent as? KSPropertySetter)?.receiver
            else -> null
        } ?: return false
        return !symbol.hasAnnotation(PERSISTED_FIELD_ORDER) &&
            orderAnnotation(property)?.useSiteTarget == AnnotationUseSiteTarget.ALL
    }

    private fun validateRecord(symbol: KSAnnotated, resolver: Resolver, graph: NestingGraph): ValidatedRecord? {
        val declaration = symbol as? KSClassDeclaration
        if (declaration == null) {
            logger.error("@FlinkType applies to classes only", symbol)
            return null
        }
        val qualifiedName = declaration.qualifiedName?.asString()
        if (qualifiedName == null || declaration.isLocalClass()) {
            logger.error(
                "@FlinkType can't be applied to local class ${declaration.simpleName.asString()}, which generated " +
                    "code can't reference. Declare it at the top level or nested in a class",
                declaration,
            )
            return null
        }

        // Declaration kind checks (first slice supports non-generic data classes only).
        val unsupportedKind = when {
            Modifier.VALUE in declaration.modifiers || Modifier.INLINE in declaration.modifiers ->
                "$qualifiedName is a value class, and value classes aren't supported yet (#19)"
            declaration.classKind == ClassKind.ENUM_CLASS ->
                "$qualifiedName is an enum class, and enums aren't supported yet (#21)"
            Modifier.SEALED in declaration.modifiers ->
                "$qualifiedName is a sealed type, and sealed hierarchies aren't supported yet (#21)"
            declaration.classKind == ClassKind.OBJECT ->
                "$qualifiedName is an object, and objects aren't supported yet (#21)"
            declaration.classKind == ClassKind.INTERFACE ->
                "$qualifiedName is an interface; @FlinkType currently supports data classes only"
            declaration.classKind == ClassKind.ANNOTATION_CLASS ->
                "$qualifiedName is an annotation class; @FlinkType currently supports data classes only"
            declaration.classKind != ClassKind.CLASS || Modifier.DATA !in declaration.modifiers ->
                "$qualifiedName isn't a data class; @FlinkType currently supports data classes only"
            else -> null
        }
        if (unsupportedKind != null) {
            logger.error(unsupportedKind, declaration)
            return null
        }

        var valid = true

        if (declaration.typeParameters.isNotEmpty()) {
            val params = declaration.typeParameters.joinToString { it.name.asString() }
            logger.error("$qualifiedName<$params> is generic, and generic classes aren't supported yet (#22)", declaration)
            valid = false
        }

        if (Modifier.INNER in declaration.modifiers) {
            logger.error("$qualifiedName is an inner class and captures an outer instance, which can't be persisted", declaration)
            valid = false
        }

        // Visibility of class and every enclosing class.
        var enclosing: KSClassDeclaration? = declaration
        while (enclosing != null) {
            val vis = enclosing.getVisibility()
            if (vis == Visibility.PRIVATE || vis == Visibility.PROTECTED) {
                val target = if (enclosing == declaration) qualifiedName else "$qualifiedName's enclosing class ${enclosing.qualifiedName?.asString()}"
                logger.error(
                    "$target is ${vis.name.lowercase()}, so generated code can't access it. Make it public or internal",
                    enclosing,
                )
                valid = false
            }
            enclosing = enclosing.parentDeclaration as? KSClassDeclaration
        }

        val primaryConstructor = declaration.primaryConstructor
        if (primaryConstructor == null) {
            logger.error("$qualifiedName has no primary constructor", declaration)
            return null
        }
        val ctorVis = primaryConstructor.getVisibility()
        if (ctorVis == Visibility.PRIVATE || ctorVis == Visibility.PROTECTED) {
            logger.error(
                "$qualifiedName has a ${ctorVis.name.lowercase()} primary constructor, so generated code can't call it. " +
                    "Make it public or internal",
                primaryConstructor,
            )
            valid = false
        }

        val ctorProps = constructorProperties(declaration)

        // Check body properties: reject backing fields, lateinit, and delegated properties; allow computed getters.
        for (property in declaration.getDeclaredProperties()) {
            val propName = property.simpleName.asString()
            if (isConstructorProperty(declaration, property)) continue
            when {
                property.isDelegated() -> {
                    logger.error(
                        "$qualifiedName.$propName is a delegated property, so its state wouldn't survive a restore. " +
                            "Use a computed getter or a primary-constructor property",
                        property,
                    )
                    valid = false
                }
                property.hasBackingField || Modifier.LATEINIT in property.modifiers -> {
                    logger.error(
                        "$qualifiedName.$propName is a class-body property with a backing field, so its value wouldn't " +
                            "survive a restore. Use a computed getter or a primary-constructor property",
                        property,
                    )
                    valid = false
                }
            }
        }

        // Check superclasses for inherited stored state.
        for (superClass in declaration.superclasses(resolver)) {
            val superName = superClass.qualifiedName?.asString() ?: superClass.simpleName.asString()
            for (prop in superClass.getDeclaredProperties()) {
                if (Modifier.JAVA_STATIC in prop.modifiers) continue
                if (prop.isDelegated() || prop.hasBackingField || Modifier.LATEINIT in prop.modifiers) {
                    logger.error(
                        "$qualifiedName inherits stored state $superName.${prop.simpleName.asString()} from $superName, " +
                            "which wouldn't survive a restore",
                        declaration,
                    )
                    valid = false
                }
            }
        }

        // Validate primary-constructor property visibility and field types.
        val fields = mutableListOf<ValidatedField>()
        for (property in ctorProps) {
            val propName = property.simpleName.asString()
            val propVis = property.getVisibility()
            val getterModifiers = property.getter?.modifiers.orEmpty()
            val restrictedVis = when {
                propVis == Visibility.PRIVATE || Modifier.PRIVATE in getterModifiers -> Visibility.PRIVATE
                propVis == Visibility.PROTECTED || Modifier.PROTECTED in getterModifiers -> Visibility.PROTECTED
                else -> null
            }
            if (restrictedVis != null) {
                logger.error(
                    "$qualifiedName.$propName has a ${restrictedVis.name.lowercase()} getter, so generated code can't " +
                        "read it. Make it public or internal",
                    property,
                )
                valid = false
            }

            val fieldKind = validateFieldType(qualifiedName, property, resolver)
            if (fieldKind == null) {
                valid = false
            } else {
                fields += ValidatedField(
                    property = property,
                    name = propName,
                    isVar = property.isMutable,
                    kind = fieldKind,
                )
            }
        }

        // Validate @PersistedFieldOrder keys (all-or-none, non-negative, unique).
        val persistedFields = validatePersistedOrder(declaration, qualifiedName, ctorProps, fields)
        if (persistedFields == null) {
            valid = false
        }

        if (!valid) return null

        // Check for recursive cycles and for nesting deeper than the persisted format's budget.
        if (!checkNesting(declaration, qualifiedName, fields, graph)) {
            return null
        }

        val containingFile = declaration.containingFile
        if (containingFile == null) {
            logger.error("$qualifiedName has no source file in this compilation", declaration)
            return null
        }

        return ValidatedRecord(
            declaration = declaration,
            containingFile = containingFile,
            packageName = declaration.packageName.asString(),
            qualifiedName = qualifiedName,
            binaryName = declaration.binaryName(),
            kotlinReference = declaration.kotlinReference(),
            codecSimpleName = declaration.codecSimpleName(),
            constructorFields = fields,
            persistedFields = persistedFields!!,
        )
    }

    private fun validateFieldType(ownerName: String, property: KSPropertyDeclaration, resolver: Resolver): FieldKind? {
        val propName = property.simpleName.asString()
        val resolved = property.type.resolve().unwrapTypeAliases(resolver)
        val typeDesc = describeType(resolved)

        if (resolved.isError) {
            logger.error("$ownerName.$propName: $typeDesc couldn't be resolved", property)
            return null
        }
        if (resolved.isMarkedNullable) {
            logger.error("$ownerName.$propName: $typeDesc is nullable, and nullable fields aren't supported yet (#15)", property)
            return null
        }

        val fieldDecl = resolved.declaration as? KSClassDeclaration
        if (fieldDecl == null) {
            logger.error("$ownerName.$propName: $typeDesc isn't a supported field type", property)
            return null
        }

        val fieldQualifiedName = fieldDecl.qualifiedName?.asString()
        if (fieldQualifiedName != null) {
            SCALARS[fieldQualifiedName]?.let { return FieldKind.Scalar(it) }
            if (fieldQualifiedName in SUPPORTED_COLLECTION_NAMES) {
                logger.error(
                    "$ownerName.$propName: $typeDesc isn't supported yet; List and Map collections are #17",
                    property,
                )
                return null
            }
            if (fieldQualifiedName in UNSUPPORTED_COLLECTION_NAMES) {
                logger.error(
                    "$ownerName.$propName: $typeDesc is an unsupported collection or array type",
                    property,
                )
                return null
            }
        }

        when {
            Modifier.VALUE in fieldDecl.modifiers || Modifier.INLINE in fieldDecl.modifiers -> {
                logger.error("$ownerName.$propName: $typeDesc is a value class, and value classes aren't supported yet (#19)", property)
                return null
            }
            fieldDecl.classKind == ClassKind.ENUM_CLASS -> {
                logger.error("$ownerName.$propName: $typeDesc is an enum, and enums aren't supported yet (#21)", property)
                return null
            }
            Modifier.SEALED in fieldDecl.modifiers -> {
                logger.error("$ownerName.$propName: $typeDesc is a sealed type, and sealed hierarchies aren't supported yet (#21)", property)
                return null
            }
            fieldDecl.classKind == ClassKind.OBJECT -> {
                logger.error("$ownerName.$propName: $typeDesc is an object, and objects aren't supported yet (#21)", property)
                return null
            }
            !fieldDecl.hasAnnotation(FLINK_TYPE) -> {
                logger.error(
                    "$ownerName.$propName: $typeDesc isn't a built-in type or a @FlinkType data class",
                    property,
                )
                return null
            }
            fieldDecl.typeParameters.isNotEmpty() || resolved.arguments.isNotEmpty() -> {
                logger.error("$ownerName.$propName: $typeDesc is generic, and generic classes aren't supported yet (#22)", property)
                return null
            }
            fieldDecl.classKind != ClassKind.CLASS || Modifier.DATA !in fieldDecl.modifiers -> {
                logger.error("$ownerName.$propName: $typeDesc isn't a data class", property)
                return null
            }
            fieldDecl.containingFile == null -> {
                logger.error(
                    "$ownerName.$propName: $typeDesc is declared in another module, and cross-module @FlinkType " +
                        "references aren't supported yet (#24)",
                    property,
                )
                return null
            }
            else -> return FieldKind.NestedRecord(
                declaration = fieldDecl,
                packageName = fieldDecl.packageName.asString(),
                binaryName = fieldDecl.binaryName(),
                kotlinReference = fieldDecl.kotlinReference(),
            )
        }
    }

    private fun validatePersistedOrder(
        record: KSClassDeclaration,
        recordName: String,
        ctorProps: List<KSPropertyDeclaration>,
        fields: List<ValidatedField>,
    ): List<ValidatedField>? {
        // Constructor order is the layout only where no property has the annotation. An annotation whose key isn't
        // an Int yet makes the record wait in process, so it never counts as absent here.
        val annotated = ctorProps.filter { orderAnnotation(it) != null }
        if (annotated.isEmpty()) return fields

        val keys = annotated.associateWith { property ->
            checkNotNull(orderKey(property)) { "$recordName.${property.simpleName.asString()} has an unresolved order" }
        }
        if (annotated.size != ctorProps.size) {
            val missing = ctorProps - annotated.toSet()
            logger.error(
                "$recordName has @PersistedFieldOrder on ${names(annotated)} and not on ${names(missing)}: put it " +
                    "on every primary-constructor property, or on none",
                record,
            )
            return null
        }

        var valid = true
        val seen = HashMap<Int, KSPropertyDeclaration>()
        for (property in ctorProps) {
            val key = keys.getValue(property)
            val name = "$recordName.${property.simpleName.asString()}"
            if (key < 0) {
                logger.error("$name has @PersistedFieldOrder(order = $key): an order is a non-negative Int", property)
                valid = false
            }
            val other = seen.putIfAbsent(key, property)
            if (other != null) {
                logger.error(
                    "$name has @PersistedFieldOrder(order = $key), as $recordName.${other.simpleName.asString()} " +
                        "has: each property's order is unique",
                    property,
                )
                valid = false
            }
        }
        if (!valid) return null

        val fieldByProp = fields.associateBy { it.property }
        return ctorProps.sortedBy { keys.getValue(it) }.mapNotNull { fieldByProp[it] }
    }

    /**
     * Checks that [record] doesn't reach itself through nested `@FlinkType` data-class fields, and that it nests at
     * most [MAX_NESTING_LEVELS] levels of records, the persisted format's nesting budget
     * (docs/persisted-format.md, "Validation and budgets"). Both checks search the whole graph: a cycle of any length
     * fails as recursive, and only an acyclic record can fail as too deep.
     */
    private fun checkNesting(
        record: KSClassDeclaration,
        recordName: String,
        fields: List<ValidatedField>,
        graph: NestingGraph,
    ): Boolean {
        var valid = true
        for (field in fields) {
            val nested = field.kind as? FieldKind.NestedRecord ?: continue
            val nestedName = nested.declaration.displayName()
            val cycle = graph.path(from = nested.declaration, to = record)
            if (cycle != null) {
                logger.error(
                    "$recordName.${field.name}: $nestedName forms a recursive cycle " +
                        "(${(listOf(recordName) + cycle.map { it.displayName() }).joinToString(" -> ")}), and recursive " +
                        "types aren't supported yet",
                    field.property,
                )
                valid = false
                continue
            }
            // Null when the nested record reaches a cycle that doesn't pass through this record: each record on that
            // cycle fails as recursive itself.
            val levels = graph.levels(nested.declaration) ?: continue
            if (levels + 1 > MAX_NESTING_LEVELS) {
                logger.error(
                    "$recordName.${field.name}: $nestedName nests $levels levels of records, so $recordName nests " +
                        "${levels + 1}, more than the $MAX_NESTING_LEVELS levels a persisted value may nest " +
                        "(docs/persisted-format.md, \"Validation and budgets\")",
                    field.property,
                )
                valid = false
            }
        }
        return valid
    }

    /**
     * The records that a record's values contain: for each `@FlinkType` data class of this compilation, the
     * `@FlinkType` data classes of this compilation that its non-null primary-constructor properties have as their
     * types. It's reached only through KSP type resolution, so KSP records each edge, and each declaration's edges are
     * resolved once per round. Every walk is iterative and visits each declaration once, so no chain of declarations,
     * however long, overflows the processor's stack or cuts a search short.
     *
     * A property whose type doesn't resolve yet, or may yet turn out to be a `@FlinkType` ([unsettledType]), is no
     * edge, so the graph is complete only for the declarations that reach no such property: [nestingUnresolved] finds
     * the others, which wait for a later round.
     */
    private inner class NestingGraph(private val resolver: Resolver) {
        private val edges = HashMap<String, List<KSClassDeclaration>>()

        /** Binary names of the declarations whose edges [children] resolved with a property type that isn't settled. */
        private val unresolved = HashSet<String>()

        /** Levels by binary name: 1 for a record without nested records, or [REACHES_CYCLE]. */
        private val levels = HashMap<String, Int>()

        fun children(declaration: KSClassDeclaration): List<KSClassDeclaration> {
            val name = declaration.binaryName()
            return edges.getOrPut(name) {
                constructorProperties(declaration).mapNotNull { property ->
                    val resolved = property.type.resolve().unwrapTypeAliases(resolver)
                    if (unsettledType(property, resolver) != null) unresolved += name
                    if (resolved.isError || resolved.isMarkedNullable) return@mapNotNull null
                    val next = resolved.declaration as? KSClassDeclaration ?: return@mapNotNull null
                    next.takeIf {
                        it.classKind == ClassKind.CLASS && Modifier.DATA in it.modifiers &&
                            it.hasAnnotation(FLINK_TYPE) && it.containingFile != null
                    }
                }.distinctBy { it.binaryName() }
            }
        }

        /**
         * Each declaration that [roots] reach, themselves included, and that nests a declaration with a
         * primary-constructor property type that doesn't resolve yet, by binary name, mapped to one such nested
         * declaration. A declaration with such a property of its own is left out, because it waits for that type
         * anyway. One walk explores everything [roots] reach, and one walks the reversed edges from those declarations.
         */
        fun nestingUnresolved(roots: List<KSClassDeclaration>): Map<String, KSClassDeclaration> {
            val holders = HashMap<String, MutableList<KSClassDeclaration>>()
            val sources = ArrayList<KSClassDeclaration>()
            val seen = HashSet<String>()
            val queue = ArrayDeque<KSClassDeclaration>()
            for (root in roots) if (seen.add(root.binaryName())) queue.addLast(root)
            while (queue.isNotEmpty()) {
                val current = queue.removeFirst()
                val children = children(current)
                if (current.binaryName() in unresolved) sources += current
                for (child in children) {
                    val name = child.binaryName()
                    holders.getOrPut(name) { ArrayList() } += current
                    if (seen.add(name)) queue.addLast(child)
                }
            }

            val result = HashMap<String, KSClassDeclaration>()
            val reached = sources.mapTo(HashSet()) { it.binaryName() }
            val reverse = ArrayDeque<Pair<KSClassDeclaration, KSClassDeclaration>>()
            for (source in sources) reverse.addLast(source to source)
            while (reverse.isNotEmpty()) {
                val (current, source) = reverse.removeFirst()
                for (holder in holders[current.binaryName()].orEmpty()) {
                    val name = holder.binaryName()
                    if (reached.add(name)) {
                        result[name] = source
                        reverse.addLast(holder to source)
                    }
                }
            }
            return result
        }

        /** A shortest path of records from [from] to [to], both included, or null if [from] doesn't reach [to]. */
        fun path(from: KSClassDeclaration, to: KSClassDeclaration): List<KSClassDeclaration>? {
            val target = to.binaryName()
            val start = from.binaryName()
            val parent = HashMap<String, KSClassDeclaration?>()
            parent[start] = null
            val queue = ArrayDeque<KSClassDeclaration>()
            queue.addLast(from)
            var found: KSClassDeclaration? = if (start == target) from else null
            while (found == null && queue.isNotEmpty()) {
                val current = queue.removeFirst()
                for (child in children(current)) {
                    val name = child.binaryName()
                    if (name in parent) continue
                    parent[name] = current
                    if (name == target) {
                        found = child
                        break
                    }
                    queue.addLast(child)
                }
            }
            var step: KSClassDeclaration = found ?: return null
            val path = ArrayList<KSClassDeclaration>()
            while (true) {
                path += step
                step = parent.getValue(step.binaryName()) ?: break
            }
            return path.asReversed()
        }

        /**
         * How many levels of records a value of [declaration] nests, itself included, or null if [declaration]
         * reaches a cycle. A post-order walk with an explicit stack, which computes each declaration's levels once.
         */
        fun levels(declaration: KSClassDeclaration): Int? {
            val root = declaration.binaryName()
            if (root !in levels) {
                val onStack = HashSet<String>()
                val stack = ArrayDeque<Frame>()
                fun push(next: KSClassDeclaration, name: String) {
                    onStack += name
                    stack.addLast(Frame(name, children(next)))
                }
                push(declaration, root)
                while (stack.isNotEmpty()) {
                    val frame = stack.last()
                    if (frame.next < frame.children.size) {
                        val child = frame.children[frame.next++]
                        val name = child.binaryName()
                        val known = levels[name]
                        when {
                            known != null -> frame.absorb(known)
                            // A declaration on the stack reaches this one, so this edge closes a cycle.
                            name in onStack -> frame.absorb(REACHES_CYCLE)
                            else -> push(child, name)
                        }
                    } else {
                        stack.removeLast()
                        onStack -= frame.name
                        val result = if (frame.deepest == REACHES_CYCLE) REACHES_CYCLE else frame.deepest + 1
                        levels[frame.name] = result
                        stack.lastOrNull()?.absorb(result)
                    }
                }
            }
            return levels.getValue(root).takeIf { it != REACHES_CYCLE }
        }
    }

    private class Frame(val name: String, val children: List<KSClassDeclaration>) {
        var next = 0

        /** The most levels of any child so far, or [REACHES_CYCLE] once a child reaches a cycle. */
        var deepest = 0

        fun absorb(childLevels: Int) {
            if (deepest == REACHES_CYCLE) return
            deepest = if (childLevels == REACHES_CYCLE) REACHES_CYCLE else maxOf(deepest, childLevels)
        }
    }

    private fun KSClassDeclaration.displayName(): String = qualifiedName?.asString() ?: binaryName()

    /**
     * The source of [record]'s codec.
     *
     * It names every class and function it uses through an import with an alias: the record and its nested records
     * ([TYPE_ALIAS]), and what it uses of Flinkt, the JDK and the standard library ([Import]). Where a qualified name
     * is used, its first segment can resolve to something other than its package. In `deserialize(input)`,
     * `input.events.Event(…)` looks `events` up on the parameter, and in a package that declares a `val io`,
     * `io.flinkt.codec.RecordFormat` looks `flinkt` up on that property. An import is resolved from the root package
     * alone, an explicit import wins over the package's own declarations, and generated code declares nothing with an
     * alias's name. An import is also the only way a named package can name a class of the unnamed package.
     */
    private fun recordCodecSource(record: ValidatedRecord): String {
        val nestedTypes = record.persistedFields
            .map { it.kind }
            .filterIsInstance<FieldKind.NestedRecord>()
            .distinctBy { it.binaryName }
        val nestedCodecSlot = nestedTypes.withIndex().associate { (i, nested) -> nested.binaryName to "_c$i" }
        val hasNested = nestedTypes.isNotEmpty()
        val nestedAlias = nestedTypes.withIndex().associate { (i, nested) -> nested.binaryName to "$TYPE_ALIAS$i" }
        val isDeeplyImmutable = !hasNested && record.constructorFields.none { it.isVar }

        return buildString {
            append("// Generated by flinkt-ksp for ").append(record.binaryName).append(". Don't edit it.\n")
            if (record.packageName.isNotEmpty()) {
                append("package ").append(qualified(record.packageName)).append("\n\n")
            }
            for (entry in Import.CODEC) if (hasNested || entry != Import.NESTED_CODEC) appendImport(entry)
            appendImport(record.kotlinReference, TYPE_ALIAS)
            for (nested in nestedTypes) appendImport(nested.kotlinReference, nestedAlias.getValue(nested.binaryName))
            append("\n")

            val ref = TYPE_ALIAS
            val codecOfRef = "${Import.GENERATED_CODEC.alias}<$ref>"
            val factoryOfRef = "${Import.CODEC_FACTORY.alias}<$ref>"
            val create = "override fun create(context: ${Import.CODEC_CONTEXT.alias}): $codecOfRef"
            if (!hasNested) {
                append("internal object ").append(record.codecSimpleName)
                    .append(" : ").append(codecOfRef).append(", ").append(factoryOfRef).append(" {\n")
                appendSchema(record, indent = "    ")
                append("\n")
                append("    ").append(create).append(" = this\n")
            } else {
                append("internal class ").append(record.codecSimpleName).append("(\n")
                for ((index, nested) in nestedTypes.withIndex()) {
                    append("    private val _c").append(index).append(": ").append(Import.GENERATED_CODEC.alias)
                        .append("<").append(nestedAlias.getValue(nested.binaryName)).append(">,\n")
                }
                append(") : ").append(codecOfRef).append(" {\n")
            }

            // serialize
            append("\n")
            append("    override fun serialize(value: ").append(ref).append(", output: ")
                .append(Import.DATA_OUTPUT.alias).append(") {\n")
            for (field in record.persistedFields) {
                val access = "value.${identifier(field.name)}"
                when (val kind = field.kind) {
                    is FieldKind.Scalar -> append("        ").append(Import.RECORD_FORMAT.alias).append(".")
                        .append(kind.scalar.writeMethod).append("(output, ").append(access).append(")\n")
                    is FieldKind.NestedRecord -> append("        ")
                        .append(nestedCodecSlot.getValue(kind.binaryName))
                        .append(".serialize(").append(access).append(", output)\n")
                }
            }
            append("    }\n")

            // deserialize
            append("\n")
            append("    override fun deserialize(input: ").append(Import.DATA_INPUT.alias).append("): ")
                .append(ref).append(" {\n")
            val localForField = HashMap<String, String>(record.persistedFields.size)
            for ((index, field) in record.persistedFields.withIndex()) {
                val local = "_f$index"
                localForField[field.name] = local
                when (val kind = field.kind) {
                    is FieldKind.Scalar -> append("        val ").append(local).append(" = ")
                        .append(Import.RECORD_FORMAT.alias).append(".").append(kind.scalar.readMethod).append("(input)\n")
                    is FieldKind.NestedRecord -> append("        val ").append(local)
                        .append(" = ").append(nestedCodecSlot.getValue(kind.binaryName)).append(".deserialize(input)\n")
                }
            }
            append("        return ").append(ref).append("(\n")
            for (field in record.constructorFields) {
                append("            ").append(identifier(field.name)).append(" = ")
                    .append(localForField.getValue(field.name)).append(",\n")
            }
            append("        )\n")
            append("    }\n")

            // copy
            append("\n")
            if (isDeeplyImmutable) {
                append("    override fun copy(value: ").append(ref).append("): ").append(ref).append(" = value\n")
            } else {
                append("    override fun copy(value: ").append(ref).append("): ").append(ref).append(" = ")
                    .append(ref).append("(\n")
                for (field in record.constructorFields) {
                    val access = "value.${identifier(field.name)}"
                    val copied = when (val kind = field.kind) {
                        is FieldKind.Scalar -> access
                        is FieldKind.NestedRecord -> "${nestedCodecSlot.getValue(kind.binaryName)}.copy($access)"
                    }
                    append("        ").append(identifier(field.name)).append(" = ").append(copied).append(",\n")
                }
                append("    )\n")
            }

            if (hasNested) {
                append("\n")
                append("    internal companion object : ").append(factoryOfRef).append(" {\n")
                appendSchema(record, indent = "        ")
                append("\n")
                append("        ").append(create).append(" =\n")
                append("            ").append(record.codecSimpleName).append("(\n")
                for (nested in nestedTypes) {
                    append("                context.").append(Import.NESTED_CODEC.alias).append("<")
                        .append(nestedAlias.getValue(nested.binaryName)).append(">(),\n")
                }
                append("            )\n")
                append("    }\n")
            }

            append("}\n")
        }
    }

    private fun StringBuilder.appendSchema(record: ValidatedRecord, indent: String) {
        val classType = "${Import.SCHEMA_TYPE.alias}.ClassType"
        append(indent).append("internal val schema: ").append(Import.RECORD_SCHEMA.alias).append(" = ")
            .append(Import.RECORD_SCHEMA.alias).append("(\n")
        append(indent).append("    typeName = ").append(stringLiteral(record.binaryName)).append(",\n")
        append(indent).append("    fields = ").append(Import.LIST_OF.alias).append("(\n")
        for (field in record.constructorFields) {
            val schemaTypeName = when (val kind = field.kind) {
                is FieldKind.Scalar -> kind.scalar.kotlinName
                is FieldKind.NestedRecord -> kind.binaryName
            }
            append(indent).append("        ").append(Import.FIELD_SCHEMA.alias).append("(")
                .append(stringLiteral(field.name))
                .append(", ").append(classType).append("(")
                .append(stringLiteral(schemaTypeName))
                .append(")),\n")
        }
        append(indent).append("    ),\n")
        append(indent).append("    persistedOrder = ").append(Import.LIST_OF.alias).append("(")
            .append(record.persistedFields.joinToString(", ") { stringLiteral(it.name) })
            .append("),\n")
        append(indent).append(")\n")
    }

    private fun StringBuilder.appendImport(entry: Import) {
        appendImport(entry.qualifiedName, entry.alias)
    }

    private fun StringBuilder.appendImport(name: String, alias: String) {
        append("import ").append(name).append(" as ").append(alias).append("\n")
    }

    private fun emitModuleAndService(records: List<GeneratedRecord>) {
        // Code in a named package can't reference classes in the unnamed (root) package, so emit the module in the
        // unnamed package if any @FlinkType declaration is in it; otherwise use io.flinkt.generated.
        val hasRootPackageRecord = records.any { it.packageName.isEmpty() }
        val modulePackage = if (hasRootPackageRecord) "" else GENERATED_MODULE_PACKAGE
        val hash = sha256Hex16(records.map { it.binaryName })
        val moduleSimpleName = "FlinktGeneratedTypeModule_$hash"
        val moduleBinaryName = if (modulePackage.isEmpty()) moduleSimpleName else "$modulePackage.$moduleSimpleName"

        // Aggregating with every @FlinkType declaration's file as a root source: KSP needs all of them in the dirty
        // set whenever any source changes so getSymbolsWithAnnotation returns the full set of module registrations.
        val origins = records.map { it.containingFile }.distinct().toTypedArray()
        val dependencies = Dependencies(aggregating = true, *origins)

        val moduleSource = buildString {
            append("// Generated by flinkt-ksp. Don't edit it.\n")
            if (modulePackage.isNotEmpty()) {
                append("package ").append(modulePackage).append("\n\n")
            }
            // Every name is an import's alias, as in a codec's source (recordCodecSource): `registry.events.Event::class`
            // would look `events` up on the parameter.
            for (entry in Import.MODULE) appendImport(entry)
            for ((index, record) in records.withIndex()) {
                val codecRef = if (record.packageName.isEmpty()) {
                    record.codecSimpleName
                } else {
                    "${qualified(record.packageName)}.${record.codecSimpleName}"
                }
                appendImport(record.kotlinReference, "$TYPE_ALIAS$index")
                appendImport(codecRef, "$TYPE_CODEC_ALIAS$index")
            }
            append("\n")
            append("public class ").append(moduleSimpleName).append(" : ")
                .append(Import.GENERATED_TYPE_MODULE.alias).append(" {\n")
            append("    override fun register(registry: ").append(Import.MUTABLE_TYPE_REGISTRY.alias).append(") {\n")
            for (index in records.indices) {
                append("        registry.register(\n")
                append("            ").append(TYPE_ALIAS).append(index).append("::class,\n")
                append("            ").append(TYPE_CODEC_ALIAS).append(index).append(".schema,\n")
                append("            ").append(TYPE_CODEC_ALIAS).append(index).append(",\n")
                append("        )\n")
            }
            append("    }\n")
            append("}\n")
        }

        codeGenerator.createNewFile(dependencies, modulePackage, moduleSimpleName)
            .bufferedWriter()
            .use { it.write(moduleSource) }

        codeGenerator.createNewFile(
            dependencies,
            "",
            "META-INF/services/io.flinkt.registry.GeneratedTypeModule",
            "",
        ).bufferedWriter().use {
            it.write(moduleBinaryName)
            it.write("\n")
        }
    }

    /**
     * The properties that the `val` and `var` parameters of [declaration]'s primary constructor declare, in
     * constructor order: for each parameter, the property of its name that [canBeConstructorProperty].
     */
    private fun constructorProperties(declaration: KSClassDeclaration): List<KSPropertyDeclaration> {
        val declared = declaration.getDeclaredProperties()
            .filter { it.canBeConstructorProperty() }
            .associateBy { it.simpleName.asString() }
        return constructorPropertyParameters(declaration).mapNotNull { declared[propertyName(it)] }
    }

    /**
     * Whether a constructor parameter can have declared [this]: it has no extension receiver, and it has a backing
     * field, which a constructor property always has.
     *
     * A class can declare other properties of a constructor property's name: a member extension, and a property with
     * context parameters, which KSP 2.3.13 doesn't tell from one without, because it lists no context parameters and
     * no receiver for it. Kotlin gives neither of them a backing field or, for one with context parameters, a
     * delegate, so among the properties of one name only the constructor's has a backing field.
     */
    private fun KSPropertyDeclaration.canBeConstructorProperty(): Boolean = extensionReceiver == null && hasBackingField

    /**
     * The name of the property that [parameter], a `val` or `var` constructor parameter, declares. It's the
     * parameter's name, except that KSP 2.3.13 names a parameter written `` `_` `` `<unused var>`, the compiler's name
     * for an unused `_`, while its property is `_`.
     */
    private fun propertyName(parameter: KSValueParameter): String? =
        parameter.name?.asString()?.let { if (it == UNUSED_PARAMETER_NAME) "_" else it }

    private fun constructorPropertyParameters(declaration: KSClassDeclaration): List<KSValueParameter> =
        declaration.primaryConstructor?.parameters.orEmpty().filter { it.isVal || it.isVar }

    /** Whether [property], a property that [owner] declares, is one of its [constructorProperties]. */
    private fun isConstructorProperty(owner: KSClassDeclaration, property: KSPropertyDeclaration): Boolean =
        property.canBeConstructorProperty() &&
            constructorPropertyParameters(owner).any { propertyName(it) == property.simpleName.asString() }

    private fun orderAnnotation(property: KSPropertyDeclaration): KSAnnotation? =
        property.annotations.firstOrNull { it.qualifiedName() == PERSISTED_FIELD_ORDER }

    /** The `order` of [property]'s `@PersistedFieldOrder`, or null if it has none or its `order` isn't an `Int`. */
    private fun orderKey(property: KSPropertyDeclaration): Int? =
        orderAnnotation(property)?.arguments?.firstOrNull { it.name?.asString() == "order" }?.value as? Int

    private fun names(properties: List<KSPropertyDeclaration>): String =
        properties.joinToString { it.simpleName.asString() }

    private class ValidatedRecord(
        val declaration: KSClassDeclaration,
        val containingFile: KSFile,
        val packageName: String,
        val qualifiedName: String,
        val binaryName: String,
        val kotlinReference: String,
        val codecSimpleName: String,
        val constructorFields: List<ValidatedField>,
        val persistedFields: List<ValidatedField>,
    )

    /** What outlives its round of a record that the round found valid: what [finish] writes and registers. */
    private class GeneratedRecord(
        val containingFile: KSFile,
        val packageName: String,
        /** The name that [earlierRecords] finds the record's declaration by in a later round. */
        val qualifiedName: String,
        val binaryName: String,
        val kotlinReference: String,
        val codecSimpleName: String,
        val codecSource: String,
    )

    /** What [checkPersistedFieldOrderTarget] found of a symbol that KSP lists for `@PersistedFieldOrder`. */
    private sealed class OrderTarget {
        object Valid : OrderTarget()

        /** An error was logged. */
        object Invalid : OrderTarget()

        /** The check waits for a later round. [reason] is the error [finish] reports if it still waits then. */
        class Waits(val reason: String) : OrderTarget()
    }

    private class ValidatedField(
        val property: KSPropertyDeclaration,
        val name: String,
        val isVar: Boolean,
        val kind: FieldKind,
    )

    private sealed class FieldKind {
        class Scalar(val scalar: ScalarKind) : FieldKind()
        class NestedRecord(
            val declaration: KSClassDeclaration,
            val packageName: String,
            val binaryName: String,
            val kotlinReference: String,
        ) : FieldKind()
    }

    /** What generated code uses of Flinkt, the JDK and the standard library, and the alias it imports each under. */
    private enum class Import(val qualifiedName: String, val alias: String) {
        CODEC_CONTEXT("io.flinkt.codec.CodecContext", "_flinktCodecContext"),
        CODEC_FACTORY("io.flinkt.codec.CodecFactory", "_flinktCodecFactory"),
        GENERATED_CODEC("io.flinkt.codec.GeneratedCodec", "_flinktGeneratedCodec"),
        RECORD_FORMAT("io.flinkt.codec.RecordFormat", "_flinktRecordFormat"),

        /** `CodecContext.codec<T>()`, which only a codec with nested records calls. */
        NESTED_CODEC("io.flinkt.codec.codec", "_flinktCodec"),
        FIELD_SCHEMA("io.flinkt.schema.FieldSchema", "_flinktFieldSchema"),
        RECORD_SCHEMA("io.flinkt.schema.RecordSchema", "_flinktRecordSchema"),
        SCHEMA_TYPE("io.flinkt.schema.SchemaType", "_flinktSchemaType"),
        DATA_INPUT("java.io.DataInput", "_flinktDataInput"),
        DATA_OUTPUT("java.io.DataOutput", "_flinktDataOutput"),
        LIST_OF("kotlin.collections.listOf", "_flinktListOf"),
        GENERATED_TYPE_MODULE("io.flinkt.registry.GeneratedTypeModule", "_flinktGeneratedTypeModule"),
        MUTABLE_TYPE_REGISTRY("io.flinkt.registry.MutableTypeRegistry", "_flinktMutableTypeRegistry"),
        ;

        companion object {
            /** A codec's imports. */
            val CODEC: List<Import> = listOf(
                CODEC_CONTEXT, CODEC_FACTORY, GENERATED_CODEC, RECORD_FORMAT, NESTED_CODEC, FIELD_SCHEMA, RECORD_SCHEMA,
                SCHEMA_TYPE, DATA_INPUT, DATA_OUTPUT, LIST_OF,
            )

            /** The generated module's imports. */
            val MODULE: List<Import> = listOf(GENERATED_TYPE_MODULE, MUTABLE_TYPE_REGISTRY)
        }
    }

    private enum class ScalarKind(
        val kotlinName: String,
        val writeMethod: String,
        val readMethod: String,
    ) {
        BOOLEAN("kotlin.Boolean", "writeBoolean", "readBoolean"),
        BYTE("kotlin.Byte", "writeByte", "readByte"),
        SHORT("kotlin.Short", "writeShort", "readShort"),
        CHAR("kotlin.Char", "writeChar", "readChar"),
        INT("kotlin.Int", "writeInt", "readInt"),
        LONG("kotlin.Long", "writeLong", "readLong"),
        FLOAT("kotlin.Float", "writeFloat", "readFloat"),
        DOUBLE("kotlin.Double", "writeDouble", "readDouble"),
        STRING("kotlin.String", "writeString", "readString"),
    }

    private companion object {
        val MINIMUM_KOTLIN_VERSION: KotlinVersion = KotlinVersion(2, 4)

        const val FLINK_TYPE: String = "io.flinkt.FlinkType"
        const val PERSISTED_FIELD_ORDER: String = "io.flinkt.PersistedFieldOrder"
        const val GENERATED_MODULE_PACKAGE: String = "io.flinkt.generated"

        /** The import alias of a record's class in generated code, alone or with an index. */
        const val TYPE_ALIAS: String = "_flinktType"

        /** The import alias, with an index, of a record's codec in the generated module. */
        const val TYPE_CODEC_ALIAS: String = "_flinktTypeCodec"
        const val ORDER_RULE: String = "@PersistedFieldOrder orders the primary-constructor properties of a @FlinkType record"
        /** The persisted format's nesting budget, one level per record (docs/persisted-format.md). */
        const val MAX_NESTING_LEVELS: Int = 64

        /** What KSP names a parameter that is written `` `_` ``. */
        const val UNUSED_PARAMETER_NAME: String = "<unused var>"

        /** [NestingGraph.levels] of a declaration that reaches a cycle. */
        const val REACHES_CYCLE: Int = -1

        val SCALARS: Map<String, ScalarKind> = ScalarKind.entries.associateBy { it.kotlinName }

        val SUPPORTED_COLLECTION_NAMES: Set<String> = setOf(
            "kotlin.collections.List",
            "kotlin.collections.Map",
        )

        val UNSUPPORTED_COLLECTION_NAMES: Set<String> = setOf(
            "kotlin.collections.Set",
            "kotlin.collections.Collection",
            "kotlin.collections.Iterable",
            "kotlin.collections.MutableList",
            "kotlin.collections.MutableMap",
            "kotlin.collections.MutableSet",
            "kotlin.collections.MutableCollection",
            "kotlin.collections.MutableIterable",
            "kotlin.Array",
            "kotlin.BooleanArray",
            "kotlin.ByteArray",
            "kotlin.ShortArray",
            "kotlin.CharArray",
            "kotlin.IntArray",
            "kotlin.LongArray",
            "kotlin.FloatArray",
            "kotlin.DoubleArray",
        )
    }
}
