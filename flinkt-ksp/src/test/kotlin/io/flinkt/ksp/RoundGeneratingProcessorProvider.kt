package io.flinkt.ksp

import com.google.devtools.ksp.processing.Dependencies
import com.google.devtools.ksp.processing.Resolver
import com.google.devtools.ksp.processing.SymbolProcessor
import com.google.devtools.ksp.processing.SymbolProcessorEnvironment
import com.google.devtools.ksp.processing.SymbolProcessorProvider
import com.google.devtools.ksp.symbol.KSAnnotated
import java.io.File

/**
 * A stand-in for another user processor, for [KspRoundsTest]: in its `n`th round it generates each `.kt` file of the
 * directory `<flinkt.test.roundSources>/<n>`, under its own name, so a compilation gets sources in rounds 1, 2, 3
 * and so on. KSP runs a further round whenever a round generated a file.
 */
class RoundGeneratingProcessorProvider : SymbolProcessorProvider {
    override fun create(environment: SymbolProcessorEnvironment): SymbolProcessor {
        val root = File(environment.options.getValue(OPTION))
        return object : SymbolProcessor {
            private var round = 0

            override fun process(resolver: Resolver): List<KSAnnotated> {
                round++
                val files = File(root, round.toString()).listFiles { file -> file.extension == "kt" }.orEmpty()
                for (file in files.sortedBy { it.name }) {
                    environment.codeGenerator
                        .createNewFile(Dependencies(aggregating = false), "", file.nameWithoutExtension)
                        .bufferedWriter()
                        .use { it.write(file.readText()) }
                }
                return emptyList()
            }
        }
    }

    companion object {
        const val OPTION: String = "flinkt.test.roundSources"
    }
}
