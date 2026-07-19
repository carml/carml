package io.carml.util;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.File;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;

/**
 * Guards the project-wide rule that sequential concatenation is expressed through {@link Fluxes} and
 * nowhere else, so the operator choice documented on that class cannot be undone by a stray
 * {@code concatWith} or {@code thenMany} in new code.
 *
 * <p>Scanning source text rather than bytecode keeps the failure message pointed at the file a
 * developer has to edit, and catches the pattern in comments and javadoc snippets too. Javadoc
 * references to the forbidden operators therefore use the {@code Type#member} form, which the scan
 * does not match.
 *
 * <p>The scan covers <em>every</em> module's main sources, not just this one. {@link Fluxes} lives in
 * commons so that every module can reach it, which leaves no module with a reason to hand-roll a
 * concatenation; restricting the scan to the module that happens to host the helper would leave the
 * rule unenforced exactly where the defect was found.
 */
class SequentialConcatConventionTest {

    private static final String MAIN_SOURCE_SEGMENT = "%1$ssrc%1$smain%1$sjava%1$s".formatted(File.separator);

    /** {@link Fluxes} is the one place allowed to call {@code Flux.concat} directly. */
    private static final Set<String> CONCAT_HELPER = Set.of("Fluxes.java");

    @Test
    void mainSources_containNoConcatWithCalls() throws IOException {
        assertThat(sourceFilesContaining(".concatWith(", Set.of()))
                .as("Flux#concatWith is backed by FluxConcatArray, which drops a concurrent request signal when"
                        + " one of its sources completes without emitting, stalling the mapping pipeline."
                        + " Use Fluxes.concatSequential instead.")
                .isEmpty();
    }

    @Test
    void mainSources_containNoThenManyCalls() throws IOException {
        assertThat(sourceFilesContaining(".thenMany(", Set.of()))
                .as("Mono#thenMany assembles Flux.concat(ignoreElement(), other), so it is FluxConcatArray with a"
                        + " lead that is empty by construction: every subscription crosses the source switch that"
                        + " drops a concurrent request. Use Fluxes.concatAfter instead.")
                .isEmpty();
    }

    @Test
    void mainSources_containNoStartWithCalls() throws IOException {
        assertThat(sourceFilesContaining(".startWith(", Set.of()))
                .as("Flux#startWith is concat(publisher, this), the same FluxConcatArray operator with the same"
                        + " dropped-request defect. Use Fluxes.concatSequential instead.")
                .isEmpty();
    }

    @Test
    void mainSources_containNoDirectFluxConcatCallsOutsideTheHelper() throws IOException {
        assertThat(sourceFilesContaining("Flux.concat(", CONCAT_HELPER))
                .as("Fluxes.concatSequential is the single entry point for sequential concatenation, so the"
                        + " FluxConcatIterable-over-FluxConcatArray choice stays greppable."
                        + " Call it instead of Flux.concat.")
                .isEmpty();
    }

    private static List<String> sourceFilesContaining(String snippet, Set<String> allowedFileNames) throws IOException {
        var reactorRoot = reactorRoot();

        try (var sources = Files.walk(reactorRoot)) {
            var offenders = sources.filter(SequentialConcatConventionTest::isMainSource)
                    .filter(path ->
                            !allowedFileNames.contains(path.getFileName().toString()))
                    .filter(path -> readString(path).contains(snippet))
                    .map(path -> reactorRoot.relativize(path).toString())
                    .sorted()
                    .toList();

            // A scan that silently finds nothing to look at would be a guard that guards nothing.
            assertThat(scannedFileCount(reactorRoot))
                    .as("main sources found under the reactor root %s", reactorRoot)
                    .isGreaterThan(100);

            return offenders;
        }
    }

    /**
     * Walks up from the working directory (the module base dir under Surefire) to the multi-module
     * reactor root, identified by the aggregator {@code pom.xml} that lists {@code <modules>}.
     */
    private static Path reactorRoot() {
        for (var candidate = Path.of("").toAbsolutePath(); candidate != null; candidate = candidate.getParent()) {
            var pom = candidate.resolve("pom.xml");
            if (Files.isRegularFile(pom) && readString(pom).contains("<modules>")) {
                return candidate;
            }
        }
        throw new IllegalStateException("Could not locate the reactor root from %s"
                .formatted(Path.of("").toAbsolutePath()));
    }

    private static boolean isMainSource(Path path) {
        return path.getFileName().toString().endsWith(".java")
                && path.toString().contains(MAIN_SOURCE_SEGMENT);
    }

    private static long scannedFileCount(Path reactorRoot) throws IOException {
        try (var sources = Files.walk(reactorRoot)) {
            return sources.filter(SequentialConcatConventionTest::isMainSource).count();
        }
    }

    private static String readString(Path path) {
        try {
            return Files.readString(path, StandardCharsets.UTF_8);
        } catch (IOException exception) {
            throw new UncheckedIOException("Could not read %s".formatted(path), exception);
        }
    }
}
