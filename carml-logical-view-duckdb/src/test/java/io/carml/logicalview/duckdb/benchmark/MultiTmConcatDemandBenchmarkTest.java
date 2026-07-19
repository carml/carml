package io.carml.logicalview.duckdb.benchmark;

import static org.assertj.core.api.Assertions.assertThat;

import io.carml.engine.rdf.RdfRmlMapper;
import io.carml.logicalview.duckdb.DuckDbLogicalViewEvaluatorFactory;
import io.carml.model.TriplesMap;
import io.carml.util.RmlMappingLoader;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.eclipse.rdf4j.rio.RDFFormat;
import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import reactor.core.scheduler.Schedulers;

/**
 * End-to-end high-fan-in scale check for the byte pipeline over a mapping whose subject maps declare
 * no {@code rml:class}, so every row's leading byte source completes without emitting. Asserts exact
 * output volume at 15M triples through the real DuckDb evaluator, which a unit-scale test cannot.
 *
 * <p><strong>This is a scale and output-integrity test, not a deadlock guard.</strong> The
 * empty-leading-source shape it exercises is the one that can lose a concurrent {@code request}
 * signal, but this configuration was measured NOT to reproduce that stall: with the engine's
 * concatenation deliberately reverted to the affected operator, all repetitions still passed. The
 * DuckDb evaluator's per-batch latency and its concurrency semaphore stagger the mappings too much
 * to hit the interleaving reliably, and the bounded pool this test uses cannot reproduce the
 * unbounded per-task threading the CLI runs with. The guard for demand loss is
 * {@code FluxesConcurrentDemandTest} in {@code carml-commons} — which was verified to fail when the
 * concatenation regresses — backed by the S4 scenario in the local-baseline benchmark suite.
 *
 * <p>The sibling {@code MultiTriplesMapByteDeadlockRegressionTest} covers a different concern
 * (a shared-encoder data race) and a different shape: its subject maps all declare {@code rml:class},
 * so its leading source always emits.
 *
 * <p>Output is verified by a streaming fold that keeps O(1) memory — 15M triples are far too many to
 * materialize — asserting the exact triple count so a silently truncated stream fails loudly.
 *
 * <p>Excluded from the default test run via {@code <exclude>**\/benchmark/**</exclude>}; run
 * explicitly with {@code mvn -Pbenchmark test -pl carml-logical-view-duckdb
 * -Dtest=MultiTmConcatDemandBenchmarkTest}.
 */
class MultiTmConcatDemandBenchmarkTest {

    private static final int NUM_TMS = 30;

    private static final int ROWS = 100_000;

    private static final int NUM_PROPS = 5;

    /** No {@code rml:class} is generated, so every row emits exactly one triple per property. */
    private static final long EXPECTED_TRIPLES = (long) NUM_TMS * ROWS * NUM_PROPS;

    private static final String SUBJECT_IRI_PREFIX = "http://ex.com/tm";

    @TempDir
    Path tempDir;

    // A healthy run of this shape lands around 20s, so 120s is a wide margin for a loaded or slower
    // machine while still failing a stalled pipeline in bounded time rather than hanging the build.
    @RepeatedTest(3)
    @Timeout(value = 120, unit = TimeUnit.SECONDS)
    void mapToNTriplesBytes_highFanInWithoutSubjectClass_completesWithFullOutput() throws IOException {
        var csvPath = tempDir.resolve("data.csv");
        writeCsv(csvPath, ROWS, NUM_PROPS);
        var mappingTurtle = generateClasslessMapping(NUM_TMS, NUM_PROPS, csvPath);

        // Pins the trigger shape at its source: adding rml:class here would make the leading concat
        // source non-empty and silently turn this into a plain throughput test.
        assertThat(mappingTurtle)
                .as("subject maps must declare no rml:class, so the leading per-row byte source is empty")
                .doesNotContain("rml:class");

        var triplesMaps = parseMapping(mappingTurtle);

        // A bounded pool (rather than a cached one) sustains the overlap between mappings while
        // capping thread growth: a hang would otherwise keep the pool expanding.
        var scheduler = Schedulers.fromExecutorService(Executors.newFixedThreadPool(4), "duckdb-concat-demand");
        // The factory takes ownership of the scheduler and disposes it on close(); the finally covers
        // a failure before ownership transfers, so the pool never leaks (dispose is idempotent).
        try (var factory = DuckDbLogicalViewEvaluatorFactory.createOnDisk(scheduler, "1GB")) {
            factory.setFileBasePath(tempDir);
            var mapper = RdfRmlMapper.builder()
                    .triplesMaps(triplesMaps)
                    .fileResolver(tempDir)
                    .logicalViewEvaluatorFactory(factory)
                    .build();

            var start = System.nanoTime();
            var count = Objects.requireNonNull(mapper.mapToNTriplesBytes()
                    .reduce(0L, MultiTmConcatDemandBenchmarkTest::countLines)
                    .block());
            var durationSec = (System.nanoTime() - start) / 1_000_000_000L;

            System.err.printf(
                    "[CONCAT-DEMAND] %d TMs x %d rows x %d props -> %d triples (expected %d) in %ds%n",
                    NUM_TMS, ROWS, NUM_PROPS, count, EXPECTED_TRIPLES, durationSec);

            assertThat(count).isEqualTo(EXPECTED_TRIPLES);
        } finally {
            scheduler.dispose();
        }
    }

    /**
     * Streaming, O(1)-memory line counter: tallies newlines straight off each chunk without
     * decoding or splitting it, so counting stays cheap at eight-figure line counts and nothing is
     * retained between chunks.
     *
     * <p>Assumes each chunk ends on a line boundary (the byte pipeline emits whole lines); the guard
     * fails loudly if that ever stops holding, since a partial trailing line would be miscounted.
     */
    private static long countLines(long tally, byte[] chunk) {
        if (chunk.length == 0) {
            return tally;
        }
        if (chunk[chunk.length - 1] != '\n') {
            throw new AssertionError("Expected each byte chunk to end at a line boundary");
        }
        var lines = 0L;
        for (var b : chunk) {
            if (b == '\n') {
                lines++;
            }
        }
        return tally + lines;
    }

    private static void writeCsv(Path path, int rows, int numProps) throws IOException {
        var sb = new StringBuilder(rows * 16 * (numProps + 1));
        sb.append("id");
        for (int p = 0; p < numProps; p++) {
            sb.append(",p").append(p);
        }
        sb.append('\n');
        for (int i = 0; i < rows; i++) {
            sb.append(i);
            for (int p = 0; p < numProps; p++) {
                sb.append(",v").append(p).append('_').append(i);
            }
            sb.append('\n');
        }
        Files.writeString(path, sb.toString(), StandardCharsets.UTF_8);
    }

    /**
     * Builds a mapping of {@code numTms} TriplesMaps over one shared CSV, each with a template
     * subject map that deliberately carries <em>no</em> {@code rml:class} and {@code numProps}
     * predicate-object maps.
     */
    private static String generateClasslessMapping(int numTms, int numProps, Path csvPath) {
        var absPath = csvPath.toAbsolutePath().toString();
        var sb = new StringBuilder();
        sb.append("@base <http://ex.com/> .\n");
        sb.append("@prefix rml: <http://w3id.org/rml/> .\n");
        sb.append("@prefix ql: <http://semweb.mmlab.be/ns/ql#> .\n");
        sb.append("@prefix ex: <http://example.com/> .\n\n");

        for (int tm = 0; tm < numTms; tm++) {
            sb.append("<#TriplesMap").append(tm).append("> a rml:TriplesMap ;\n");
            sb.append("    rml:logicalSource [ a rml:LogicalSource ;\n");
            sb.append("        rml:referenceFormulation ql:CSV ;\n");
            sb.append("        rml:source [ a rml:FilePath ;\n");
            sb.append("            rml:path \"").append(absPath).append("\" ] ] ;\n");
            sb.append("    rml:subjectMap [ rml:template \"")
                    .append(SUBJECT_IRI_PREFIX)
                    .append(tm)
                    .append("/{id}\" ]");
            for (int p = 0; p < numProps; p++) {
                sb.append(" ;\n");
                sb.append("    rml:predicateObjectMap [\n");
                sb.append("        rml:predicateMap [ rml:constant ex:p")
                        .append(p)
                        .append(" ] ;\n");
                sb.append("        rml:objectMap [ rml:reference \"p").append(p).append("\" ] ]");
            }
            sb.append(" .\n\n");
        }

        return sb.toString();
    }

    private static Set<TriplesMap> parseMapping(String turtle) {
        var stream = new ByteArrayInputStream(turtle.getBytes(StandardCharsets.UTF_8));
        return RmlMappingLoader.build().load(RDFFormat.TURTLE, stream);
    }
}
