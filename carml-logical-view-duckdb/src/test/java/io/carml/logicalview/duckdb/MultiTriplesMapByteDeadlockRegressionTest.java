package io.carml.logicalview.duckdb;

import static org.assertj.core.api.Assertions.assertThat;

import io.carml.engine.rdf.RdfRmlMapper;
import io.carml.logicalview.DefaultLogicalViewEvaluatorFactory;
import io.carml.util.RmlMappingLoader;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.Objects;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.regex.Pattern;
import org.eclipse.rdf4j.model.Statement;
import org.eclipse.rdf4j.model.vocabulary.RDF;
import org.eclipse.rdf4j.rio.RDFFormat;
import org.eclipse.rdf4j.rio.Rio;
import org.eclipse.rdf4j.rio.helpers.AbstractRDFHandler;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import reactor.core.scheduler.Schedulers;

/**
 * Regression test for the byte-pipeline deadlock with high TriplesMap concurrency.
 */
class MultiTriplesMapByteDeadlockRegressionTest {

    @TempDir
    Path tempDir;

    private Connection duckDbConnection;

    @BeforeEach
    void setUp() throws SQLException {
        duckDbConnection = DriverManager.getConnection("jdbc:duckdb:");
    }

    @AfterEach
    void tearDown() throws SQLException {
        if (duckDbConnection != null && !duckDbConnection.isClosed()) {
            duckDbConnection.close();
        }
    }

    /**
     * Diagnostic ladder for the byte pipeline through the DuckDb evaluator. Single-TM is the
     * baseline (test scaffolding works); 4-TM detects deadlocks at low fan-in; 30-TM mirrors the
     * KGCW {@code mappings_30_5} shape at smaller scale: {@code numTms × 1000 rows × (1 rdf:type +
     * 5 PoMs)} byte arrays through the byte pipeline.
     */
    @ParameterizedTest(name = "{0} TriplesMaps → {1} bytes")
    @CsvSource({"1, 6000", "4, 24000", "30, 180000"})
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    void mapToNTriplesBytes_onDuckDbEvaluator_completes(int numTms, long expectedCount) throws IOException {
        var csvPath = tempDir.resolve("data.csv");
        writeCsv(csvPath, 1_000, 5);
        var triplesMaps = parseMapping(generateMapping(numTms, 5, csvPath));

        var mapper = RdfRmlMapper.builder()
                .triplesMaps(triplesMaps)
                .fileResolver(tempDir)
                .logicalViewEvaluatorFactory(new DuckDbLogicalViewEvaluatorFactory(duckDbConnection, tempDir))
                .build();

        // Count line terminators, not emitted arrays: the byte pipeline chunks by default, so each
        // emitted array is a ~64 KB chunk carrying many lines. Streaming reduce keeps this O(1) memory.
        var count = Objects.requireNonNullElse(
                mapper.mapToNTriplesBytes()
                        .reduce(0L, (lines, chunk) -> lines + countLineTerminators(chunk))
                        .block(),
                0L);

        assertThat(count).isEqualTo(expectedCount);
    }

    /**
     * 30-TM through the REACTIVE evaluator (no DuckDb). Disambiguates whether the deadlock is in
     * the engine's outer flatMap (would hang here too) or DuckDb-specific (would pass here).
     */
    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    void mapToNTriplesBytes_with30TriplesMapsOnReactiveEvaluator_completes() throws IOException {
        // Reactive evaluator resolves files via the resolver chain; absolute paths in
        // rml:FilePath get re-resolved against fileResolver(tempDir) producing a doubled path.
        // Use root "/" so absolute paths pass through unchanged.
        var csvPath = tempDir.resolve("data.csv");
        writeCsv(csvPath, 1_000, 5);
        var triplesMaps = parseMapping(generateMapping(30, 5, csvPath));

        var mapper = RdfRmlMapper.builder()
                .triplesMaps(triplesMaps)
                .fileResolver(java.nio.file.Path.of("/"))
                .logicalViewEvaluatorFactory(new DefaultLogicalViewEvaluatorFactory())
                .build();

        // Count line terminators, not emitted arrays: the byte pipeline chunks by default, so each
        // emitted array is a ~64 KB chunk carrying many lines. Streaming reduce keeps this O(1) memory.
        var count = Objects.requireNonNullElse(
                mapper.mapToNTriplesBytes()
                        .reduce(0L, (lines, chunk) -> lines + countLineTerminators(chunk))
                        .block(),
                0L);

        assertThat(count).isEqualTo(180_000L);
    }

    /**
     * Same 30-TM scenario but through the STATEMENT pipeline (mapper.map().count().block()) on
     * DuckDb evaluator. Confirms whether the bug is byte-pipeline-specific or affects the
     * Statement pipeline too.
     */
    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    void map_with30TriplesMapsOnDuckDbEvaluator_completes() throws IOException {
        var csvPath = tempDir.resolve("data.csv");
        writeCsv(csvPath, 1_000, 5);
        var triplesMaps = parseMapping(generateMapping(30, 5, csvPath));

        var mapper = RdfRmlMapper.builder()
                .triplesMaps(triplesMaps)
                .fileResolver(tempDir)
                .logicalViewEvaluatorFactory(new DuckDbLogicalViewEvaluatorFactory(duckDbConnection, tempDir))
                .build();

        var count = Objects.requireNonNullElse(mapper.map().count().block(), 0L);

        assertThat(count).isEqualTo(180_000L);
    }

    /**
     * High-fan-in byte-pipeline race guard at full trigger scale. At 100K rows per TriplesMap the
     * DuckDb evaluator streams tens of Arrow batches per TM, so the concurrent outer {@code flatMap}
     * sustains parallel access to the byte encoder throughout the run. A shared (non-thread-safe)
     * {@code NTriplesTermEncoder} corrupts its LRU cache under that access — surfacing as a
     * {@code ClassCastException} in {@code HashMap.resize}, silently truncated output, or a livelock
     * spinning on a cyclic bucket chain (caught here by the timeout). With a per-mapping encoder the
     * race is eliminated.
     *
     * <p>Verifies content, not just volume, at full scale: each byte chunk is folded through a
     * streaming {@link LineStats} verifier that keeps O(1) memory (nothing is materialized) yet still
     * asserts the exact triple count, the exact {@code rdf:type} count, and — per {@code rdf:type}
     * line — that the subject's TM index equals the class object's index. This catches a
     * count-preserving cross-TM cache substitution at the very scale that reproduces the race, which a
     * bare newline count would miss.
     *
     * <p>A small fixed thread pool drives the fan-out: the default {@code boundedElastic} scheduler
     * barely overlaps the mappings and does not reliably reproduce the high-fan-in concurrency, while
     * a bounded pool still forces sustained parallel encoder access and caps the thread count under
     * load.
     *
     * <p><strong>Expected to fail intermittently.</strong> This scale also reproduces a separate,
     * pre-existing multi-TM completion deadlock in the DuckDb iterator/completion path — unrelated to
     * the encoder race guarded here. Kept at full trigger scale as a deliberate guard; {@code @Disabled}
     * this until the multi-TM completion deadlock is fixed if the flakiness is intolerable, but do not
     * weaken the scale.
     */
    @RepeatedTest(5)
    @Timeout(value = 120, unit = TimeUnit.SECONDS)
    void mapToNTriplesBytes_highFanInMultiBatch_isRaceFreeAtFullScale() throws IOException {
        var numTms = 10;
        var rowsPerTm = 100_000;
        var numProps = 5;
        // Each row emits one rdf:type (from rml:class) plus one triple per property.
        var expectedTriples = (long) numTms * rowsPerTm * (numProps + 1);
        var expectedTypes = (long) numTms * rowsPerTm;

        var csvPath = tempDir.resolve("data.csv");
        writeCsv(csvPath, rowsPerTm, numProps);
        var triplesMaps = parseMapping(generateMapping(numTms, numProps, csvPath));

        // A bounded pool (not newCachedThreadPool) still reproduces the high fan-in while capping the
        // thread count, which could otherwise grow without ceiling while the completion deadlock is
        // unresolved.
        var scheduler = Schedulers.fromExecutorService(Executors.newFixedThreadPool(4), "duckdb-race-test");
        // The 3-arg factory takes ownership of the scheduler: close() disposes it (shutting the pool
        // down) and clears the factory's owned cache directories. The finally still disposes it if the
        // factory constructor throws before ownership transfers, so the pool never leaks (dispose is
        // idempotent).
        try (var factory = new DuckDbLogicalViewEvaluatorFactory(duckDbConnection, tempDir, scheduler)) {
            var mapper = RdfRmlMapper.builder()
                    .triplesMaps(triplesMaps)
                    .fileResolver(tempDir)
                    .logicalViewEvaluatorFactory(factory)
                    .build();

            // Streaming fold: accumulate counts + a per-TM isolation check across chunks so nothing is
            // retained. A corrupted encoder surfaces as a wrong triple count, a wrong rdf:type count,
            // or a cross-TM mismatch (thrown from within the fold).
            var stats = Objects.requireNonNull(mapper.mapToNTriplesBytes()
                    .reduce(new LineStats(), LineStats::accept)
                    .block());

            assertThat(stats.lines).isEqualTo(expectedTriples);
            assertThat(stats.types).isEqualTo(expectedTypes);
        } finally {
            scheduler.dispose();
        }
    }

    /**
     * Full-parse well-formedness guard for the high-fan-in byte pipeline, at a scale small enough to
     * materialize safely (~600K triples, ~50 MB). Runs the same concurrent multi-TM fan-out that
     * stresses the byte encoder, parses the full output through the Rio N-Triples parser (proving every
     * line is well-formed), and runs the same streaming {@link LineStats} verifier the full-scale guard
     * relies on — asserting the exact triple and {@code rdf:type} counts and per-TM isolation. Because
     * this run is deterministic, it also exercises that verifier; the full-scale
     * {@link #mapToNTriplesBytes_highFanInMultiBatch_isRaceFreeAtFullScale()} owns the content check at
     * the scale that reproduces the race.
     *
     * <p>This shares the multi-TM fan-out, so it can in principle intermittently hit the separate,
     * pre-existing multi-TM completion deadlock; empirically it completes well within the timeout at
     * this scale, but it is not immune.
     */
    @Test
    @Timeout(value = 120, unit = TimeUnit.SECONDS)
    void mapToNTriplesBytes_highFanInMultiBatch_perTmContentIsIsolated() throws IOException {
        var numTms = 10;
        var rowsPerTm = 10_000;
        var numProps = 5;
        // Each row emits one rdf:type (from rml:class) plus one triple per property.
        var expectedTriples = (long) numTms * rowsPerTm * (numProps + 1);
        var expectedTypes = (long) numTms * rowsPerTm;

        var csvPath = tempDir.resolve("data.csv");
        writeCsv(csvPath, rowsPerTm, numProps);
        var triplesMaps = parseMapping(generateMapping(numTms, numProps, csvPath));

        var scheduler = Schedulers.fromExecutorService(Executors.newFixedThreadPool(4), "duckdb-race-test");
        // The factory owns and disposes the scheduler on close(); the finally covers a constructor
        // failure before ownership transfers (dispose is idempotent).
        try (var factory = new DuckDbLogicalViewEvaluatorFactory(duckDbConnection, tempDir, scheduler);
                var out = new ByteArrayOutputStream()) {
            var mapper = RdfRmlMapper.builder()
                    .triplesMaps(triplesMaps)
                    .fileResolver(tempDir)
                    .logicalViewEvaluatorFactory(factory)
                    .build();

            // ~50 MB of triples — safe to materialize. Concurrent writes are safe:
            // ByteArrayOutputStream's mutators are synchronized.
            mapper.mapToNTriplesBytes().doOnNext(out::writeBytes).then().block();
            var bytes = out.toByteArray();

            // Rio parse proves every emitted line is well-formed N-Triples.
            assertThat(parseAndVerifyPerTm(bytes)).isEqualTo(expectedTriples);
            // Content + per-TM isolation via the streaming verifier (exercised here deterministically).
            var stats = new LineStats().accept(bytes);
            assertThat(stats.lines).isEqualTo(expectedTriples);
            assertThat(stats.types).isEqualTo(expectedTypes);
        } finally {
            scheduler.dispose();
        }
    }

    // generateMapping() emits subject IRIs as SUBJECT_IRI_PREFIX + {tmIndex} + "/" + {id} and class
    // IRIs as CLASS_IRI_PREFIX + {tmIndex}. Deriving the verification patterns from the same constants
    // keeps them from drifting out of sync with the generated mapping.
    private static final String SUBJECT_IRI_PREFIX = "http://ex.com/tm";
    private static final String CLASS_IRI_PREFIX = "http://example.com/Class";
    private static final String RDF_TYPE_IRI = RDF.TYPE.stringValue();
    private static final Pattern TM_SUBJECT = Pattern.compile(Pattern.quote(SUBJECT_IRI_PREFIX) + "(\\d+)/");
    // CLASS_OBJECT matches the object of a parsed rdf:type Statement (a stringValue with no surrounding
    // syntax); CLASS_OBJECT_IN_LINE matches the same IRI inside a raw N-Triples line, where it is
    // wrapped as {@code <...>}.
    private static final Pattern CLASS_OBJECT = Pattern.compile(Pattern.quote(CLASS_IRI_PREFIX) + "(\\d+)$");
    private static final Pattern CLASS_OBJECT_IN_LINE = Pattern.compile(Pattern.quote(CLASS_IRI_PREFIX) + "(\\d+)>");

    /**
     * Streaming, O(1)-memory verifier for the N-Triples byte stream. Fed serially (via {@code reduce},
     * or once over a materialized buffer), it tallies the total line count and the {@code rdf:type}
     * line count and, for each {@code rdf:type} line, asserts the subject's TM index equals the class
     * object's index — catching a cross-TM cache substitution without materializing the output.
     *
     * <p>Assumes each fed chunk ends on a line boundary (the byte pipeline emits whole lines); the
     * guard in {@link #accept(byte[])} fails loudly if that ever stops holding.
     */
    private static final class LineStats {
        private long lines;
        private long types;

        private LineStats accept(byte[] chunk) {
            if (chunk.length == 0) {
                return this;
            }
            if (chunk[chunk.length - 1] != '\n') {
                throw new AssertionError("Expected each byte chunk to end at a line boundary");
            }
            for (var line : new String(chunk, StandardCharsets.UTF_8).split("\n", -1)) {
                if (line.isEmpty()) {
                    continue;
                }
                lines++;
                if (line.contains(RDF_TYPE_IRI)) {
                    types++;
                    verifyPerTm(line);
                }
            }
            return this;
        }

        private static void verifyPerTm(String typeLine) {
            var subjectMatcher = TM_SUBJECT.matcher(typeLine);
            var objectMatcher = CLASS_OBJECT_IN_LINE.matcher(typeLine);
            if (!subjectMatcher.find()) {
                throw new AssertionError("rdf:type line subject does not match the expected TM template: " + typeLine);
            }
            if (!objectMatcher.find()) {
                throw new AssertionError("rdf:type line object does not match the expected class IRI: " + typeLine);
            }
            if (!subjectMatcher.group(1).equals(objectMatcher.group(1))) {
                throw new AssertionError("Cross-TM type mismatch: subject tm%s has rdf:type Class%s"
                        .formatted(subjectMatcher.group(1), objectMatcher.group(1)));
            }
        }
    }

    /**
     * Streams the output through the Rio N-Triples parser (proving every line is well-formed) and, for
     * each {@code rdf:type} statement, asserts the subject's TM index equals the class object's index.
     * Returns the parsed statement count.
     */
    private static long parseAndVerifyPerTm(byte[] data) throws IOException {
        var counter = new AtomicLong();
        var parser = Rio.createParser(RDFFormat.NTRIPLES);
        parser.setRDFHandler(new AbstractRDFHandler() {
            @Override
            public void handleStatement(Statement statement) {
                counter.incrementAndGet();
                if (!statement.getPredicate().equals(RDF.TYPE)) {
                    return;
                }
                var subject = statement.getSubject().stringValue();
                var object = statement.getObject().stringValue();
                var subjectMatcher = TM_SUBJECT.matcher(subject);
                var objectMatcher = CLASS_OBJECT.matcher(object);
                // Fail loudly when the IRIs no longer match the generated shape: a silent no-op here
                // would let a subject/class template change disable the cross-TM check unnoticed.
                if (!subjectMatcher.find()) {
                    throw new AssertionError("rdf:type subject does not match the expected TM template: " + subject);
                }
                if (!objectMatcher.find()) {
                    throw new AssertionError("rdf:type object does not match the expected class IRI: " + object);
                }
                if (!subjectMatcher.group(1).equals(objectMatcher.group(1))) {
                    throw new AssertionError("Cross-TM type mismatch: subject tm%s has rdf:type Class%s"
                            .formatted(subjectMatcher.group(1), objectMatcher.group(1)));
                }
            }
        });
        try (var in = new ByteArrayInputStream(data)) {
            parser.parse(in);
        }
        return counter.get();
    }

    /**
     * Counts N-Triples line terminators ({@code 0x0A}) in an emitted line or chunk. N-Triples
     * escapes every literal newline, and UTF-8 non-ASCII bytes are all {@code >= 0x80}, so each raw
     * {@code 0x0A} byte is exactly one statement terminator.
     */
    private static long countLineTerminators(byte[] bytes) {
        long count = 0;
        for (byte b : bytes) {
            if (b == '\n') {
                count++;
            }
        }
        return count;
    }

    private static void writeCsv(Path path, int rows, int numProps) throws IOException {
        var sb = new StringBuilder();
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

    private static String generateMapping(int numTms, int numProps, Path csvPath) {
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
                    .append("/{id}\" ;\n");
            sb.append("        rml:class <").append(CLASS_IRI_PREFIX).append(tm).append("> ]");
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

    private static java.util.Set<io.carml.model.TriplesMap> parseMapping(String turtle) {
        var stream = new ByteArrayInputStream(turtle.getBytes(StandardCharsets.UTF_8));
        return RmlMappingLoader.build().load(RDFFormat.TURTLE, stream);
    }
}
