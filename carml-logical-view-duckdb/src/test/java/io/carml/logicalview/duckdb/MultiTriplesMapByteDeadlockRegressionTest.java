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

        var count =
                Objects.requireNonNullElse(mapper.mapToNTriplesBytes().count().block(), 0L);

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

        var count =
                Objects.requireNonNullElse(mapper.mapToNTriplesBytes().count().block(), 0L);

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
     * High-fan-in byte-pipeline race regression (Task 10.1). At 100K rows per TriplesMap the DuckDb
     * evaluator streams ~49 Arrow batches per TM, so the concurrent outer {@code flatMap} sustains
     * parallel access to the byte encoder throughout the run. A shared (non-thread-safe)
     * {@code NTriplesTermEncoder} corrupts its LRU cache under that access — surfacing as a
     * {@code ClassCastException} in {@code HashMap.resize}, silently truncated output, or a livelock
     * spinning on a cyclic bucket chain (caught here by the timeout). With a per-mapping encoder the
     * encoder race is eliminated.
     *
     * <p>Uses an unbounded one-thread-per-task executor (cached platform threads — the core module
     * targets Java 17, so not virtual threads, but the same per-task fan-out the CLI's virtual-thread
     * scheduler produces). The default {@code boundedElastic} scheduler barely overlaps the mappings
     * and does not reliably reproduce the high-fan-in concurrency (QA finding, 2026-07-17). Asserts the
     * exact triple count (catches
     * truncation / crash / livelock / deadlock) and, per {@code rdf:type} statement, that the
     * subject's TM index matches the class object's index (catches a cross-TM cache substitution that
     * would preserve line count and parseability).
     *
     * <p><strong>Expected to fail intermittently until Task 10.22 lands.</strong> This scale + scheduler
     * also reproduces the still-open multi-TM completion deadlock (Task 10.22) — a separate, pre-existing
     * bug in the DuckDb-iterator/completion path, not the encoder race fixed here. Kept at full trigger
     * scale as a deliberate guard for both; it will go green when 10.22 is fixed. {@code @Disabled} it
     * with a reference to 10.22 if CI flakiness is intolerable before then; do NOT weaken the scale.
     */
    @RepeatedTest(5)
    @Timeout(value = 120, unit = TimeUnit.SECONDS)
    void mapToNTriplesBytes_highFanInMultiBatch_isRaceFreeAndParseable() throws IOException {
        var numTms = 10;
        var rowsPerTm = 100_000;
        var numProps = 5;
        // Each row emits one rdf:type (from rml:class) plus one triple per property.
        var expectedTriples = (long) numTms * rowsPerTm * (numProps + 1);

        var csvPath = tempDir.resolve("data.csv");
        writeCsv(csvPath, rowsPerTm, numProps);
        var triplesMaps = parseMapping(generateMapping(numTms, numProps, csvPath));

        var scheduler = Schedulers.fromExecutorService(Executors.newCachedThreadPool(), "duckdb-race-test");
        try {
            var mapper = RdfRmlMapper.builder()
                    .triplesMaps(triplesMaps)
                    .fileResolver(tempDir)
                    .logicalViewEvaluatorFactory(
                            new DuckDbLogicalViewEvaluatorFactory(duckDbConnection, tempDir, scheduler))
                    .build();

            // Stream straight into a single (synchronized) buffer — avoids retaining a multi-million
            // element List. Concurrent writes are safe and line order is irrelevant to the assertions.
            var out = new ByteArrayOutputStream();
            mapper.mapToNTriplesBytes().doOnNext(out::writeBytes).then().block();
            var bytes = out.toByteArray();

            assertThat(countNewlines(bytes)).isEqualTo(expectedTriples);
            assertThat(parseAndVerifyPerTm(bytes)).isEqualTo(expectedTriples);
        } finally {
            scheduler.dispose();
        }
    }

    private static long countNewlines(byte[] data) {
        long count = 0;
        for (var b : data) {
            if (b == '\n') {
                count++;
            }
        }
        return count;
    }

    private static final Pattern TM_SUBJECT = Pattern.compile("http://ex\\.com/tm(\\d+)/");
    private static final Pattern CLASS_OBJECT = Pattern.compile("http://example\\.com/Class(\\d+)$");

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
                if (statement.getPredicate().equals(RDF.TYPE)) {
                    var subjectMatcher =
                            TM_SUBJECT.matcher(statement.getSubject().stringValue());
                    var objectMatcher =
                            CLASS_OBJECT.matcher(statement.getObject().stringValue());
                    if (subjectMatcher.find()
                            && objectMatcher.find()
                            && !subjectMatcher.group(1).equals(objectMatcher.group(1))) {
                        throw new AssertionError("Cross-TM type mismatch: subject tm%s has rdf:type Class%s"
                                .formatted(subjectMatcher.group(1), objectMatcher.group(1)));
                    }
                }
            }
        });
        try (var in = new ByteArrayInputStream(data)) {
            parser.parse(in);
        }
        return counter.get();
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
            sb.append("    rml:subjectMap [ rml:template \"http://ex.com/tm")
                    .append(tm)
                    .append("/{id}\" ;\n");
            sb.append("        rml:class ex:Class").append(tm).append(" ]");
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
