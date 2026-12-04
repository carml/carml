package io.carml.logicalview.duckdb.benchmark;

import static org.assertj.core.api.Assertions.assertThat;

import io.carml.engine.rdf.RdfRmlMapper;
import io.carml.logicalview.directserialization.DirectSerializationOutcome;
import io.carml.logicalview.directserialization.OutputFormat;
import io.carml.logicalview.duckdb.DuckDbLogicalViewEvaluatorFactory;
import io.carml.util.RmlMappingLoader;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.eclipse.rdf4j.rio.RDFFormat;
import org.jspecify.annotations.NonNull;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Sizes the shape the direct path meets in the KGCW cells: many TriplesMaps over one source, so the
 * combined query is one {@code WITH} clause of ~30 CTEs feeding a union of ~180 branches.
 *
 * <p>What it is for is the shape, not the number. DuckDB does not eliminate a repeated derived table,
 * so branch count is the variable that decided whether the single-CTE restructuring paid off at all;
 * a wide union is where a regression in that structure would first show. The absolute timings here
 * are a laptop's and are not a gate.
 *
 * <p>Excluded from the default test run; run with {@code mvn -Pbenchmark test -pl
 * carml-logical-view-duckdb -Dtest=DirectSerializationWideUnionBenchmarkTest}.
 */
class DirectSerializationWideUnionBenchmarkTest {

    private static final int TRIPLES_MAPS = 30;

    private static final int POMS_PER_MAP = 5;

    private static final int ROWS = 100_000;

    @TempDir
    Path tempDir;

    @Test
    void wideUnion_directPathAndBytePipeline_produceTheSameCountAtComparableCost() throws Exception {
        writeSource();
        var triplesMaps = RmlMappingLoader.build()
                .load(RDFFormat.TURTLE, new ByteArrayInputStream(mapping().getBytes(StandardCharsets.UTF_8)));

        var bytePipelineNanos = System.nanoTime();
        var bytePipelineLines = runBytePipeline(triplesMaps);
        bytePipelineNanos = System.nanoTime() - bytePipelineNanos;

        var directNanos = System.nanoTime();
        var outcome = runDirect(triplesMaps);
        directNanos = System.nanoTime() - directNanos;

        assertThat(outcome).isInstanceOf(DirectSerializationOutcome.Written.class);
        var directLines = ((DirectSerializationOutcome.Written) outcome).statementCount();
        assertThat(directLines).isEqualTo(bytePipelineLines);

        System.out.printf(
                "wide union: %d TriplesMaps x %d POMs over %,d rows -> %,d statements%n"
                        + "  byte pipeline: %,d ms%n  direct       : %,d ms%n",
                TRIPLES_MAPS, POMS_PER_MAP, ROWS, directLines, bytePipelineNanos / 1_000_000, directNanos / 1_000_000);
    }

    private long runBytePipeline(Set<io.carml.model.TriplesMap> triplesMaps) throws SQLException, IOException {
        try (var factory =
                new DuckDbLogicalViewEvaluatorFactory(DriverManager.getConnection("jdbc:duckdb:"), tempDir)) {
            var mapper = RdfRmlMapper.builder()
                    .triplesMaps(triplesMaps)
                    .fileResolver(tempDir)
                    .logicalViewEvaluatorFactory(factory)
                    .build();

            var counter = new LineCountingStream(
                    new java.io.BufferedOutputStream(Files.newOutputStream(tempDir.resolve("wide-union-bytes.nt"))));
            try (OutputStream out = counter) {
                mapper.mapToNTriplesBytes().toStream().forEach(bytes -> {
                    try {
                        out.write(bytes);
                    } catch (IOException e) {
                        throw new java.io.UncheckedIOException(e);
                    }
                });
            }
            return counter.lines;
        }
    }

    private DirectSerializationOutcome runDirect(Set<io.carml.model.TriplesMap> triplesMaps) throws SQLException {
        try (var factory =
                new DuckDbLogicalViewEvaluatorFactory(DriverManager.getConnection("jdbc:duckdb:"), tempDir)) {
            var mapper = RdfRmlMapper.builder()
                    .triplesMaps(triplesMaps)
                    .fileResolver(tempDir)
                    .logicalViewEvaluatorFactory(factory)
                    .build();

            return mapper.tryMapDirectToFile(tempDir.resolve("wide-union.nt"), OutputFormat.NTRIPLES);
        }
    }

    private void writeSource() throws IOException {
        var csv = IntStream.range(0, ROWS)
                .mapToObj(row -> "%d,name%d,tenant%d".formatted(row, row, row % 7))
                .collect(Collectors.joining("\n", "id,name,tenant\n", "\n"));
        Files.writeString(tempDir.resolve("data.csv"), csv, StandardCharsets.UTF_8);
    }

    private static String mapping() {
        var maps = IntStream.range(0, TRIPLES_MAPS)
                .mapToObj(DirectSerializationWideUnionBenchmarkTest::triplesMap)
                .collect(Collectors.joining("\n"));
        return """
                @prefix rml: <http://w3id.org/rml/> .
                @prefix ex: <http://example.org/> .

                """ + maps;
    }

    private static String triplesMap(int index) {
        var poms = IntStream.range(0, POMS_PER_MAP)
                .mapToObj(pom -> """
                          rml:predicateObjectMap [
                            rml:predicate ex:p%d_%d ;
                            rml:objectMap [ rml:reference "%s" ] ] ;
                        """.formatted(index, pom, pom % 2 == 0 ? "name" : "tenant"))
                .collect(Collectors.joining());

        return """
                ex:Mapping%d a rml:TriplesMap ;
                  rml:logicalSource [
                    rml:source [ a rml:RelativePathSource ; rml:root rml:MappingDirectory ; rml:path "data.csv" ] ;
                    rml:referenceFormulation rml:CSV ] ;
                  rml:subjectMap [ rml:template "http://example.org/m%d/{id}" ] ;
                %s.
                """.formatted(
                        index,
                        index,
                        poms.stripTrailing().substring(0, poms.stripTrailing().length() - 1));
    }

    /**
     * Writes the byte pipeline's output to a file while counting its lines, so both arms pay the same
     * disk I/O — comparing a file write against an in-memory count would flatter the byte pipeline by
     * the size of the output, which at this scale is over a gigabyte.
     */
    private static final class LineCountingStream extends OutputStream {

        private final OutputStream delegate;

        private long lines;

        private LineCountingStream(OutputStream delegate) {
            this.delegate = delegate;
        }

        @Override
        public void write(int b) throws IOException {
            delegate.write(b);
            if (b == '\n') {
                lines++;
            }
        }

        @Override
        public void write(byte @NonNull [] bytes, int offset, int length) throws IOException {
            delegate.write(bytes, offset, length);
            for (var index = offset; index < offset + length; index++) {
                if (bytes[index] == '\n') {
                    lines++;
                }
            }
        }

        @Override
        public void close() throws IOException {
            delegate.close();
        }
    }
}
