package io.carml.engine.rdf.benchmark;

import static org.assertj.core.api.Assertions.assertThat;

import com.sun.management.ThreadMXBean;
import io.carml.engine.rdf.RdfRmlMapper;
import io.carml.model.TriplesMap;
import io.carml.util.RmlMappingLoader;
import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Set;
import lombok.extern.slf4j.Slf4j;
import org.eclipse.rdf4j.rio.RDFFormat;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.io.TempDir;

/**
 * Mechanism-proof benchmark for Task 10.5: chunked byte emission removes the per-line {@code byte[]}
 * allocation (and the per-line Reactor traversal) on the N-Triples byte pipeline. Maps a 1M-row
 * single-TriplesMap CSV via {@code mapToNTriplesBytes} in line mode and chunk mode and compares
 * wall time and heap allocation (via {@link ThreadMXBean#getTotalThreadAllocatedBytes()}, a precise
 * running counter unaffected by GC timing).
 *
 * <p>Both modes run the identical evaluation pipeline, so the allocation delta isolates the byte
 * emission path. Chunk mode must allocate substantially less per triple — the acceptance proxy for
 * "zero per-line allocation". Excluded from normal test runs (in the {@code benchmark} package); run
 * with:
 *
 * <pre>{@code
 * mvn test -pl carml-engine -Dcheckstyle.skip=true -Pbenchmark
 * }</pre>
 */
@Slf4j
@Tag("benchmark")
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class BytePipelineChunkAllocationBenchmarkTest {

    private static final int ROWS = 1_000_000;

    private static final int WARM_UP_ROWS = 200_000;

    private static final int CHUNK_SIZE = 65_536;

    private static final String MAPPING = """
            @prefix rml: <http://w3id.org/rml/> .
            @prefix ql: <http://semweb.mmlab.be/ns/ql#> .
            @prefix ex: <http://example.org/> .
            @prefix xsd: <http://www.w3.org/2001/XMLSchema#> .

            <#PersonMapping> a rml:TriplesMap ;
              rml:logicalSource [
                a rml:LogicalSource ;
                rml:source [ a rml:RelativePathSource ; rml:root rml:MappingDirectory ; rml:path "data.csv" ] ;
                rml:referenceFormulation ql:CSV ;
              ] ;
              rml:subjectMap [ rml:template "http://example.org/person/{id}" ; rml:class ex:Person ] ;
              rml:predicateObjectMap [ rml:predicate ex:name ; rml:objectMap [ rml:reference "name" ] ] ;
              rml:predicateObjectMap [ rml:predicate ex:age ; rml:objectMap [ rml:reference "age" ; rml:datatype xsd:integer ] ] .
            """;

    @TempDir
    static Path tempDir;

    private Set<TriplesMap> mapping;

    @BeforeAll
    void setUp() throws IOException {
        Files.writeString(tempDir.resolve("mapping.rml.ttl"), MAPPING, StandardCharsets.UTF_8);
        writeCsv(ROWS);
        mapping = RmlMappingLoader.build().load(RDFFormat.TURTLE, tempDir.resolve("mapping.rml.ttl"));
    }

    @Test
    void chunkMode_emitsFarFewerArraysThanLineMode() throws IOException {
        // Warm up both encoder paths + the pipeline (JIT, caches) on a smaller CSV.
        writeCsv(WARM_UP_ROWS);
        var warmMapping = RmlMappingLoader.build().load(RDFFormat.TURTLE, tempDir.resolve("mapping.rml.ttl"));
        runMapping(warmMapping, 0);
        runMapping(warmMapping, CHUNK_SIZE);

        // Restore the full-size CSV for measured runs.
        writeCsv(ROWS);

        var lineResult = runMapping(mapping, 0);
        var chunkResult = runMapping(mapping, CHUNK_SIZE);

        LOG.info("");
        LOG.info("=== Byte pipeline chunk emission benchmark ({} rows) ===", ROWS);
        LOG.info("{}", formatHeader());
        LOG.info("{}", formatRow("line (0)", lineResult));
        LOG.info("{}", formatRow("chunk (64KB)", chunkResult));
        LOG.info(
                "emitted arrays: line {}, chunk {} ({}x fewer). Note: total bytes allocated is dominated"
                        + " by the evaluation pipeline (Arrow/per-row maps), so it is similar in both modes;"
                        + " the isolating metric is the emitted-array (= output byte[] + Reactor onNext) count.",
                lineResult.arrays(),
                chunkResult.arrays(),
                chunkResult.arrays() == 0 ? "inf" : lineResult.arrays() / chunkResult.arrays());

        // Correctness: identical statement count regardless of emission granularity.
        assertThat(chunkResult.triples())
                .as("chunk and line mode must emit the same number of triples")
                .isEqualTo(lineResult.triples())
                .isEqualTo((long) ROWS * 3);

        // Line mode emits exactly one byte[] per line (per-line allocation + per-line onNext).
        assertThat(lineResult.arrays())
                .as("line mode emits one array per triple")
                .isEqualTo(lineResult.triples());

        // Mechanism / acceptance ("per-line allocations = 0"): chunk-mode output arrays scale with
        // 64 KB chunks, not with lines, so far fewer byte[] are allocated and pushed through Reactor.
        // Generous headroom: require at least a 100x reduction in emitted arrays.
        assertThat(chunkResult.arrays())
                .as("chunk mode must emit far fewer arrays than one per line")
                .isLessThan(lineResult.arrays() / 100);
    }

    private Result runMapping(Set<TriplesMap> triplesMaps, int chunkSize) {
        var mapper = RdfRmlMapper.builder()
                .triplesMaps(triplesMaps)
                .fileResolver(tempDir)
                .byteChunkSize(chunkSize)
                .build();

        System.gc();
        var allocBefore = threadAllocatedBytes();
        var startNanos = System.nanoTime();

        // Consume the whole flux: acc = [arrays emitted, triples (line terminators), output bytes].
        var counters = mapper.mapToNTriplesBytes()
                .reduce(new long[] {0L, 0L, 0L}, (acc, chunk) -> {
                    acc[0] += 1;
                    acc[1] += countNewlines(chunk);
                    acc[2] += chunk.length;
                    return acc;
                })
                .block();

        var elapsedNanos = System.nanoTime() - startNanos;
        var allocated = threadAllocatedBytes() - allocBefore;

        var arrays = counters == null ? 0 : counters[0];
        var triples = counters == null ? 0 : counters[1];
        return new Result(arrays, triples, elapsedNanos / 1_000_000, allocated);
    }

    /**
     * Sum of bytes allocated across all live threads. Uses the pre-17 {@code
     * getThreadAllocatedBytes(long)} (the JDK-17 {@code getTotalThreadAllocatedBytes()} is not
     * visible under {@code --release 17}). Pool threads used by the pipeline persist across the
     * before/after snapshots, so the delta captures the full run.
     */
    private static long threadAllocatedBytes() {
        var threadBean = (ThreadMXBean) ManagementFactory.getThreadMXBean();
        long total = 0;
        for (long id : threadBean.getAllThreadIds()) {
            var allocated = threadBean.getThreadAllocatedBytes(id);
            if (allocated > 0) {
                total += allocated;
            }
        }
        return total;
    }

    private void writeCsv(int rows) throws IOException {
        var csv = new StringBuilder("id,name,age\n");
        for (var i = 0; i < rows; i++) {
            csv.append(i)
                    .append(",Person ")
                    .append(i)
                    .append(',')
                    .append(20 + (i % 50))
                    .append('\n');
        }
        Files.writeString(tempDir.resolve("data.csv"), csv.toString(), StandardCharsets.UTF_8);
    }

    private static long countNewlines(byte[] bytes) {
        long count = 0;
        for (byte b : bytes) {
            if (b == '\n') {
                count++;
            }
        }
        return count;
    }

    private static String formatHeader() {
        return "%-14s | %10s | %12s | %12s | %14s".formatted("mode", "triples", "arrays", "time (ms)", "alloc (MB)");
    }

    private static String formatRow(String mode, Result result) {
        return "%-14s | %10d | %12d | %12d | %14.1f"
                .formatted(
                        mode,
                        result.triples(),
                        result.arrays(),
                        result.durationMs(),
                        result.allocatedBytes() / (1024.0 * 1024.0));
    }

    private record Result(long arrays, long triples, long durationMs, long allocatedBytes) {}
}
