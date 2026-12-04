package io.carml.engine.rdf;

import static org.assertj.core.api.Assertions.assertThat;
import static org.eclipse.rdf4j.model.util.Models.isomorphic;

import io.carml.engine.DedupMode;
import io.carml.engine.MappingExecutionObserver;
import io.carml.engine.MappingExecutionResult;
import io.carml.engine.ResolvedMapping;
import io.carml.model.TriplesMap;
import io.carml.output.FastNTriplesSerializer;
import io.carml.util.RmlMappingLoader;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;
import org.eclipse.rdf4j.model.Model;
import org.eclipse.rdf4j.rio.RDFFormat;
import org.eclipse.rdf4j.rio.Rio;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import reactor.core.publisher.Flux;

/**
 * Integration test that verifies the statement-less byte pipeline produces RDF output that is
 * semantically identical to the {@link org.eclipse.rdf4j.model.Statement}-based pipeline. Both
 * paths are exercised against the same RML mapping and CSV data, and the resulting models are
 * compared for isomorphism.
 */
class BytePipelineEquivalenceTest {

    private static final String CSV_DATA = "id,name,age\n1,Alice,30\n2,Bob,25\n3,Charlie,35\n";

    private static final String RML_MAPPING = """
            @prefix rml: <http://w3id.org/rml/> .
            @prefix ql: <http://semweb.mmlab.be/ns/ql#> .
            @prefix ex: <http://example.org/> .
            @prefix xsd: <http://www.w3.org/2001/XMLSchema#> .

            <#PersonMapping> a rml:TriplesMap ;
              rml:logicalSource [
                a rml:LogicalSource ;
                rml:source [
                  a rml:RelativePathSource ;
                  rml:root rml:MappingDirectory ;
                  rml:path "data.csv" ;
                ] ;
                rml:referenceFormulation ql:CSV ;
              ] ;
              rml:subjectMap [
                rml:template "http://example.org/person/{id}" ;
                rml:class ex:Person ;
              ] ;
              rml:predicateObjectMap [
                rml:predicate ex:name ;
                rml:objectMap [ rml:reference "name" ]
              ] ;
              rml:predicateObjectMap [
                rml:predicate ex:age ;
                rml:objectMap [ rml:reference "age" ; rml:datatype xsd:integer ]
              ] .
            """;

    /**
     * A single-subject-map, single-predicate-object-map mapping. Its per-row output order (rdf:type
     * line, then the one POM line) is fully deterministic across independent mapper builds — unlike
     * {@link #RML_MAPPING}, whose two POMs live in an identity-ordered {@code Set} and so may swap
     * order build-to-build. Deterministic output is what makes a raw byte-for-byte line-vs-chunk
     * comparison meaningful.
     */
    private static final String DETERMINISTIC_MAPPING = """
            @prefix rml: <http://w3id.org/rml/> .
            @prefix ql: <http://semweb.mmlab.be/ns/ql#> .
            @prefix ex: <http://example.org/> .

            <#PersonMapping> a rml:TriplesMap ;
              rml:logicalSource [
                a rml:LogicalSource ;
                rml:source [
                  a rml:RelativePathSource ;
                  rml:root rml:MappingDirectory ;
                  rml:path "data.csv" ;
                ] ;
                rml:referenceFormulation ql:CSV ;
              ] ;
              rml:subjectMap [
                rml:template "http://example.org/person/{id}" ;
                rml:class ex:Person ;
              ] ;
              rml:predicateObjectMap [
                rml:predicate ex:name ;
                rml:objectMap [ rml:reference "name" ]
              ] .
            """;

    @TempDir
    Path tempDir;

    @BeforeEach
    void setUp() throws IOException {
        Files.writeString(tempDir.resolve("data.csv"), CSV_DATA, StandardCharsets.UTF_8);
        Files.writeString(tempDir.resolve("mapping.rml.ttl"), RML_MAPPING, StandardCharsets.UTF_8);
    }

    @Test
    void mapToNTriplesBytes_reportedLineCountEqualsTheTerminatorsInTheEmittedBytes() throws IOException {
        // The count the sink reports is what the CLI prints instead of re-scanning the output for
        // 0x0A. It is only worth anything if it equals what that scan would have found — over the
        // whole pipeline, not just inside the encoder, so this drives the real mapper.
        var mapping = RmlMappingLoader.build().load(RDFFormat.TURTLE, tempDir.resolve("mapping.rml.ttl"));
        var mapper = RdfRmlMapper.builder()
                .triplesMaps(mapping)
                .fileResolver(tempDir)
                .build();

        var reported = new LongAdder();
        var output = new ByteArrayOutputStream();
        mapper.mapToNTriplesBytes(Map.of(), Set.of(), reported::add).toStream().forEach(bytes -> {
            try {
                output.write(bytes);
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        });

        var terminators = 0L;
        for (var b : output.toByteArray()) {
            if (b == '\n') {
                terminators++;
            }
        }
        assertThat(terminators).isPositive();
        assertThat(reported.sum()).isEqualTo(terminators);
    }

    @Test
    void mapToNTriplesBytes_underFullDedup_reportedCountStillMatches() {
        // FULL dedup puts distinct(ByteBuffer::wrap) on the byte flux in assembleBytes, downstream of
        // the encoder that produces the count — so in principle the count is an upper bound here.
        // In practice it has not been possible to make distinct() drop anything: duplicate source
        // rows, two identical TriplesMaps (S6's own dup.rml.ttl, at 1M rows, in both dedup modes) and
        // duplicate predicate-object maps within one TriplesMap are each collapsed upstream of the
        // encoder. This pins the current behaviour so that a change moving deduplication downstream
        // is noticed here; the CLI does not rely on it either way and falls back to scanning
        // terminators under --dedup full.
        var mapping = RmlMappingLoader.build().load(RDFFormat.TURTLE, tempDir.resolve("mapping.rml.ttl"));
        var mapper = RdfRmlMapper.builder()
                .triplesMaps(mapping)
                .fileResolver(tempDir)
                .dedupMode(DedupMode.FULL)
                .build();

        var reported = new LongAdder();
        var output = new ByteArrayOutputStream();
        mapper.mapToNTriplesBytes(Map.of(), Set.of(), reported::add).toStream().forEach(bytes -> {
            try {
                output.write(bytes);
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        });

        var terminators = 0L;
        for (var b : output.toByteArray()) {
            if (b == '\n') {
                terminators++;
            }
        }
        assertThat(terminators).isPositive();
        assertThat(reported.sum()).isEqualTo(terminators);
    }

    @Test
    void mapToNQuadsBytes_reportedLineCountEqualsTheTerminatorsInTheEmittedBytes() throws IOException {
        var mapping = RmlMappingLoader.build().load(RDFFormat.TURTLE, tempDir.resolve("mapping.rml.ttl"));
        var mapper = RdfRmlMapper.builder()
                .triplesMaps(mapping)
                .fileResolver(tempDir)
                .build();

        var reported = new LongAdder();
        var output = new ByteArrayOutputStream();
        mapper.mapToNQuadsBytes(Map.of(), Set.of(), reported::add).toStream().forEach(bytes -> {
            try {
                output.write(bytes);
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        });

        var terminators = 0L;
        for (var b : output.toByteArray()) {
            if (b == '\n') {
                terminators++;
            }
        }
        assertThat(terminators).isPositive();
        assertThat(reported.sum()).isEqualTo(terminators);
    }

    @Test
    void mapToNTriplesBytes_producesModelIsomorphicToStatementPath() throws IOException {
        var mapping = RmlMappingLoader.build().load(RDFFormat.TURTLE, tempDir.resolve("mapping.rml.ttl"));

        // Statement path: map() -> Statements -> FastNTriplesSerializer -> parse back
        var statementMapper = RdfRmlMapper.builder()
                .triplesMaps(mapping)
                .fileResolver(tempDir)
                .build();

        var statementOutput = new ByteArrayOutputStream();
        var serializer = FastNTriplesSerializer.withDefaults();
        Flux<org.eclipse.rdf4j.model.Statement> statements = statementMapper.map();
        serializer.serialize(statements, statementOutput);
        var statementModel = parseNTriples(statementOutput.toByteArray());

        // Byte path: mapToNTriplesBytes() -> concatenate -> parse
        var byteMapper = RdfRmlMapper.builder()
                .triplesMaps(mapping)
                .fileResolver(tempDir)
                .build();

        var byteOutput = new ByteArrayOutputStream();
        byteMapper.mapToNTriplesBytes().toStream().forEach(bytes -> {
            try {
                byteOutput.write(bytes);
            } catch (IOException e) {
                throw new RuntimeException(e);
            }
        });
        var byteModel = parseNTriples(byteOutput.toByteArray());

        // Sanity check: both models should have the expected number of triples
        // 3 persons x (1 rdf:type + 1 ex:name + 1 ex:age) = 9 triples
        assertThat(statementModel).hasSize(9);
        assertThat(byteModel).hasSize(9);

        // Core assertion: the two models must be isomorphic
        assertThat(isomorphic(byteModel, statementModel))
                .as("Byte pipeline output must be isomorphic to Statement pipeline output")
                .isTrue();
    }

    @Test
    void mapToNQuadsBytes_producesValidNQuads() throws IOException {
        var mapping = RmlMappingLoader.build().load(RDFFormat.TURTLE, tempDir.resolve("mapping.rml.ttl"));

        var mapper = RdfRmlMapper.builder()
                .triplesMaps(mapping)
                .fileResolver(tempDir)
                .build();

        var output = new ByteArrayOutputStream();
        mapper.mapToNQuadsBytes().toStream().forEach(bytes -> {
            try {
                output.write(bytes);
            } catch (IOException e) {
                throw new RuntimeException(e);
            }
        });

        var nquadBytes = output.toByteArray();
        assertThat(nquadBytes).as("NQuads output should not be empty").hasSizeGreaterThan(0);

        // For a mapping with no graph maps, N-Quads output has no graph field per line,
        // which means it is valid N-Triples too. Parse as N-Quads to verify validity.
        var nquadModel = parseNQuads(nquadBytes);

        // Also parse as N-Triples (no-graph lines are valid NT)
        var ntModel = parseNTriples(nquadBytes);

        assertThat(nquadModel).hasSize(9);
        assertThat(isomorphic(nquadModel, ntModel))
                .as("N-Quads and N-Triples parse should produce isomorphic models for graph-less mapping")
                .isTrue();
    }

    @Test
    void mapToNTriplesBytes_producesRoundTrippableOutput() throws IOException {
        var mapping = RmlMappingLoader.build().load(RDFFormat.TURTLE, tempDir.resolve("mapping.rml.ttl"));

        var mapper = RdfRmlMapper.builder()
                .triplesMaps(mapping)
                .fileResolver(tempDir)
                .build();

        // Collect byte pipeline output
        var output = new ByteArrayOutputStream();
        mapper.mapToNTriplesBytes().toStream().forEach(bytes -> {
            try {
                output.write(bytes);
            } catch (IOException e) {
                throw new RuntimeException(e);
            }
        });

        // Parse once
        var model1 = parseNTriples(output.toByteArray());

        // Serialize model1 back to NT via FastNTriplesSerializer, then parse again
        var reserializedOutput = new ByteArrayOutputStream();
        FastNTriplesSerializer.withDefaults().serialize(Flux.fromIterable(model1), reserializedOutput);
        var model2 = parseNTriples(reserializedOutput.toByteArray());

        assertThat(isomorphic(model1, model2))
                .as("Round-tripped model must be isomorphic to original")
                .isTrue();
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 40, 4096, 65536})
    void mapToNTriplesBytes_chunkMode_isByteIdenticalToLineMode(int chunkSize) throws IOException {
        // A larger dataset so chunk boundaries fall both inside individual lines and across many.
        writeCsv(600);
        var mapping = loadDeterministicMapping();

        var lineBytes = collectBytes(mapping, 0, false);
        var chunkBytes = collectBytes(mapping, chunkSize, false);

        assertThat(chunkBytes)
                .as("N-Triples chunk size %d must be byte-identical to line mode", chunkSize)
                .isEqualTo(lineBytes);
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 40, 65536})
    void mapToNQuadsBytes_chunkMode_isByteIdenticalToLineMode(int chunkSize) throws IOException {
        writeCsv(600);
        var mapping = loadDeterministicMapping();

        var lineBytes = collectBytes(mapping, 0, true);
        var chunkBytes = collectBytes(mapping, chunkSize, true);

        assertThat(chunkBytes)
                .as("N-Quads chunk size %d must be byte-identical to line mode", chunkSize)
                .isEqualTo(lineBytes);
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 40, 4096, 65536})
    void mapToNTriplesBytes_chunkMode_producesSameLineSetAsLineMode(int chunkSize) throws IOException {
        // The multi-POM mapping's per-row POM order is not stable across builds, so compare the
        // sorted line multiset: chunk mode must neither drop, duplicate, nor corrupt any line.
        writeCsv(600);
        var mapping = RmlMappingLoader.build().load(RDFFormat.TURTLE, tempDir.resolve("mapping.rml.ttl"));

        var lineLines = sortedLines(collectBytes(mapping, 0, false));
        var chunkLines = sortedLines(collectBytes(mapping, chunkSize, false));

        assertThat(chunkLines)
                .as("chunk size %d must produce the same set of lines as line mode", chunkSize)
                .isEqualTo(lineLines);
        assertThat(chunkLines).hasSize(1800);
    }

    @Test
    void observerStatementCount_isExactAndIdenticalInLineAndChunkModes() throws IOException {
        writeCsv(600);
        var mapping = RmlMappingLoader.build().load(RDFFormat.TURTLE, tempDir.resolve("mapping.rml.ttl"));

        var lineObserver = new CountingObserver();
        var chunkObserver = new CountingObserver();

        drainNTriples(mapping, 0, lineObserver);
        drainNTriples(mapping, 65536, chunkObserver);

        // 600 rows x (1 rdf:type + 1 ex:name + 1 ex:age) = 1800 statements.
        assertThat(lineObserver.total.get()).isEqualTo(1800L);
        assertThat(chunkObserver.total.get())
                .as("chunk mode must report the same observer statement count as line mode")
                .isEqualTo(lineObserver.total.get());
    }

    private byte[] collectBytes(Set<TriplesMap> mapping, int chunkSize, boolean nquads) {
        var mapper = RdfRmlMapper.builder()
                .triplesMaps(mapping)
                .fileResolver(tempDir)
                .byteChunkSize(chunkSize)
                .build();
        var out = new ByteArrayOutputStream();
        var flux = nquads ? mapper.mapToNQuadsBytes() : mapper.mapToNTriplesBytes();
        flux.toStream().forEach(bytes -> writeTo(out, bytes));
        return out.toByteArray();
    }

    private void drainNTriples(Set<TriplesMap> mapping, int chunkSize, MappingExecutionObserver observer) {
        var mapper = RdfRmlMapper.builder()
                .triplesMaps(mapping)
                .fileResolver(tempDir)
                .byteChunkSize(chunkSize)
                .observer(observer)
                .build();
        mapper.mapToNTriplesBytes().then().block();
    }

    private Set<TriplesMap> loadDeterministicMapping() throws IOException {
        var path = tempDir.resolve("deterministic.rml.ttl");
        Files.writeString(path, DETERMINISTIC_MAPPING, StandardCharsets.UTF_8);
        return RmlMappingLoader.build().load(RDFFormat.TURTLE, path);
    }

    private static java.util.List<String> sortedLines(byte[] bytes) {
        return new String(bytes, StandardCharsets.UTF_8).lines().sorted().toList();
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

    private static void writeTo(ByteArrayOutputStream out, byte[] bytes) {
        try {
            out.write(bytes);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /** Sums the observer-reported statement count across all completed mappings. */
    private static final class CountingObserver implements MappingExecutionObserver {
        private final AtomicLong total = new AtomicLong();

        @Override
        public void onMappingComplete(ResolvedMapping mapping, MappingExecutionResult result) {
            total.addAndGet(result.statementsGenerated());
        }
    }

    private static Model parseNTriples(byte[] data) throws IOException {
        return Rio.parse(new ByteArrayInputStream(data), RDFFormat.NTRIPLES);
    }

    private static Model parseNQuads(byte[] data) throws IOException {
        return Rio.parse(new ByteArrayInputStream(data), RDFFormat.NQUADS);
    }
}
