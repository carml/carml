package io.carml.logicalview.duckdb;

import static org.assertj.core.api.Assertions.assertThat;

import io.carml.engine.rdf.RdfRmlMapper;
import io.carml.logicalview.DefaultLogicalViewEvaluatorFactory;
import io.carml.logicalview.LogicalViewEvaluatorFactory;
import io.carml.util.RmlMappingLoader;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.eclipse.rdf4j.rio.RDFFormat;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Checks that each line of a newline-delimited JSON (NDJSON) file is a record for iterator {@code $}.
 * The test runs on the reactive evaluator and on the DuckDB evaluator.
 */
class NdjsonSourceTest {

    private static final String MAPPING = """
            @prefix rml: <http://w3id.org/rml/> .
            @prefix ex:  <http://example.org/> .

            ex:personMap a rml:TriplesMap ;
              rml:logicalSource [
                rml:source [ a rml:RelativePathSource ; rml:path "people.ndjson" ] ;
                rml:referenceFormulation rml:JSONPath ;
                rml:iterator "$" ] ;
              rml:subjectMap [ rml:template "http://example.org/person/{$.id}" ; rml:class ex:Person ] ;
              rml:predicateObjectMap [ rml:predicate ex:name ; rml:objectMap [ rml:reference "$.name" ] ] .
            """;

    @TempDir
    Path tempDir;

    @BeforeEach
    void writeSource() throws IOException {
        Files.writeString(
                tempDir.resolve("people.ndjson"),
                IntStream.rangeClosed(1, 1000)
                        .mapToObj(i -> "{\"id\":%d,\"name\":\"person %d\"}".formatted(i, i))
                        .collect(Collectors.joining("\n", "", "\n")));
    }

    @Test
    void givenNdjsonAndRootIterator_whenMapping_thenEachLineIsARecord() throws SQLException {
        // Two statements for each of the 1000 lines
        assertThat(count(new DefaultLogicalViewEvaluatorFactory())).isEqualTo(2000);
        try (var connection = DriverManager.getConnection("jdbc:duckdb:");
                var factory = new DuckDbLogicalViewEvaluatorFactory(connection, tempDir)) {
            assertThat(count(factory)).isEqualTo(2000);
        }
    }

    private long count(LogicalViewEvaluatorFactory factory) {
        var triplesMaps = RmlMappingLoader.build()
                .load(RDFFormat.TURTLE, new ByteArrayInputStream(MAPPING.getBytes(StandardCharsets.UTF_8)));
        return RdfRmlMapper.builder()
                .triplesMaps(triplesMaps)
                .fileResolver(tempDir)
                .logicalViewEvaluatorFactory(factory)
                .build()
                .map()
                .count()
                .block();
    }
}
