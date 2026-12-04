package io.carml.logicalview.duckdb;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.carml.engine.rdf.RdfRmlMapper;
import io.carml.logicalview.DefaultLogicalViewEvaluatorFactory;
import io.carml.util.RmlMappingLoader;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.zip.GZIPOutputStream;
import org.eclipse.rdf4j.model.Value;
import org.eclipse.rdf4j.model.util.ModelCollector;
import org.eclipse.rdf4j.rio.RDFFormat;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * DuckDB reads a source only with the compression it declares: gzip CSV under any file name, never
 * compressed JSON, whose reader takes raw bytes. A source it cannot read is left to another evaluator.
 */
class DuckDbCompressedSourceTest {

    @TempDir
    Path tempDir;

    @Test
    void givenGzipCsvWithoutGzName_whenOnlyDuckDbIsRegistered_thenDuckDbReadsIt() throws Exception {
        writeGzip("people.data", "name\nalice\nbob\n");
        var mapping = mapping("people.data", "rml:CSV", "", "name");

        try (var duckDb = duckDb()) {
            var names =
                    objects(builder(mapping).logicalViewEvaluatorFactory(duckDb).build());

            assertThat(names).containsExactlyInAnyOrder("alice", "bob");
        }
    }

    @Test
    void givenGzipJson_whenOnlyDuckDbIsRegistered_thenDuckDbDeclinesIt() throws Exception {
        writeGzip("people.json.gz", "{\"people\":[{\"name\":\"alice\"}]}");
        var mapping = mapping("people.json.gz", "rml:JSONPath", "rml:iterator \"$.people[*]\" ;", "$.name");

        try (var duckDb = duckDb()) {
            var mapper = builder(mapping).logicalViewEvaluatorFactory(duckDb).build();

            var exception = assertThrows(RuntimeException.class, () -> objects(mapper));
            assertThat(exception).hasMessageContaining("No evaluator matched");
        }
    }

    @Test
    void givenGzipJson_whenReactiveIsRegisteredToo_thenReactiveReadsIt() throws Exception {
        writeGzip("people.json.gz", "{\"people\":[{\"name\":\"alice\"}]}");
        var mapping = mapping("people.json.gz", "rml:JSONPath", "rml:iterator \"$.people[*]\" ;", "$.name");

        try (var duckDb = duckDb()) {
            var mapper = builder(mapping)
                    .logicalViewEvaluatorFactory(duckDb)
                    .logicalViewEvaluatorFactory(new DefaultLogicalViewEvaluatorFactory())
                    .build();

            assertThat(objects(mapper)).containsExactly("alice");
        }
    }

    private DuckDbLogicalViewEvaluatorFactory duckDb() throws SQLException {
        return new DuckDbLogicalViewEvaluatorFactory(DriverManager.getConnection("jdbc:duckdb:"), tempDir);
    }

    private RdfRmlMapper.Builder builder(String mapping) {
        var triplesMaps = RmlMappingLoader.build()
                .load(RDFFormat.TURTLE, new ByteArrayInputStream(mapping.getBytes(StandardCharsets.UTF_8)));
        return RdfRmlMapper.builder().triplesMaps(triplesMaps).fileResolver(tempDir);
    }

    private static java.util.List<String> objects(RdfRmlMapper mapper) {
        return mapper.map().collect(ModelCollector.toTreeModel()).block().objects().stream()
                .map(Value::stringValue)
                .toList();
    }

    private void writeGzip(String fileName, String content) throws IOException {
        try (var out = new GZIPOutputStream(Files.newOutputStream(tempDir.resolve(fileName)))) {
            out.write(content.getBytes(StandardCharsets.UTF_8));
        }
    }

    private static String mapping(String path, String formulation, String iterator, String reference) {
        return """
                @prefix rml: <http://w3id.org/rml/> .
                @prefix ex:  <http://example.org/> .

                ex:map a rml:TriplesMap ;
                  rml:logicalSource [
                    rml:source [ a rml:RelativePathSource ; rml:path "%s" ; rml:compression rml:gzip ] ;
                    rml:referenceFormulation %s ;
                    %s ] ;
                  rml:subjectMap [ rml:template "http://example.org/{%s}" ] ;
                  rml:predicateObjectMap [ rml:predicate ex:name ; rml:objectMap [ rml:reference "%s" ] ] .
                """.formatted(path, formulation, iterator, reference, reference);
    }
}
