package io.carml.logicalview.duckdb;

import static org.assertj.core.api.Assertions.assertThat;

import io.carml.engine.rdf.RdfRmlMapper;
import io.carml.model.TriplesMap;
import io.carml.util.RmlMappingLoader;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;
import org.eclipse.rdf4j.model.impl.ValidatingValueFactory;
import org.eclipse.rdf4j.rio.RDFFormat;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Guards that RML-LV's {@code #} numbers rows in source order on the on-disk connection.
 *
 * <p>Sources are materialized with {@code CREATE TABLE ... AS SELECT}, and DuckDB writes that table
 * in any order it likes unless the connection preserves insertion order. {@code __idx} is
 * {@code ROW_NUMBER() OVER ()} with no {@code ORDER BY}, so it then numbers rows in storage order.
 *
 * <p>Do not shrink the fixture. What decides whether DuckDB reorders is the file's bytes, not its
 * rows: on duckdb_jdbc 1.5.1.0, 6.2 MB stays in source order with preservation off and 12.5 MB does
 * not. The padding buys ~29 MB from only 200,000 rows.
 */
class DuckDbSourceOrderTest {

    private static final int ROWS = 200_000;

    /** Padding that carries the file past the size where DuckDB reads a CSV in parallel. */
    private static final String PAYLOAD = "x".repeat(140);

    @TempDir
    Path tempDir;

    @Test
    void onDiskConnection_numbersRowsInSourceOrder() throws IOException {
        var csv = tempDir.resolve("rows.csv");
        try (var writer = Files.newBufferedWriter(csv)) {
            writer.write("id,payload\n");
            for (var i = 0; i < ROWS; i++) {
                writer.write(i + "," + PAYLOAD + "\n");
            }
        }

        var mismatches = new AtomicLong();
        var statements = new AtomicLong();

        try (var factory = DuckDbLogicalViewEvaluatorFactory.createOnDisk()) {
            var mapper = RdfRmlMapper.builder()
                    .valueFactorySupplier(ValidatingValueFactory::new)
                    .triplesMaps(loadMapping(csv.getFileName().toString()))
                    .fileResolver(tempDir)
                    .logicalViewEvaluatorFactory(factory)
                    .build();

            // Streamed rather than collected: the assertion pairs each subject with its own object,
            // so it needs no statement ordering and no model holding 200,000 statements.
            mapper.map()
                    .doOnNext(statement -> {
                        statements.incrementAndGet();
                        var subject = statement.getSubject().stringValue();
                        var id = subject.substring(subject.lastIndexOf('/') + 1);
                        if (!id.equals(statement.getObject().stringValue())) {
                            mismatches.incrementAndGet();
                        }
                    })
                    .then()
                    .block();
        }

        assertThat(statements.get()).as("one statement per source row").isEqualTo(ROWS);
        assertThat(mismatches.get())
                .as("# must equal the row's position in the source file")
                .isZero();
    }

    private static Set<TriplesMap> loadMapping(String csvFileName) {
        var mapping = """
                @prefix rml: <http://w3id.org/rml/> .
                @prefix ql: <http://semweb.mmlab.be/ns/ql#> .
                @prefix ex: <http://example.org/> .

                ex:RowSource a rml:LogicalSource ;
                    rml:source [ a rml:FilePath ; rml:path "%s" ] ;
                    rml:referenceFormulation ql:CSV .

                ex:RowView a rml:LogicalView ;
                    rml:viewOn ex:RowSource ;
                    rml:field [ rml:fieldName "id" ; rml:reference "id" ] .

                ex:RowMapping a rml:TriplesMap ;
                    rml:logicalSource ex:RowView ;
                    rml:subjectMap [ rml:template "http://example.org/row/{id}" ] ;
                    rml:predicateObjectMap [
                        rml:predicateMap [ rml:constant ex:index ] ;
                        rml:objectMap [ rml:reference "#" ]
                    ] .
                """.formatted(csvFileName);
        return RmlMappingLoader.build()
                .load(RDFFormat.TURTLE, new ByteArrayInputStream(mapping.getBytes(StandardCharsets.UTF_8)));
    }
}
