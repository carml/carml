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
import java.util.List;
import org.eclipse.rdf4j.model.util.ModelCollector;
import org.eclipse.rdf4j.rio.RDFFormat;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * A join field can bring in any parent field, but only some parent fields have {@code .#} and
 * {@code .__type} companion columns. Each case here joins a parent field without them and checks that
 * the in-process database produces what the reactive evaluator produces.
 */
class DuckDbJoinFieldParentColumnsTest {

    private static final String PREFIXES = """
            @prefix rml: <http://w3id.org/rml/> .
            @prefix ex:  <http://example.org/> .
            """;

    private static final String PARENT_VIEW = """
            ex:jsonSource a rml:LogicalSource ;
              rml:source [ a rml:RelativePathSource ; rml:path "people.json" ] ;
              rml:referenceFormulation rml:JSONPath ;
              rml:iterator "$.people[*]" .

            ex:personView a rml:LogicalView ;
              rml:viewOn ex:jsonSource ;
              rml:field [ a rml:ExpressionField ; rml:fieldName "name" ; rml:reference "$.name" ] ;
              rml:field [ a rml:ExpressionField ; rml:fieldName "label" ; rml:template "person {$.name}" ] ;
              rml:field [ a rml:IterableField ; rml:fieldName "item" ; rml:iterator "$.items[*]" ;
                  rml:field [ a rml:ExpressionField ; rml:fieldName "type" ; rml:reference "$.type" ] ] .

            ex:csvSource a rml:LogicalSource ;
              rml:source [ a rml:RelativePathSource ; rml:path "people.csv" ] ;
              rml:referenceFormulation rml:CSV .
            """;

    @TempDir
    Path tempDir;

    @BeforeEach
    void writeSources() throws IOException {
        Files.writeString(tempDir.resolve("people.json"), """
                {"people": [
                  {"name": "alice", "items": [{"type": "sword"}, {"type": "shield"}]},
                  {"name": "bob", "items": [{"type": "flower"}]}
                ]}""");
        Files.writeString(tempDir.resolve("people.csv"), "name\nalice\ncarol\n");
    }

    @Test
    void givenJoinFieldOnNestedParentField_whenEvaluatedInDuckDb_thenSameAsReactive() throws SQLException {
        var mapping = PREFIXES + PARENT_VIEW + childMapping("item.type");

        var reactive = run(mapping, new DefaultLogicalViewEvaluatorFactory());
        var duckDb = runInDuckDb(mapping);

        assertThat(duckDb)
                .containsExactlyInAnyOrderElementsOf(reactive)
                .contains(
                        "<http://example.org/csv/alice> <http://example.org/joined> \"sword\" .",
                        "<http://example.org/csv/alice> <http://example.org/joined> \"shield\" .");
    }

    @Test
    void givenJoinFieldOnTemplateParentField_whenEvaluatedInDuckDb_thenSameAsReactive() throws SQLException {
        var mapping = PREFIXES + PARENT_VIEW + childMapping("label");

        var reactive = run(mapping, new DefaultLogicalViewEvaluatorFactory());
        var duckDb = runInDuckDb(mapping);

        assertThat(duckDb)
                .containsExactlyInAnyOrderElementsOf(reactive)
                .contains("<http://example.org/csv/alice> <http://example.org/joined> \"person alice\" .");
    }

    private static String childMapping(String parentReference) {
        return """
                ex:csvView a rml:LogicalView ;
                  rml:viewOn ex:csvSource ;
                  rml:field [ a rml:ExpressionField ; rml:fieldName "name" ; rml:reference "name" ] ;
                  rml:leftJoin [
                    rml:parentLogicalView ex:personView ;
                    rml:joinCondition [ rml:parent "name" ; rml:child "name" ] ;
                    rml:field [ a rml:ExpressionField ; rml:fieldName "joined" ; rml:reference "%s" ] ] .

                ex:csvMap a rml:TriplesMap ;
                  rml:logicalSource ex:csvView ;
                  rml:subjectMap [ rml:template "http://example.org/csv/{name}" ] ;
                  rml:predicateObjectMap [ rml:predicate ex:joined ; rml:objectMap [ rml:reference "joined" ] ] .
                """.formatted(parentReference);
    }

    private List<String> runInDuckDb(String mapping) throws SQLException {
        try (var factory =
                new DuckDbLogicalViewEvaluatorFactory(DriverManager.getConnection("jdbc:duckdb:"), tempDir)) {
            return run(mapping, factory);
        }
    }

    private List<String> run(String mapping, LogicalViewEvaluatorFactory factory) {
        var triplesMaps = RmlMappingLoader.build()
                .load(RDFFormat.TURTLE, new ByteArrayInputStream(mapping.getBytes(StandardCharsets.UTF_8)));
        var mapper = RdfRmlMapper.builder()
                .triplesMaps(triplesMaps)
                .fileResolver(tempDir)
                .logicalViewEvaluatorFactory(factory)
                .build();
        return mapper.map().collect(ModelCollector.toTreeModel()).block().stream()
                .map(statement -> "%s %s %s ."
                        .formatted(
                                "<" + statement.getSubject() + ">",
                                "<" + statement.getPredicate() + ">",
                                "\"" + statement.getObject().stringValue() + "\""))
                .toList();
    }
}
