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
import java.util.Set;
import java.util.stream.Collectors;
import org.eclipse.rdf4j.model.util.ModelCollector;
import org.eclipse.rdf4j.rio.RDFFormat;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Checks that a join rewrite does not change the rows that a mapping produces. Each case runs on the
 * reactive evaluator and on the DuckDB evaluator.
 *
 * <ul>
 *   <li>A left join keeps a child row if the row has a join value but no parent match.
 *   <li>An evaluator changes a left join to an inner join only if not-null and a foreign key or
 *       inclusion annotation cover the join fields.
 *   <li>An evaluator removes an unused join only if a foreign key annotation covers the join fields.
 * </ul>
 */
class JoinAnnotationTest {

    private static final String MAPPING = """
            @prefix rml: <http://w3id.org/rml/> .
            @prefix ex:  <http://example.org/> .

            ex:deptSource a rml:LogicalSource ;
              rml:source [ a rml:RelativePathSource ; rml:path "departments.csv" ] ;
              rml:referenceFormulation rml:CSV .

            ex:deptIdField a rml:ExpressionField ; rml:fieldName "id" ; rml:reference "id" .

            ex:deptView a rml:LogicalView ;
              rml:viewOn ex:deptSource ;
              rml:field ex:deptIdField ;
              rml:field ex:deptNameField .

            ex:deptNameField a rml:ExpressionField ; rml:fieldName "name" ; rml:reference "name" .

            ex:empSource a rml:LogicalSource ;
              rml:source [ a rml:RelativePathSource ; rml:path "employees.csv" ] ;
              rml:referenceFormulation rml:CSV .

            ex:empDeptField a rml:ExpressionField ; rml:fieldName "dept" ; rml:reference "dept" .

            ex:empView a rml:LogicalView ;
              rml:viewOn ex:empSource ;
              rml:field [ a rml:ExpressionField ; rml:fieldName "emp" ; rml:reference "emp" ] ;
              rml:field ex:empDeptField ;
              rml:%s [
                rml:parentLogicalView ex:deptView ;
                rml:joinCondition [ rml:child "dept" ; rml:parent "id" ] ;
                rml:field [ a rml:ExpressionField ; rml:fieldName "deptName" ; rml:reference "name" ] ] %s.

            ex:empMap a rml:TriplesMap ;
              rml:logicalSource ex:empView ;
              rml:subjectMap [ rml:template "http://example.org/emp/{emp}" ; rml:class ex:Employee ] %s.
            """;

    private static final String USE_DEPT_NAME =
            "; rml:predicateObjectMap [ rml:predicate ex:dept ; rml:objectMap [ rml:reference \"deptName\" ] ] ";

    private static final String NOT_NULL =
            "; rml:structuralAnnotation [ a rml:NotNullAnnotation ; rml:onFields ex:empDeptField ] ";

    private static final String FOREIGN_KEY = "; rml:structuralAnnotation [ a rml:ForeignKeyAnnotation ;"
            + " rml:onFields ex:empDeptField ; rml:targetView ex:deptView ; rml:targetFields ex:deptIdField ] ";

    private static final String FOREIGN_KEY_ON_NAME = "; rml:structuralAnnotation [ a rml:ForeignKeyAnnotation ;"
            + " rml:onFields ex:empDeptField ; rml:targetView ex:deptView ; rml:targetFields ex:deptNameField ] ";

    private static final String UNMATCHED_EMPLOYEE = "<http://example.org/emp/bob>";

    @TempDir
    Path tempDir;

    @BeforeEach
    void writeSources() throws IOException {
        Files.writeString(tempDir.resolve("departments.csv"), "id,name\nd1,Sales\n");
        // bob's department d9 is not null, but no department has that id
        Files.writeString(tempDir.resolve("employees.csv"), "emp,dept\nalice,d1\nbob,d9\n");
    }

    @Test
    void givenNotNullOnChildKey_whenKeyHasNoMatch_thenRowIsKept() throws SQLException {
        var mapping = MAPPING.formatted("leftJoin", NOT_NULL, USE_DEPT_NAME);

        assertThat(subjects(mapping, new DefaultLogicalViewEvaluatorFactory())).contains(UNMATCHED_EMPLOYEE);
        assertThat(subjectsInDuckDb(mapping)).contains(UNMATCHED_EMPLOYEE);
    }

    @Test
    void givenNotNullAndForeignKeyOnChildKey_whenKeyHasNoMatch_thenJoinIsTreatedAsInner() throws SQLException {
        // The data breaks the foreign key the mapping declares. Dropping bob shows the evaluator
        // trusted the annotations and ran an inner join.
        var mapping = MAPPING.formatted("leftJoin", NOT_NULL + FOREIGN_KEY, USE_DEPT_NAME);

        assertThat(subjects(mapping, new DefaultLogicalViewEvaluatorFactory()))
                .contains("<http://example.org/emp/alice>")
                .doesNotContain(UNMATCHED_EMPLOYEE);
        assertThat(subjectsInDuckDb(mapping))
                .contains("<http://example.org/emp/alice>")
                .doesNotContain(UNMATCHED_EMPLOYEE);
    }

    @Test
    void givenForeignKeyOnOtherParentField_whenInnerJoinFieldsUnused_thenJoinStillDropsUnmatchedRow()
            throws SQLException {
        // No triples map uses deptName, but the key does not cover the join, so the inner join stays
        var mapping = MAPPING.formatted("innerJoin", NOT_NULL + FOREIGN_KEY_ON_NAME, "");

        assertThat(subjects(mapping, new DefaultLogicalViewEvaluatorFactory()))
                .contains("<http://example.org/emp/alice>")
                .doesNotContain(UNMATCHED_EMPLOYEE);
        assertThat(subjectsInDuckDb(mapping))
                .contains("<http://example.org/emp/alice>")
                .doesNotContain(UNMATCHED_EMPLOYEE);
    }

    @Test
    void givenNotNullAndForeignKeyOnJoinFields_whenInnerJoinFieldsUnused_thenJoinIsRemoved() throws SQLException {
        // The data breaks the declared key; keeping bob shows the evaluator removed the join
        var mapping = MAPPING.formatted("innerJoin", NOT_NULL + FOREIGN_KEY, "");

        assertThat(subjects(mapping, new DefaultLogicalViewEvaluatorFactory())).contains(UNMATCHED_EMPLOYEE);
        assertThat(subjectsInDuckDb(mapping)).contains(UNMATCHED_EMPLOYEE);
    }

    private Set<String> subjectsInDuckDb(String mapping) throws SQLException {
        try (var factory =
                new DuckDbLogicalViewEvaluatorFactory(DriverManager.getConnection("jdbc:duckdb:"), tempDir)) {
            return subjects(mapping, factory);
        }
    }

    private Set<String> subjects(String mapping, LogicalViewEvaluatorFactory factory) {
        var triplesMaps = RmlMappingLoader.build()
                .load(RDFFormat.TURTLE, new ByteArrayInputStream(mapping.getBytes(StandardCharsets.UTF_8)));
        var mapper = RdfRmlMapper.builder()
                .triplesMaps(triplesMaps)
                .fileResolver(tempDir)
                .logicalViewEvaluatorFactory(factory)
                .build();
        return mapper.map().collect(ModelCollector.toTreeModel()).block().stream()
                .map(statement -> "<" + statement.getSubject() + ">")
                .collect(Collectors.toUnmodifiableSet());
    }
}
