package io.carml.testcases.sql;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.carml.engine.rdf.RdfRmlMapper;
import io.carml.logicalview.sql.ReactiveSqlLogicalViewEvaluatorFactory;
import io.carml.logicalview.sql.postgresql.PostgreSqlClientProvider;
import io.carml.util.RmlMappingLoader;
import io.vertx.core.Vertx;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.List;
import org.eclipse.rdf4j.model.Model;
import org.eclipse.rdf4j.model.util.ModelCollector;
import org.eclipse.rdf4j.model.util.Values;
import org.eclipse.rdf4j.rio.RDFFormat;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * PostgreSQL makes an unquoted column name lower case. A reference that differs only in case from
 * such a column must find it.
 */
@Testcontainers
class ReactivePostgreSqlReferenceCaseTest {

    private static final String PASSWORD = "test";

    @Container
    private static final PostgreSQLContainer POSTGRESQL = new PostgreSQLContainer("postgres:16")
            .withDatabaseName("test")
            .withUsername("postgres")
            .withPassword(PASSWORD);

    private static Vertx vertx;

    private static ReactiveSqlLogicalViewEvaluatorFactory evaluatorFactory;

    @BeforeAll
    static void setUp() throws SQLException {
        try (var connection = DriverManager.getConnection(POSTGRESQL.getJdbcUrl(), "postgres", PASSWORD);
                var statement = connection.createStatement()) {
            statement.execute("""
                    CREATE TABLE student (ID INTEGER, Name VARCHAR(50));
                    INSERT INTO student VALUES (10, 'Venus');
                    CREATE TABLE no_student (ID INTEGER, Name VARCHAR(50));
                    """);
        }
        vertx = Vertx.vertx();
        evaluatorFactory = new ReactiveSqlLogicalViewEvaluatorFactory(List.of(new PostgreSqlClientProvider()), vertx);
    }

    @AfterAll
    static void tearDown() {
        evaluatorFactory.close();
        vertx.close().toCompletionStage().toCompletableFuture().join();
    }

    private static Model map(String query, String nameReference) {
        var turtle = """
                @prefix d2rq: <http://www.wiwiss.fu-berlin.de/suhl/bizer/D2RQ/0.1#> .
                @prefix ex: <http://example.com/> .
                @prefix rml: <http://w3id.org/rml/> .

                ex:TriplesMap a rml:TriplesMap ;
                  rml:logicalSource [
                    rml:iterator "%s" ;
                    rml:referenceFormulation rml:SQL2008Query ;
                    rml:source [
                      a d2rq:Database ;
                      d2rq:jdbcDSN "%s" ;
                      d2rq:jdbcDriver "org.postgresql.Driver" ;
                      d2rq:username "postgres" ;
                      d2rq:password "%s" ;
                    ] ;
                  ] ;
                  rml:subjectMap [ rml:template "http://example.com/{ID}" ] ;
                  rml:predicateObjectMap [ rml:predicate ex:name ; rml:objectMap [ rml:reference "%s" ] ] .
                """.formatted(query, POSTGRESQL.getJdbcUrl(), PASSWORD, nameReference);

        try (var mappingStream = new ByteArrayInputStream(turtle.getBytes(StandardCharsets.UTF_8))) {
            var mapper = RdfRmlMapper.builder()
                    .logicalViewEvaluatorFactory(evaluatorFactory)
                    .triplesMaps(RmlMappingLoader.build().load(RDFFormat.TURTLE, mappingStream))
                    .build();
            return mapper.map().collect(ModelCollector.toTreeModel()).block();
        } catch (IOException ioException) {
            throw new UncheckedIOException(ioException);
        }
    }

    @Test
    void map_givenReferencesThatDifferInCaseFromTheColumns_findsTheColumns() {
        var model = map("SELECT ID, Name FROM student", "Name");

        assertThat(model)
                .containsExactly(Values.getValueFactory()
                        .createStatement(
                                Values.iri("http://example.com/10"),
                                Values.iri("http://example.com/name"),
                                Values.literal("Venus")));
    }

    @Test
    void map_givenReferencesThatDifferInCaseAndNoRows_givesNoStatements() {
        var model = map("SELECT ID, Name FROM no_student", "Name");

        assertThat(model).isEmpty();
    }

    @Test
    void map_givenReferenceToColumnThatDoesNotExist_throwsTheDatabaseError() {
        var exception = assertThrows(RuntimeException.class, () -> map("SELECT ID, Name FROM student", "Surname"));

        assertThat(exception).hasStackTraceContaining("Surname");
    }
}
