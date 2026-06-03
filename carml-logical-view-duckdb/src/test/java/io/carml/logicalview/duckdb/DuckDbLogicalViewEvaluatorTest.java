package io.carml.logicalview.duckdb;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.mock;

import io.carml.logicalview.DedupStrategy;
import io.carml.logicalview.EvaluationContext;
import io.carml.model.ExpressionField;
import io.carml.model.Field;
import io.carml.model.FileSource;
import io.carml.model.IterableField;
import io.carml.model.LogicalSource;
import io.carml.model.LogicalView;
import io.carml.model.ReferenceFormulation;
import io.carml.model.source.csvw.CsvwDialect;
import io.carml.model.source.csvw.CsvwTable;
import io.carml.vocab.Rdf;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.Optional;
import java.util.Set;
import org.eclipse.rdf4j.model.vocabulary.XSD;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import reactor.test.StepVerifier;

class DuckDbLogicalViewEvaluatorTest {

    private static Connection connection;

    @TempDir
    static Path tempDir;

    @BeforeAll
    static void setUp() throws SQLException {
        connection = DriverManager.getConnection("jdbc:duckdb:");
    }

    @AfterAll
    static void tearDown() throws SQLException {
        if (connection != null && !connection.isClosed()) {
            connection.close();
        }
    }

    // --- JSON source tests ---

    @Nested
    class JsonSourceEvaluation {

        @Test
        void evaluate_jsonSource_producesViewIterations() throws IOException {
            var jsonFile = tempDir.resolve("people.json");
            Files.writeString(jsonFile, """
                    [
                        {"name": "Alice", "age": 30},
                        {"name": "Bob", "age": 25}
                    ]""");

            // Per RML I/O spec, JSONPath sources without an explicit rml:iterator default to "$".
            // The default-iterator path returns values as strings via json_extract_string with the
            // datatype carried on the __type companion column, eliminating the structural-fragility
            // surface of the legacy read_json_auto path's Java-type inference.
            var view = createJsonView(
                    jsonFile.toString(), null, Set.of(expressionField("name", "name"), expressionField("age", "age")));
            var evaluator = new DuckDbLogicalViewEvaluator(connection);
            var context = EvaluationContext.defaults();

            StepVerifier.create(
                            evaluator.evaluate(view, source -> null, context).collectList())
                    .assertNext(iterations -> {
                        assertThat(iterations).hasSize(2);

                        var first = iterations.get(0);
                        assertThat(first.getValue("name")).isEqualTo(Optional.of("Alice"));
                        assertThat(first.getValue("age")).isEqualTo(Optional.of("30"));
                        assertThat(first.getKeys()).containsExactlyInAnyOrder("#", "name", "name.#", "age", "age.#");
                        assertThat(first.getKeys()).doesNotContain(DuckDbViewCompiler.INDEX_COLUMN);
                        assertThat(first.getValue("#")).isEqualTo(Optional.of(0));

                        var second = iterations.get(1);
                        assertThat(second.getValue("name")).isEqualTo(Optional.of("Bob"));
                        assertThat(second.getValue("age")).isEqualTo(Optional.of("25"));
                    })
                    .verifyComplete();
        }

        @Test
        void evaluate_jsonSourceWithNullValue_returnsEmptyOptional() throws IOException {
            var jsonFile = tempDir.resolve("nulls.json");
            Files.writeString(jsonFile, """
                    [
                        {"id": 1, "name": "Alice"},
                        {"id": 2, "name": null}
                    ]""");

            var view = createJsonView(
                    jsonFile.toString(), null, Set.of(expressionField("id", "id"), expressionField("name", "name")));
            var evaluator = new DuckDbLogicalViewEvaluator(connection);
            var context = EvaluationContext.defaults();

            StepVerifier.create(
                            evaluator.evaluate(view, source -> null, context).collectList())
                    .assertNext(iterations -> {
                        assertThat(iterations).hasSize(2);

                        var second = iterations.get(1);
                        assertThat(second.getValue("id")).isEqualTo(Optional.of("2"));
                        assertThat(second.getValue("name")).isEmpty();
                    })
                    .verifyComplete();
        }

        @Test
        void evaluate_jsonSourceWithMultipleFields_producesCorrectValues() throws IOException {
            var jsonFile = tempDir.resolve("multi_field.json");
            Files.writeString(jsonFile, """
                    [
                        {"id": "x1", "value": "hello", "count": 10},
                        {"id": "x2", "value": "world", "count": 20}
                    ]""");

            var view = createJsonView(
                    jsonFile.toString(),
                    null,
                    Set.of(
                            expressionField("id", "id"),
                            expressionField("value", "value"),
                            expressionField("count", "count")));
            var evaluator = new DuckDbLogicalViewEvaluator(connection);
            var context = EvaluationContext.defaults();

            StepVerifier.create(
                            evaluator.evaluate(view, source -> null, context).collectList())
                    .assertNext(iterations -> {
                        assertThat(iterations).hasSize(2);

                        var first = iterations.get(0);
                        assertThat(first.getValue("id")).isEqualTo(Optional.of("x1"));
                        assertThat(first.getValue("value")).isEqualTo(Optional.of("hello"));
                        assertThat(first.getValue("count")).isEqualTo(Optional.of("10"));

                        var second = iterations.get(1);
                        assertThat(second.getValue("id")).isEqualTo(Optional.of("x2"));
                        assertThat(second.getValue("value")).isEqualTo(Optional.of("world"));
                        assertThat(second.getValue("count")).isEqualTo(Optional.of("20"));
                    })
                    .verifyComplete();
        }

        @Test
        void evaluate_jsonIteratorSource_populatesSourceEvaluation() throws IOException {
            var jsonFile = tempDir.resolve("fallback.json");
            Files.writeString(jsonFile, """
                    {"people": [
                        {"name": "Alice", "extra": "x1"},
                        {"name": "Bob", "extra": "x2"}
                    ]}""");

            // Only "$.name" is a compiled view field; "$.extra" is not in the view
            var view = createJsonView(jsonFile.toString(), "$.people[*]", Set.of(expressionField("name", "$.name")));
            var evaluator = new DuckDbLogicalViewEvaluator(connection);
            // Use forImplicitView to retain source evaluation (as the engine does for implicit views
            // that need source-level fallback for gather expressions)
            var context = EvaluationContext.forImplicitView(null);

            StepVerifier.create(
                            evaluator.evaluate(view, source -> null, context).collectList())
                    .assertNext(iterations -> {
                        assertThat(iterations).hasSize(2);

                        var first = iterations.get(0);
                        assertThat(first.getValue("name")).isEqualTo(Optional.of("Alice"));
                        // Source evaluation is populated because __iter was projected
                        assertThat(first.getSourceEvaluation()).isPresent();
                        // Source evaluation can evaluate expressions not in view fields
                        assertThat(first.getSourceEvaluation().get().apply("$.extra"))
                                .isEqualTo(Optional.of("x1"));

                        var second = iterations.get(1);
                        assertThat(second.getSourceEvaluation()).isPresent();
                        assertThat(second.getSourceEvaluation().get().apply("$.extra"))
                                .isEqualTo(Optional.of("x2"));
                    })
                    .verifyComplete();
        }

        @Test
        void evaluate_jsonSource_populatesReferenceableKeys() throws IOException {
            var jsonFile = tempDir.resolve("refkeys.json");
            Files.writeString(jsonFile, """
                    [
                        {"name": "Alice", "age": 30}
                    ]""");

            var view = createJsonView(
                    jsonFile.toString(), null, Set.of(expressionField("name", "name"), expressionField("age", "age")));
            var evaluator = new DuckDbLogicalViewEvaluator(connection);
            var context = EvaluationContext.defaults();

            StepVerifier.create(
                            evaluator.evaluate(view, source -> null, context).collectList())
                    .assertNext(iterations -> {
                        assertThat(iterations).hasSize(1);

                        var first = iterations.get(0);
                        var refKeys = first.getReferenceableKeys();
                        assertThat(refKeys).isPresent();
                        var keys = refKeys.get();
                        assertThat(keys).contains("name");
                        assertThat(keys).contains("age");
                        assertThat(keys).contains("#");
                        assertThat(keys).contains("name.#");
                        assertThat(keys).contains("age.#");
                        // <it> and internal keys should not be referenceable
                        assertThat(keys).doesNotContain("<it>");
                    })
                    .verifyComplete();
        }

        @Test
        void evaluate_jsonSource_withoutRetainSourceEval_doesNotPopulateSourceEvaluation() throws IOException {
            var jsonFile = tempDir.resolve("nosource.json");
            Files.writeString(jsonFile, """
                    {"people": [
                        {"name": "Alice"}
                    ]}""");

            var view = createJsonView(jsonFile.toString(), "$.people[*]", Set.of(expressionField("name", "$.name")));
            var evaluator = new DuckDbLogicalViewEvaluator(connection);
            // defaults() has retainSourceEvaluation=false
            var context = EvaluationContext.defaults();

            StepVerifier.create(
                            evaluator.evaluate(view, source -> null, context).collectList())
                    .assertNext(iterations -> {
                        assertThat(iterations).hasSize(1);
                        assertThat(iterations.get(0).getSourceEvaluation()).isNotPresent();
                    })
                    .verifyComplete();
        }

        @Test
        void evaluate_jsonSource_jdbcFallback_producesIdenticalResults() throws IOException {
            var jsonFile = tempDir.resolve("jdbc_fallback.json");
            Files.writeString(jsonFile, """
                    [
                        {"name": "Alice", "age": 30},
                        {"name": "Bob", "age": 25}
                    ]""");

            var view = createJsonView(
                    jsonFile.toString(), null, Set.of(expressionField("name", "name"), expressionField("age", "age")));
            // useArrow=false forces JDBC row-by-row path
            var jdbcEvaluator = new DuckDbLogicalViewEvaluator(connection, false);
            var context = EvaluationContext.defaults();

            StepVerifier.create(jdbcEvaluator
                            .evaluate(view, source -> null, context)
                            .collectList())
                    .assertNext(iterations -> {
                        assertThat(iterations).hasSize(2);

                        var first = iterations.get(0);
                        assertThat(first.getValue("name")).isEqualTo(Optional.of("Alice"));
                        assertThat(first.getValue("age")).isEqualTo(Optional.of("30"));

                        var second = iterations.get(1);
                        assertThat(second.getValue("name")).isEqualTo(Optional.of("Bob"));
                        assertThat(second.getValue("age")).isEqualTo(Optional.of("25"));
                    })
                    .verifyComplete();
        }
    }

    // --- JSON bracket notation tests ---

    @Nested
    class JsonBracketNotationEvaluation {

        @Test
        void evaluate_jsonSourceWithBracketNotationKeys_extractsCorrectValues() throws IOException {
            var jsonFile = tempDir.resolve("bracket_keys.json");
            Files.writeString(jsonFile, """
                    {
                        "countries": [
                            {"Country Code": 1, "Name": "Bolivia"},
                            {"Country Code": 2, "Name": "Ireland"}
                        ]
                    }""");

            var view = createJsonView(
                    jsonFile.toString(),
                    "$.countries[*]",
                    Set.of(expressionField("code", "$['Country Code']"), expressionField("name", "$.Name")));
            var evaluator = new DuckDbLogicalViewEvaluator(connection);
            var context = EvaluationContext.defaults();

            StepVerifier.create(
                            evaluator.evaluate(view, source -> null, context).collectList())
                    .assertNext(iterations -> {
                        assertThat(iterations).hasSize(2);

                        var first = iterations.get(0);
                        assertThat(first.getValue("code")).isEqualTo(Optional.of("1"));
                        assertThat(first.getValue("name")).isEqualTo(Optional.of("Bolivia"));

                        var second = iterations.get(1);
                        assertThat(second.getValue("code")).isEqualTo(Optional.of("2"));
                        assertThat(second.getValue("name")).isEqualTo(Optional.of("Ireland"));
                    })
                    .verifyComplete();
        }
    }

    // --- JSON filter function extension tests ---

    @Nested
    class JsonFilterFunctionEvaluation {

        @Test
        void evaluate_jsonSourceWithLengthFilter_filtersCorrectly() throws IOException {
            var jsonFile = tempDir.resolve("length_filter.json");
            Files.writeString(jsonFile, """
                    {
                        "items": [
                            {"name": "Alice", "tags": ["a", "b", "c"]},
                            {"name": "Bob", "tags": ["x"]},
                            {"name": "Charlie", "tags": ["p", "q"]}
                        ]
                    }""");

            var view = createJsonView(
                    jsonFile.toString(), "$.items[?(length(@.tags) > 1)]", Set.of(expressionField("name", "$.name")));
            var evaluator = new DuckDbLogicalViewEvaluator(connection);
            var context = EvaluationContext.defaults();

            StepVerifier.create(
                            evaluator.evaluate(view, source -> null, context).collectList())
                    .assertNext(iterations -> {
                        // Only Alice (3 tags) and Charlie (2 tags) should pass length > 1
                        assertThat(iterations).hasSize(2);

                        var names = iterations.stream()
                                .map(it -> it.getValue("name"))
                                .toList();
                        assertThat(names).containsExactlyInAnyOrder(Optional.of("Alice"), Optional.of("Charlie"));
                    })
                    .verifyComplete();
        }

        @Test
        void evaluate_jsonSourceWithMatchFilter_filtersCorrectly() throws IOException {
            var jsonFile = tempDir.resolve("match_filter.json");
            Files.writeString(jsonFile, """
                    {
                        "items": [
                            {"name": "test-abc"},
                            {"name": "test-xyz"},
                            {"name": "prod-abc"},
                            {"name": "test-def"}
                        ]
                    }""");

            var view = createJsonView(
                    jsonFile.toString(),
                    "$.items[?(match(@.name, 'test-.*'))]",
                    Set.of(expressionField("name", "$.name")));
            var evaluator = new DuckDbLogicalViewEvaluator(connection);
            var context = EvaluationContext.defaults();

            StepVerifier.create(
                            evaluator.evaluate(view, source -> null, context).collectList())
                    .assertNext(iterations -> {
                        // Only items whose name fully matches 'test-.*': test-abc, test-xyz, test-def
                        assertThat(iterations).hasSize(3);

                        var names = iterations.stream()
                                .map(it -> it.getValue("name"))
                                .toList();
                        assertThat(names)
                                .containsExactlyInAnyOrder(
                                        Optional.of("test-abc"), Optional.of("test-xyz"), Optional.of("test-def"));
                    })
                    .verifyComplete();
        }
    }

    // --- CSV source tests ---

    @Nested
    class CsvSourceEvaluation {

        @Test
        void evaluate_csvSource_producesViewIterations() throws IOException {
            var csvFile = tempDir.resolve("data.csv");
            Files.writeString(csvFile, """
                    name,score
                    Alice,95
                    Bob,88
                    Charlie,72""");

            var view = createCsvView(
                    csvFile.toString(), Set.of(expressionField("name", "name"), expressionField("score", "score")));
            var evaluator = new DuckDbLogicalViewEvaluator(connection);
            var context = EvaluationContext.defaults();

            StepVerifier.create(
                            evaluator.evaluate(view, source -> null, context).collectList())
                    .assertNext(iterations -> {
                        assertThat(iterations).hasSize(3);

                        // Per the RML I/O spec, CSV has no native typing — every CSV value is a
                        // string. The DuckDB CSV handler reads with all_varchar = true, so
                        // numeric-looking columns surface as String values rather than Long.
                        assertThat(iterations.get(0).getValue("name")).isEqualTo(Optional.of("Alice"));
                        assertThat(iterations.get(0).getValue("score")).isEqualTo(Optional.of("95"));

                        assertThat(iterations.get(1).getValue("name")).isEqualTo(Optional.of("Bob"));
                        assertThat(iterations.get(1).getValue("score")).isEqualTo(Optional.of("88"));

                        assertThat(iterations.get(2).getValue("name")).isEqualTo(Optional.of("Charlie"));
                        assertThat(iterations.get(2).getValue("score")).isEqualTo(Optional.of("72"));
                    })
                    .verifyComplete();
        }
    }

    // --- CSVW source tests ---

    @Nested
    class CsvwSourceEvaluation {

        @Test
        void evaluate_csvwSourceWithDelimiter_producesViewIterations() throws IOException {
            var csvFile = tempDir.resolve("semicolon.csv");
            Files.writeString(csvFile, """
                    name;score
                    Alice;95
                    Bob;88""");

            var view = createCsvwView(
                    csvFile.toString(),
                    mockCsvwDialect(";", null, null, false, null),
                    Set.of(),
                    Set.of(expressionField("name", "name"), expressionField("score", "score")));
            var evaluator = new DuckDbLogicalViewEvaluator(connection);
            var context = EvaluationContext.defaults();

            StepVerifier.create(
                            evaluator.evaluate(view, source -> null, context).collectList())
                    .assertNext(iterations -> {
                        assertThat(iterations).hasSize(2);

                        assertThat(iterations.get(0).getValue("name")).isEqualTo(Optional.of("Alice"));
                        assertThat(iterations.get(0).getValue("score")).isEqualTo(Optional.of("95"));

                        assertThat(iterations.get(1).getValue("name")).isEqualTo(Optional.of("Bob"));
                        assertThat(iterations.get(1).getValue("score")).isEqualTo(Optional.of("88"));
                    })
                    .verifyComplete();
        }

        @Test
        void evaluate_csvwSourceWithNullValue_treatsAsNull() throws IOException {
            var csvFile = tempDir.resolve("nulls.csv");
            Files.writeString(csvFile, """
                    ID;Name
                    10;Venus
                    11;NULL
                    12;Serena""");

            var view = createCsvwView(
                    csvFile.toString(),
                    mockCsvwDialect(";", null, null, false, null),
                    Set.of("NULL"),
                    Set.of(expressionField("ID", "ID"), expressionField("Name", "Name")));
            var evaluator = new DuckDbLogicalViewEvaluator(connection);
            var context = EvaluationContext.defaults();

            StepVerifier.create(
                            evaluator.evaluate(view, source -> null, context).collectList())
                    .assertNext(iterations -> {
                        assertThat(iterations).hasSize(3);

                        assertThat(iterations.get(0).getValue("Name")).isEqualTo(Optional.of("Venus"));
                        assertThat(iterations.get(1).getValue("Name")).isEmpty();
                        assertThat(iterations.get(2).getValue("Name")).isEqualTo(Optional.of("Serena"));
                    })
                    .verifyComplete();
        }

        @Test
        void evaluate_csvwSourceWithTrim_trimsWhitespace() throws IOException {
            var csvFile = tempDir.resolve("trimmed.csv");
            Files.writeString(csvFile, """
                    ID,Name
                      10  ,Venus""");

            var view = createCsvwView(
                    csvFile.toString(),
                    mockCsvwDialect(null, null, null, true, null),
                    Set.of(),
                    Set.of(expressionField("ID", "ID"), expressionField("Name", "Name")));
            var evaluator = new DuckDbLogicalViewEvaluator(connection);
            var context = EvaluationContext.defaults();

            StepVerifier.create(
                            evaluator.evaluate(view, source -> null, context).collectList())
                    .assertNext(iterations -> {
                        assertThat(iterations).hasSize(1);
                        assertThat(iterations.get(0).getValue("ID")).isEqualTo(Optional.of("10"));
                        assertThat(iterations.get(0).getValue("Name")).isEqualTo(Optional.of("Venus"));
                    })
                    .verifyComplete();
        }

        @Test
        void evaluate_csvwSourceWithCommentPrefix_skipsCommentLines() throws IOException {
            var csvFile = tempDir.resolve("comments.csv");
            Files.writeString(csvFile, """
                    # comments
                    ID,Name
                    10,Venus
                    # comment""");

            var view = createCsvwView(
                    csvFile.toString(),
                    mockCsvwDialect(null, null, null, false, "#"),
                    Set.of(),
                    Set.of(expressionField("ID", "ID"), expressionField("Name", "Name")));
            var evaluator = new DuckDbLogicalViewEvaluator(connection);
            var context = EvaluationContext.defaults();

            StepVerifier.create(
                            evaluator.evaluate(view, source -> null, context).collectList())
                    .assertNext(iterations -> {
                        assertThat(iterations).hasSize(1);
                        assertThat(iterations.get(0).getValue("ID")).isEqualTo(Optional.of("10"));
                        assertThat(iterations.get(0).getValue("Name")).isEqualTo(Optional.of("Venus"));
                    })
                    .verifyComplete();
        }

        @Test
        void evaluate_csvwSourceWithQuoteChar_parsesQuotedHeaders() throws IOException {
            var csvFile = tempDir.resolve("quoted.csv");
            Files.writeString(csvFile, """
                    'id','name','age'
                    0,Monica Geller,33
                    1,Rachel Green,34""");

            var view = createCsvwView(
                    csvFile.toString(),
                    mockCsvwDialect(null, "'", null, false, null),
                    Set.of(),
                    Set.of(expressionField("id", "id"), expressionField("name", "name")));
            var evaluator = new DuckDbLogicalViewEvaluator(connection);
            var context = EvaluationContext.defaults();

            StepVerifier.create(
                            evaluator.evaluate(view, source -> null, context).collectList())
                    .assertNext(iterations -> {
                        assertThat(iterations).hasSize(2);
                        assertThat(iterations.get(0).getValue("id")).isEqualTo(Optional.of("0"));
                        assertThat(iterations.get(0).getValue("name")).isEqualTo(Optional.of("Monica Geller"));
                    })
                    .verifyComplete();
        }

        @Test
        void evaluate_csvwSourceWithTabDelimiter_parsesTsv() throws IOException {
            var tsvFile = tempDir.resolve("data.tsv");
            Files.writeString(tsvFile, "ID\tName\n10\tVenus\n");

            var view = createCsvwView(
                    tsvFile.toString(),
                    mockCsvwDialect("\t", null, null, false, null),
                    Set.of(),
                    Set.of(expressionField("ID", "ID"), expressionField("Name", "Name")));
            var evaluator = new DuckDbLogicalViewEvaluator(connection);
            var context = EvaluationContext.defaults();

            StepVerifier.create(
                            evaluator.evaluate(view, source -> null, context).collectList())
                    .assertNext(iterations -> {
                        assertThat(iterations).hasSize(1);
                        assertThat(iterations.get(0).getValue("ID")).isEqualTo(Optional.of("10"));
                        assertThat(iterations.get(0).getValue("Name")).isEqualTo(Optional.of("Venus"));
                    })
                    .verifyComplete();
        }

        @Test
        void evaluate_csvwSourceWithoutDialect_fallsBackToReadCsvAuto() throws IOException {
            var csvFile = tempDir.resolve("plain_csvw.csv");
            Files.writeString(csvFile, """
                    name,score
                    Alice,95""");

            var view = createCsvwViewWithoutDialect(
                    csvFile.toString(), Set.of(expressionField("name", "name"), expressionField("score", "score")));
            var evaluator = new DuckDbLogicalViewEvaluator(connection);
            var context = EvaluationContext.defaults();

            StepVerifier.create(
                            evaluator.evaluate(view, source -> null, context).collectList())
                    .assertNext(iterations -> {
                        assertThat(iterations).hasSize(1);
                        assertThat(iterations.get(0).getValue("name")).isEqualTo(Optional.of("Alice"));
                    })
                    .verifyComplete();
        }
    }

    // --- Projection tests ---

    @Nested
    class ProjectionEvaluation {

        @Test
        void evaluate_withProjection_selectsOnlyProjectedFields() throws IOException {
            var jsonFile = tempDir.resolve("projection.json");
            Files.writeString(jsonFile, """
                    [
                        {"name": "Alice", "age": 30, "city": "Amsterdam"},
                        {"name": "Bob", "age": 25, "city": "Berlin"}
                    ]""");

            var view = createJsonView(
                    jsonFile.toString(),
                    null,
                    Set.of(
                            expressionField("name", "name"),
                            expressionField("age", "age"),
                            expressionField("city", "city")));
            var evaluator = new DuckDbLogicalViewEvaluator(connection);
            var context = EvaluationContext.withProjectedFields(Set.of("name", "city"));

            StepVerifier.create(
                            evaluator.evaluate(view, source -> null, context).collectList())
                    .assertNext(iterations -> {
                        assertThat(iterations).hasSize(2);

                        var first = iterations.get(0);
                        assertThat(first.getKeys()).containsExactlyInAnyOrder("#", "name", "name.#", "city", "city.#");
                        assertThat(first.getValue("name")).isEqualTo(Optional.of("Alice"));
                        assertThat(first.getValue("city")).isEqualTo(Optional.of("Amsterdam"));
                        // "age" should not be present
                        assertThat(first.getValue("age")).isEmpty();
                    })
                    .verifyComplete();
        }
    }

    // --- Limit tests ---

    @Nested
    class LimitEvaluation {

        @Test
        void evaluate_withLimit_limitsIterations() throws IOException {
            var jsonFile = tempDir.resolve("limit.json");
            Files.writeString(jsonFile, """
                    [
                        {"id": 1},
                        {"id": 2},
                        {"id": 3},
                        {"id": 4},
                        {"id": 5}
                    ]""");

            var view = createJsonView(jsonFile.toString(), null, Set.of(expressionField("id", "id")));
            var evaluator = new DuckDbLogicalViewEvaluator(connection);
            var context = EvaluationContext.withProjectedFieldsAndLimit(Set.of(), 3L);

            StepVerifier.create(
                            evaluator.evaluate(view, source -> null, context).collectList())
                    .assertNext(iterations -> assertThat(iterations).hasSize(3))
                    .verifyComplete();
        }
    }

    // --- Dedup tests ---

    @Nested
    class DedupEvaluation {

        @Test
        void evaluate_withDedup_removesDuplicates() throws IOException {
            var jsonFile = tempDir.resolve("dedup.json");
            Files.writeString(jsonFile, """
                    [
                        {"name": "Alice", "role": "admin"},
                        {"name": "Bob", "role": "user"},
                        {"name": "Alice", "role": "admin"},
                        {"name": "Bob", "role": "user"}
                    ]""");

            var view = createJsonView(
                    jsonFile.toString(),
                    null,
                    Set.of(expressionField("name", "name"), expressionField("role", "role")));
            var evaluator = new DuckDbLogicalViewEvaluator(connection);
            var context = EvaluationContext.of(Set.of(), DedupStrategy.exact(), null);

            StepVerifier.create(
                            evaluator.evaluate(view, source -> null, context).collectList())
                    .assertNext(iterations -> {
                        assertThat(iterations).hasSize(2);
                        assertThat(iterations.get(0).getIndex()).isZero();
                        assertThat(iterations.get(1).getIndex()).isEqualTo(1);
                    })
                    .verifyComplete();
        }
    }

    // --- Index column tests ---

    @Nested
    class IndexColumnHandling {

        @Test
        void evaluate_emitsZeroBasedIndex_notInKeysButAccessibleViaGetIndex() throws IOException {
            var jsonFile = tempDir.resolve("index.json");
            Files.writeString(jsonFile, """
                    [
                        {"name": "Alice"},
                        {"name": "Bob"},
                        {"name": "Charlie"}
                    ]""");

            var view = createJsonView(jsonFile.toString(), null, Set.of(expressionField("name", "name")));
            var evaluator = new DuckDbLogicalViewEvaluator(connection);
            var context = EvaluationContext.defaults();

            StepVerifier.create(
                            evaluator.evaluate(view, source -> null, context).collectList())
                    .assertNext(iterations -> {
                        assertThat(iterations).hasSize(3);

                        // __idx should NOT be in the keys
                        for (var iteration : iterations) {
                            assertThat(iteration.getKeys())
                                    .isNotEmpty()
                                    .doesNotContain(DuckDbViewCompiler.INDEX_COLUMN);
                        }

                        // getIndex() should return 0-based sequential values
                        // (ROW_NUMBER() is 1-based, converted to 0-based by evaluator)
                        assertThat(iterations.get(0).getIndex()).isZero();
                        assertThat(iterations.get(1).getIndex()).isEqualTo(1);
                        assertThat(iterations.get(2).getIndex()).isEqualTo(2);

                        // "#" key should be present in values with 0-based index
                        assertThat(iterations.get(0).getValue("#")).isEqualTo(Optional.of(0));
                        assertThat(iterations.get(1).getValue("#")).isEqualTo(Optional.of(1));
                        assertThat(iterations.get(2).getValue("#")).isEqualTo(Optional.of(2));
                    })
                    .verifyComplete();
        }
    }

    // --- ViewIteration contract tests ---

    @Nested
    class ViewIterationContract {

        @Test
        void evaluate_viewIteration_returnsEmptyForReferenceFormulationAndSourceEvaluation() throws IOException {
            var jsonFile = tempDir.resolve("contract.json");
            Files.writeString(jsonFile, """
                    [{"name": "Alice"}]""");

            var view = createJsonView(jsonFile.toString(), null, Set.of(expressionField("name", "name")));
            var evaluator = new DuckDbLogicalViewEvaluator(connection);
            var context = EvaluationContext.defaults();

            StepVerifier.create(evaluator.evaluate(view, source -> null, context))
                    .assertNext(iteration -> {
                        assertThat(iteration.getFieldReferenceFormulation("name"))
                                .isEmpty();
                        // JSON iterator path: string fields have no natural datatype
                        // (json_type returns 'VARCHAR' which has no XSD mapping)
                        assertThat(iteration.getNaturalDatatype("name")).isEmpty();
                        // Index key always has xsd:integer
                        assertThat(iteration.getNaturalDatatype("#")).isEqualTo(Optional.of(XSD.INTEGER));
                        assertThat(iteration.getSourceEvaluation()).isEmpty();
                    })
                    .verifyComplete();
        }

        @Test
        void evaluate_viewIteration_returnsEmptyForAbsentKey() throws IOException {
            var jsonFile = tempDir.resolve("absent.json");
            Files.writeString(jsonFile, """
                    [{"name": "Alice"}]""");

            var view = createJsonView(jsonFile.toString(), null, Set.of(expressionField("name", "name")));
            var evaluator = new DuckDbLogicalViewEvaluator(connection);
            var context = EvaluationContext.defaults();

            StepVerifier.create(evaluator.evaluate(view, source -> null, context))
                    .assertNext(iteration ->
                            assertThat(iteration.getValue("nonexistent")).isEmpty())
                    .verifyComplete();
        }
    }

    // --- Type inference tests ---

    @Nested
    class TypeInferenceEvaluation {

        @Test
        void evaluate_jsonIteratorWithIntegerField_producesIntegerNaturalDatatype() throws IOException {
            var jsonFile = tempDir.resolve("typed.json");
            Files.writeString(jsonFile, """
                    {
                        "people": [
                            {"name": "alice", "birth_year": 1995},
                            {"name": "bob", "birth_year": 1999}
                        ]
                    }""");

            var nameField = expressionField("name", "$.name");
            var birthYearField = expressionField("birthyear", "$.birth_year");

            @SuppressWarnings("unchecked")
            var fields = (Set<Field>) (Set<?>) Set.of(nameField, birthYearField);

            var view = createJsonViewWithIterableFields(jsonFile.toString(), "$.people[*]", fields);
            var evaluator = new DuckDbLogicalViewEvaluator(connection);
            var context = EvaluationContext.defaults();

            StepVerifier.create(
                            evaluator.evaluate(view, source -> null, context).collectList())
                    .assertNext(iterations -> {
                        assertThat(iterations).hasSize(2);

                        var first = iterations.get(0);
                        // String fields should have no natural datatype (VARCHAR maps to nothing)
                        assertThat(first.getNaturalDatatype("name")).isEmpty();
                        // Integer fields should have xsd:integer
                        assertThat(first.getNaturalDatatype("birthyear")).isEqualTo(Optional.of(XSD.INTEGER));
                        // Index key should always have xsd:integer
                        assertThat(first.getNaturalDatatype("#")).isEqualTo(Optional.of(XSD.INTEGER));
                        // Ordinal companions should have xsd:integer
                        assertThat(first.getNaturalDatatype("name.#")).isEqualTo(Optional.of(XSD.INTEGER));
                        assertThat(first.getNaturalDatatype("birthyear.#")).isEqualTo(Optional.of(XSD.INTEGER));
                    })
                    .verifyComplete();
        }

        @Test
        void evaluate_jsonIteratorWithMixedTypes_producesCorrectDatatypes() throws IOException {
            var jsonFile = tempDir.resolve("mixed_types.json");
            Files.writeString(jsonFile, """
                    {
                        "data": [
                            {"label": "test", "count": 42, "ratio": 3.14, "active": true}
                        ]
                    }""");

            var labelField = expressionField("label", "$.label");
            var countField = expressionField("count", "$.count");
            var ratioField = expressionField("ratio", "$.ratio");
            var activeField = expressionField("active", "$.active");

            @SuppressWarnings("unchecked")
            var fields = (Set<Field>) (Set<?>) Set.of(labelField, countField, ratioField, activeField);

            var view = createJsonViewWithIterableFields(jsonFile.toString(), "$.data[*]", fields);
            var evaluator = new DuckDbLogicalViewEvaluator(connection);
            var context = EvaluationContext.defaults();

            StepVerifier.create(evaluator.evaluate(view, source -> null, context))
                    .assertNext(iteration -> {
                        assertThat(iteration.getNaturalDatatype("label")).isEmpty();
                        assertThat(iteration.getNaturalDatatype("count")).isEqualTo(Optional.of(XSD.INTEGER));
                        assertThat(iteration.getNaturalDatatype("ratio")).isEqualTo(Optional.of(XSD.DOUBLE));
                        assertThat(iteration.getNaturalDatatype("active")).isEqualTo(Optional.of(XSD.BOOLEAN));
                    })
                    .verifyComplete();
        }

        @Test
        void evaluate_csvSource_producesNoNaturalDatatypeForFields() throws IOException {
            var csvFile = tempDir.resolve("typed.csv");
            Files.writeString(csvFile, """
                    name,score
                    Alice,95""");

            var view = createCsvView(
                    csvFile.toString(), Set.of(expressionField("name", "name"), expressionField("score", "score")));
            var evaluator = new DuckDbLogicalViewEvaluator(connection);
            var context = EvaluationContext.defaults();

            StepVerifier.create(evaluator.evaluate(view, source -> null, context))
                    .assertNext(iteration -> {
                        // CSV fields have no JSON type info — natural datatype is empty
                        assertThat(iteration.getNaturalDatatype("name")).isEmpty();
                        assertThat(iteration.getNaturalDatatype("score")).isEmpty();
                        // Index and ordinal keys always have xsd:integer
                        assertThat(iteration.getNaturalDatatype("#")).isEqualTo(Optional.of(XSD.INTEGER));
                        assertThat(iteration.getNaturalDatatype("name.#")).isEqualTo(Optional.of(XSD.INTEGER));
                    })
                    .verifyComplete();
        }
    }

    // --- Error handling tests ---

    @Nested
    class ErrorHandling {

        @Test
        void evaluate_invalidSource_emitsError() {
            var view = createJsonView("/nonexistent/path/to/file.json", null, Set.of(expressionField("id", "id")));
            var evaluator = new DuckDbLogicalViewEvaluator(connection);
            var context = EvaluationContext.defaults();

            StepVerifier.create(evaluator.evaluate(view, source -> null, context))
                    .expectErrorMatches(e -> e instanceof IllegalArgumentException
                            && e.getMessage().contains("Source file not found"))
                    .verify();
        }

        @Test
        void evaluate_csvSourceWithCaseMismatchedReference_emitsError() throws IOException {
            var csvFile = tempDir.resolve("case_sensitive.csv");
            Files.writeString(csvFile, """
                    Name,Score
                    Alice,95""");

            // "name" reference does not match "Name" case-sensitively
            var view = createCsvView(csvFile.toString(), Set.of(expressionField("name", "name")));
            var evaluator = new DuckDbLogicalViewEvaluator(connection);
            var context = EvaluationContext.defaults();

            StepVerifier.create(evaluator.evaluate(view, source -> null, context))
                    .expectErrorMatches(e -> e instanceof IllegalArgumentException
                            && e.getMessage().contains("case-sensitively"))
                    .verify();
        }

        @Test
        void evaluate_invalidIteratorSyntax_emitsError() throws IOException {
            var jsonFile = tempDir.resolve("valid_data.json");
            Files.writeString(jsonFile, """
                    {"students": [{"ID": 10, "Name": "Venus"}]}""");

            // Iterator has extra trailing ']' which is invalid JSONPath syntax
            var view = createJsonView(
                    jsonFile.toString(),
                    "$.students[*]]",
                    Set.of(expressionField("id", "$.ID"), expressionField("name", "$.Name")));
            var evaluator = new DuckDbLogicalViewEvaluator(connection);
            var context = EvaluationContext.defaults();

            StepVerifier.create(evaluator.evaluate(view, source -> null, context))
                    .expectErrorMatches(e -> e instanceof IllegalArgumentException
                            && e.getMessage().contains("Invalid JSONPath expression"))
                    .verify();
        }
    }

    // --- Reactive wrapping tests ---

    @Nested
    class ReactiveWrapping {

        @Test
        void evaluate_executesOnBoundedElasticScheduler() throws IOException {
            var jsonFile = tempDir.resolve("scheduler.json");
            Files.writeString(jsonFile, """
                    [{"id": 1}]""");

            var view = createJsonView(jsonFile.toString(), null, Set.of(expressionField("id", "id")));
            var evaluator = new DuckDbLogicalViewEvaluator(connection);
            var context = EvaluationContext.defaults();

            // Verify the flux completes successfully when subscribed on bounded elastic
            StepVerifier.create(evaluator.evaluate(view, source -> null, context))
                    .assertNext(
                            iteration -> assertThat(iteration.getValue("id")).isEqualTo(Optional.of("1")))
                    .verifyComplete();
        }

        @Test
        void evaluate_cancellation_stopsWithoutError() throws IOException {
            var jsonFile = tempDir.resolve("cancel.json");
            var jsonContent = new StringBuilder("[");
            for (var i = 0; i < 100; i++) {
                if (i > 0) {
                    jsonContent.append(",");
                }
                jsonContent.append("{\"id\": %d}".formatted(i));
            }
            jsonContent.append("]");
            Files.writeString(jsonFile, jsonContent.toString());

            var view = createJsonView(jsonFile.toString(), null, Set.of(expressionField("id", "id")));
            var evaluator = new DuckDbLogicalViewEvaluator(connection);
            var context = EvaluationContext.defaults();

            StepVerifier.create(evaluator.evaluate(view, source -> null, context), 3)
                    .expectNextCount(3)
                    .thenCancel()
                    .verify();
        }

        @Test
        void evaluate_multipleViewIterationsStream_correctly() throws IOException {
            var jsonFile = tempDir.resolve("stream.json");
            var jsonContent = new StringBuilder("[");
            for (var i = 0; i < 100; i++) {
                if (i > 0) {
                    jsonContent.append(",");
                }
                jsonContent.append("{\"id\": %d}".formatted(i));
            }
            jsonContent.append("]");
            Files.writeString(jsonFile, jsonContent.toString());

            var view = createJsonView(jsonFile.toString(), null, Set.of(expressionField("id", "id")));
            var evaluator = new DuckDbLogicalViewEvaluator(connection);
            var context = EvaluationContext.defaults();

            StepVerifier.create(
                            evaluator.evaluate(view, source -> null, context).count())
                    .assertNext(count -> assertThat(count).isEqualTo(100L))
                    .verifyComplete();
        }
    }

    // --- Multi-valued expression field tests ---

    @Nested
    class MultiValuedExpressionFieldEvaluation {

        @Test
        void evaluate_multiValuedExpressionField_producesRowPerElement() throws IOException {
            var jsonFile = tempDir.resolve("multi_valued.json");
            // Both people have 2 items to conclusively verify per-parent ordinal reset
            Files.writeString(jsonFile, """
                    {
                        "people": [
                            {"name": "Alice", "items": ["book", "pen"]},
                            {"name": "Bob", "items": ["cup", "mug"]}
                        ]
                    }""");

            var nameField = expressionField("name", "$.name");
            var itemField = expressionField("item", "$.items[*]");

            @SuppressWarnings("unchecked")
            var fields = (Set<Field>) (Set<?>) Set.of(nameField, itemField);

            var view = createJsonViewWithIterableFields(jsonFile.toString(), "$.people[*]", fields);
            var evaluator = new DuckDbLogicalViewEvaluator(connection);
            var context = EvaluationContext.defaults();

            StepVerifier.create(
                            evaluator.evaluate(view, source -> null, context).collectList())
                    .assertNext(iterations -> {
                        // 2 + 2 = 4 rows total (Alice has 2 items, Bob has 2)
                        assertThat(iterations).hasSize(4);

                        var aliceRows = iterations.stream()
                                .filter(it -> Optional.of("Alice").equals(it.getValue("name")))
                                .toList();
                        var bobRows = iterations.stream()
                                .filter(it -> Optional.of("Bob").equals(it.getValue("name")))
                                .toList();

                        assertThat(aliceRows).hasSize(2);
                        assertThat(bobRows).hasSize(2);

                        // Verify item values
                        var aliceItems = aliceRows.stream()
                                .map(it -> it.getValue("item"))
                                .toList();
                        assertThat(aliceItems).containsExactlyInAnyOrder(Optional.of("book"), Optional.of("pen"));

                        var bobItems =
                                bobRows.stream().map(it -> it.getValue("item")).toList();
                        assertThat(bobItems).containsExactlyInAnyOrder(Optional.of("cup"), Optional.of("mug"));

                        // Verify per-parent ordinal reset: both Alice and Bob should have ordinals {0, 1}
                        var aliceOrdinals = aliceRows.stream()
                                .map(it -> it.getValue("item.#"))
                                .toList();
                        assertThat(aliceOrdinals).containsExactlyInAnyOrder(Optional.of(0L), Optional.of(1L));

                        var bobOrdinals = bobRows.stream()
                                .map(it -> it.getValue("item.#"))
                                .toList();
                        assertThat(bobOrdinals).containsExactlyInAnyOrder(Optional.of(0L), Optional.of(1L));

                        // Single-valued field name should have ordinal 0
                        assertThat(aliceRows.get(0).getValue("name.#")).isEqualTo(Optional.of(0L));
                    })
                    .verifyComplete();
        }

        @Test
        void evaluate_multiValuedExpressionFieldWithFilter_producesFilteredRows() throws IOException {
            var jsonFile = tempDir.resolve("multi_valued_filtered.json");
            Files.writeString(jsonFile, """
                    {
                        "people": [
                            {"name": "Alice", "items": [
                                {"label": "book", "active": true},
                                {"label": "pen", "active": false},
                                {"label": "lamp", "active": true}
                            ]},
                            {"name": "Bob", "items": [
                                {"label": "cup", "active": false},
                                {"label": "mug", "active": true}
                            ]}
                        ]
                    }""");

            var nameField = expressionField("name", "$.name");
            var itemField = expressionField("item", "$.items[?(@.active==true)]");

            @SuppressWarnings("unchecked")
            var fields = (Set<Field>) (Set<?>) Set.of(nameField, itemField);

            var view = createJsonViewWithIterableFields(jsonFile.toString(), "$.people[*]", fields);
            var evaluator = new DuckDbLogicalViewEvaluator(connection);
            var context = EvaluationContext.defaults();

            StepVerifier.create(
                            evaluator.evaluate(view, source -> null, context).collectList())
                    .assertNext(iterations -> {
                        // Alice has 2 active items (book, lamp), Bob has 1 (mug) => 3 rows total
                        assertThat(iterations).hasSize(3);

                        var aliceRows = iterations.stream()
                                .filter(it -> Optional.of("Alice").equals(it.getValue("name")))
                                .toList();
                        var bobRows = iterations.stream()
                                .filter(it -> Optional.of("Bob").equals(it.getValue("name")))
                                .toList();

                        assertThat(aliceRows).hasSize(2);
                        assertThat(bobRows).hasSize(1);

                        // Verify filtered item values (only active items, no inactive ones)
                        var aliceItemStrings = aliceRows.stream()
                                .map(it -> it.getValue("item").orElse("").toString())
                                .toList();
                        assertThat(aliceItemStrings).hasSize(2);
                        assertThat(aliceItemStrings)
                                .allSatisfy(arg -> assertThat(arg).contains("\"active\":true"));
                        assertThat(aliceItemStrings)
                                .allSatisfy(arg -> assertThat(arg).doesNotContain("\"active\":false"));

                        // Verify sequential ordinals after filtering (0-based, no gaps)
                        var aliceOrdinals = aliceRows.stream()
                                .map(it -> it.getValue("item.#"))
                                .toList();
                        assertThat(aliceOrdinals).containsExactlyInAnyOrder(Optional.of(0L), Optional.of(1L));

                        var bobOrdinals = bobRows.stream()
                                .map(it -> it.getValue("item.#"))
                                .toList();
                        assertThat(bobOrdinals).containsExactlyInAnyOrder(Optional.of(0L));
                    })
                    .verifyComplete();
        }

        @Test
        void evaluate_multiValuedExpressionFieldWithMidPathWildcard_expandsToIndividualValues() throws IOException {
            var jsonFile = tempDir.resolve("mid_path_wildcard.json");
            Files.writeString(jsonFile, """
                    {
                        "records": [
                            {"id": 1, "departments": [{"name": "Engineering"}, {"name": "Marketing"}]},
                            {"id": 2, "departments": [{"name": "Sales"}]}
                        ]
                    }""");

            var idField = expressionField("id", "$.id");
            var deptNameField = expressionField("dept_name", "$.departments[*].name");

            @SuppressWarnings("unchecked")
            var fields = (Set<Field>) (Set<?>) Set.of(idField, deptNameField);

            var view = createJsonViewWithIterableFields(jsonFile.toString(), "$.records[*]", fields);
            var evaluator = new DuckDbLogicalViewEvaluator(connection);
            var context = EvaluationContext.defaults();

            StepVerifier.create(
                            evaluator.evaluate(view, source -> null, context).collectList())
                    .assertNext(iterations -> {
                        // Row 1 has 2 departments, row 2 has 1 => 3 rows total
                        assertThat(iterations).hasSize(3);

                        var row1Rows = iterations.stream()
                                .filter(it -> Optional.of("1").equals(it.getValue("id")))
                                .toList();
                        var row2Rows = iterations.stream()
                                .filter(it -> Optional.of("2").equals(it.getValue("id")))
                                .toList();

                        assertThat(row1Rows).hasSize(2);
                        assertThat(row2Rows).hasSize(1);

                        // Verify individual department name values are expanded, not returned as a JSON array
                        var row1DeptNames = row1Rows.stream()
                                .map(it -> it.getValue("dept_name"))
                                .toList();
                        assertThat(row1DeptNames)
                                .containsExactlyInAnyOrder(Optional.of("Engineering"), Optional.of("Marketing"));

                        var row2DeptNames = row2Rows.stream()
                                .map(it -> it.getValue("dept_name"))
                                .toList();
                        assertThat(row2DeptNames).containsExactlyInAnyOrder(Optional.of("Sales"));

                        // Verify per-parent ordinal reset
                        var row1Ordinals = row1Rows.stream()
                                .map(it -> it.getValue("dept_name.#"))
                                .toList();
                        assertThat(row1Ordinals).containsExactlyInAnyOrder(Optional.of(0L), Optional.of(1L));

                        var row2Ordinals = row2Rows.stream()
                                .map(it -> it.getValue("dept_name.#"))
                                .toList();
                        assertThat(row2Ordinals).containsExactlyInAnyOrder(Optional.of(0L));
                    })
                    .verifyComplete();
        }
    }

    // --- Iterable field tests ---

    @Nested
    class IterableFieldEvaluation {

        @Test
        void evaluate_iterableField_producesPerParentOrdinals() throws IOException {
            var jsonFile = tempDir.resolve("iterable.json");
            Files.writeString(jsonFile, """
                    {
                        "people": [
                            {"name": "Alice", "hobbies": [{"value": "reading"}, {"value": "coding"}]},
                            {"name": "Bob", "hobbies": [{"value": "gaming"}, {"value": "cooking"}, {"value": "hiking"}]}
                        ]
                    }""");

            var nestedField = expressionField("hobby", "$.value");
            var iterableField = iterableField("item", "$.hobbies[*]", Set.of(nestedField));
            var topField = expressionField("name", "$.name");

            var view = createJsonViewWithIterableFields(
                    jsonFile.toString(), "$.people[*]", Set.of(topField, iterableField));
            var evaluator = new DuckDbLogicalViewEvaluator(connection);
            var context = EvaluationContext.defaults();

            StepVerifier.create(
                            evaluator.evaluate(view, source -> null, context).collectList())
                    .assertNext(iterations -> {
                        // 2 + 3 = 5 rows total (cross join of parent rows with nested arrays)
                        assertThat(iterations).hasSize(5);

                        // Group by parent name and verify per-parent ordinals
                        var aliceRows = iterations.stream()
                                .filter(it -> Optional.of("Alice").equals(it.getValue("name")))
                                .toList();
                        var bobRows = iterations.stream()
                                .filter(it -> Optional.of("Bob").equals(it.getValue("name")))
                                .toList();

                        assertThat(aliceRows).hasSize(2);
                        assertThat(bobRows).hasSize(3);

                        // Alice's ordinals should be 0 and 1 (reset per parent)
                        // DuckDB range() returns BIGINT, so ordinals are Long values
                        var aliceOrdinals = aliceRows.stream()
                                .map(it -> it.getValue("item.#"))
                                .toList();
                        assertThat(aliceOrdinals).containsExactlyInAnyOrder(Optional.of(0L), Optional.of(1L));

                        // Bob's ordinals should be 0, 1, and 2 (reset per parent)
                        var bobOrdinals = bobRows.stream()
                                .map(it -> it.getValue("item.#"))
                                .toList();
                        assertThat(bobOrdinals)
                                .containsExactlyInAnyOrder(Optional.of(0L), Optional.of(1L), Optional.of(2L));

                        // Verify hobby values are present
                        var aliceHobbies = aliceRows.stream()
                                .map(it -> it.getValue("item.hobby"))
                                .toList();
                        assertThat(aliceHobbies)
                                .containsExactlyInAnyOrder(Optional.of("reading"), Optional.of("coding"));

                        var bobHobbies = bobRows.stream()
                                .map(it -> it.getValue("item.hobby"))
                                .toList();
                        assertThat(bobHobbies)
                                .containsExactlyInAnyOrder(
                                        Optional.of("gaming"), Optional.of("cooking"), Optional.of("hiking"));

                        // Verify keys include item.# and item.hobby (plus ordinal companions)
                        assertThat(iterations.get(0).getKeys())
                                .containsExactlyInAnyOrder("#", "name", "name.#", "item.hobby", "item.#");
                    })
                    .verifyComplete();
        }
    }

    // --- Slice selector tests ---

    @Nested
    class SliceSelectorEvaluation {

        @Test
        void evaluate_iterableFieldWithSlice_selectsSlicedElements() throws IOException {
            var jsonFile = tempDir.resolve("slice.json");
            Files.writeString(jsonFile, """
                    {
                        "people": [
                            {"name": "Alice", "scores": [10, 20, 30, 40, 50]}
                        ]
                    }""");

            var nestedField = expressionField("score", "$");
            var iterableField = iterableField("item", "$.scores[1:4]", Set.of(nestedField));
            var topField = expressionField("name", "$.name");

            var view = createJsonViewWithIterableFields(
                    jsonFile.toString(), "$.people[*]", Set.of(topField, iterableField));
            var evaluator = new DuckDbLogicalViewEvaluator(connection);
            var context = EvaluationContext.defaults();

            StepVerifier.create(
                            evaluator.evaluate(view, source -> null, context).collectList())
                    .assertNext(iterations -> {
                        // [1:4] selects indices 1,2,3 -> scores 20,30,40
                        assertThat(iterations).hasSize(3);

                        var scores = iterations.stream()
                                .map(it -> it.getValue("item.score"))
                                .toList();
                        assertThat(scores)
                                .containsExactlyInAnyOrder(Optional.of("20"), Optional.of("30"), Optional.of("40"));

                        // Ordinals should be 0-based within the sliced result
                        var ordinals = iterations.stream()
                                .map(it -> it.getValue("item.#"))
                                .toList();
                        assertThat(ordinals)
                                .containsExactlyInAnyOrder(Optional.of(0L), Optional.of(1L), Optional.of(2L));
                    })
                    .verifyComplete();
        }

        @Test
        void evaluate_iterableFieldWithSliceStartOnly_selectsFromStartToEnd() throws IOException {
            var jsonFile = tempDir.resolve("slice_start.json");
            Files.writeString(jsonFile, """
                    {
                        "people": [
                            {"name": "Bob", "tags": ["x", "y", "z"]}
                        ]
                    }""");

            var nestedField = expressionField("val", "$");
            var iterableField = iterableField("item", "$.tags[2:]", Set.of(nestedField));
            var topField = expressionField("name", "$.name");

            var view = createJsonViewWithIterableFields(
                    jsonFile.toString(), "$.people[*]", Set.of(topField, iterableField));
            var evaluator = new DuckDbLogicalViewEvaluator(connection);
            var context = EvaluationContext.defaults();

            StepVerifier.create(
                            evaluator.evaluate(view, source -> null, context).collectList())
                    .assertNext(iterations -> {
                        // [2:] selects from index 2 to end -> "z"
                        assertThat(iterations).hasSize(1);
                        assertThat(iterations.get(0).getValue("item.val")).isEqualTo(Optional.of("z"));
                        assertThat(iterations.get(0).getValue("item.#")).isEqualTo(Optional.of(0L));
                    })
                    .verifyComplete();
        }

        @Test
        void evaluate_iterableFieldWithSliceEndOnly_selectsFromBeginningToEnd() throws IOException {
            var jsonFile = tempDir.resolve("slice_end.json");
            Files.writeString(jsonFile, """
                    {
                        "people": [
                            {"name": "Carol", "items": ["a", "b", "c", "d"]}
                        ]
                    }""");

            var nestedField = expressionField("val", "$");
            var iterableField = iterableField("item", "$.items[:2]", Set.of(nestedField));
            var topField = expressionField("name", "$.name");

            var view = createJsonViewWithIterableFields(
                    jsonFile.toString(), "$.people[*]", Set.of(topField, iterableField));
            var evaluator = new DuckDbLogicalViewEvaluator(connection);
            var context = EvaluationContext.defaults();

            StepVerifier.create(
                            evaluator.evaluate(view, source -> null, context).collectList())
                    .assertNext(iterations -> {
                        // [:2] selects indices 0,1 -> "a","b"
                        assertThat(iterations).hasSize(2);

                        var vals = iterations.stream()
                                .map(it -> it.getValue("item.val"))
                                .toList();
                        assertThat(vals).containsExactlyInAnyOrder(Optional.of("a"), Optional.of("b"));
                    })
                    .verifyComplete();
        }

        @Test
        void evaluate_iterableFieldWithSliceStep_selectsEveryNthElement() throws IOException {
            var jsonFile = tempDir.resolve("slice_step.json");
            Files.writeString(jsonFile, """
                    {
                        "people": [
                            {"name": "Dan", "values": ["a", "b", "c", "d", "e", "f"]}
                        ]
                    }""");

            var nestedField = expressionField("val", "$");
            var iterableField = iterableField("item", "$.values[::2]", Set.of(nestedField));
            var topField = expressionField("name", "$.name");

            var view = createJsonViewWithIterableFields(
                    jsonFile.toString(), "$.people[*]", Set.of(topField, iterableField));
            var evaluator = new DuckDbLogicalViewEvaluator(connection);
            var context = EvaluationContext.defaults();

            StepVerifier.create(
                            evaluator.evaluate(view, source -> null, context).collectList())
                    .assertNext(iterations -> {
                        // [::2] selects indices 0,2,4 -> "a","c","e"
                        assertThat(iterations).hasSize(3);

                        var vals = iterations.stream()
                                .map(it -> it.getValue("item.val"))
                                .toList();
                        assertThat(vals)
                                .containsExactlyInAnyOrder(Optional.of("a"), Optional.of("c"), Optional.of("e"));

                        // Ordinals should be 0-based within the step result
                        var ordinals = iterations.stream()
                                .map(it -> it.getValue("item.#"))
                                .toList();
                        assertThat(ordinals)
                                .containsExactlyInAnyOrder(Optional.of(0L), Optional.of(1L), Optional.of(2L));
                    })
                    .verifyComplete();
        }

        @Test
        void evaluate_iterableFieldWithSliceBoundsAndStep_selectsCorrectElements() throws IOException {
            var jsonFile = tempDir.resolve("slice_bounds_step.json");
            Files.writeString(jsonFile, """
                    {
                        "people": [
                            {"name": "Eve", "values": [10, 20, 30, 40, 50, 60, 70, 80, 90, 100]}
                        ]
                    }""");

            var nestedField = expressionField("val", "$");
            var iterableField = iterableField("item", "$.values[1:8:3]", Set.of(nestedField));
            var topField = expressionField("name", "$.name");

            var view = createJsonViewWithIterableFields(
                    jsonFile.toString(), "$.people[*]", Set.of(topField, iterableField));
            var evaluator = new DuckDbLogicalViewEvaluator(connection);
            var context = EvaluationContext.defaults();

            StepVerifier.create(
                            evaluator.evaluate(view, source -> null, context).collectList())
                    .assertNext(iterations -> {
                        // [1:8:3] selects indices 1,4,7 -> 20,50,80
                        assertThat(iterations).hasSize(3);

                        var vals = iterations.stream()
                                .map(it -> it.getValue("item.val"))
                                .toList();
                        assertThat(vals)
                                .containsExactlyInAnyOrder(Optional.of("20"), Optional.of("50"), Optional.of("80"));
                    })
                    .verifyComplete();
        }

        @Test
        void evaluate_iterableFieldWithNegativeStartSlice_selectsFromEnd() throws IOException {
            var jsonFile = tempDir.resolve("neg_start_slice.json");
            Files.writeString(jsonFile, """
                    {
                        "people": [
                            {"name": "Alice", "items": ["a", "b", "c", "d"]}
                        ]
                    }""");

            var nestedField = expressionField("val", "$");
            var iterableField = iterableField("item", "$.items[-2:]", Set.of(nestedField));
            var topField = expressionField("name", "$.name");

            var view = createJsonViewWithIterableFields(
                    jsonFile.toString(), "$.people[*]", Set.of(topField, iterableField));
            var evaluator = new DuckDbLogicalViewEvaluator(connection);
            var context = EvaluationContext.defaults();

            StepVerifier.create(
                            evaluator.evaluate(view, source -> null, context).collectList())
                    .assertNext(iterations -> {
                        // [-2:] selects last 2 elements -> "c","d"
                        assertThat(iterations).hasSize(2);

                        var vals = iterations.stream()
                                .map(it -> it.getValue("item.val"))
                                .toList();
                        assertThat(vals).containsExactlyInAnyOrder(Optional.of("c"), Optional.of("d"));

                        var ordinals = iterations.stream()
                                .map(it -> it.getValue("item.#"))
                                .toList();
                        assertThat(ordinals).containsExactlyInAnyOrder(Optional.of(0L), Optional.of(1L));
                    })
                    .verifyComplete();
        }

        @Test
        void evaluate_iterableFieldWithNegativeEndSlice_selectsUpToEnd() throws IOException {
            var jsonFile = tempDir.resolve("neg_end_slice.json");
            Files.writeString(jsonFile, """
                    {
                        "people": [
                            {"name": "Bob", "items": ["a", "b", "c", "d"]}
                        ]
                    }""");

            var nestedField = expressionField("val", "$");
            var iterableField = iterableField("item", "$.items[:-1]", Set.of(nestedField));
            var topField = expressionField("name", "$.name");

            var view = createJsonViewWithIterableFields(
                    jsonFile.toString(), "$.people[*]", Set.of(topField, iterableField));
            var evaluator = new DuckDbLogicalViewEvaluator(connection);
            var context = EvaluationContext.defaults();

            StepVerifier.create(
                            evaluator.evaluate(view, source -> null, context).collectList())
                    .assertNext(iterations -> {
                        // [:-1] selects all but last -> "a","b","c"
                        assertThat(iterations).hasSize(3);

                        var vals = iterations.stream()
                                .map(it -> it.getValue("item.val"))
                                .toList();
                        assertThat(vals)
                                .containsExactlyInAnyOrder(Optional.of("a"), Optional.of("b"), Optional.of("c"));

                        var ordinals = iterations.stream()
                                .map(it -> it.getValue("item.#"))
                                .toList();
                        assertThat(ordinals)
                                .containsExactlyInAnyOrder(Optional.of(0L), Optional.of(1L), Optional.of(2L));
                    })
                    .verifyComplete();
        }
    }

    // --- Union selector tests ---

    @Nested
    class UnionSelectorEvaluation {

        @Test
        void evaluate_iterableFieldWithIndexUnion_selectsSpecificIndices() throws IOException {
            var jsonFile = tempDir.resolve("index_union.json");
            Files.writeString(jsonFile, """
                    {
                        "people": [
                            {"name": "Alice", "scores": [10, 20, 30, 40, 50]}
                        ]
                    }""");

            var nestedField = expressionField("score", "$");
            var iterableField = iterableField("item", "$.scores[0,2,4]", Set.of(nestedField));
            var topField = expressionField("name", "$.name");

            var view = createJsonViewWithIterableFields(
                    jsonFile.toString(), "$.people[*]", Set.of(topField, iterableField));
            var evaluator = new DuckDbLogicalViewEvaluator(connection);
            var context = EvaluationContext.defaults();

            StepVerifier.create(
                            evaluator.evaluate(view, source -> null, context).collectList())
                    .assertNext(iterations -> {
                        // [0,2,4] selects indices 0, 2, 4 -> scores 10, 30, 50
                        assertThat(iterations).hasSize(3);

                        var scores = iterations.stream()
                                .map(it -> it.getValue("item.score"))
                                .toList();
                        assertThat(scores)
                                .containsExactlyInAnyOrder(Optional.of("10"), Optional.of("30"), Optional.of("50"));

                        // Ordinals should be 0-based within the selected result
                        var ordinals = iterations.stream()
                                .map(it -> it.getValue("item.#"))
                                .toList();
                        assertThat(ordinals)
                                .containsExactlyInAnyOrder(Optional.of(0L), Optional.of(1L), Optional.of(2L));
                    })
                    .verifyComplete();
        }

        @Test
        void evaluate_iterableFieldWithNameUnion_selectsSpecificKeys() throws IOException {
            var jsonFile = tempDir.resolve("name_union.json");
            Files.writeString(jsonFile, """
                    {
                        "people": [
                            {"name": "Alice", "details": {"age": 30, "city": "Amsterdam", "role": "dev"}}
                        ]
                    }""");

            var nestedField = expressionField("val", "$");
            var iterableField = iterableField("item", "$.details['age','city']", Set.of(nestedField));
            var topField = expressionField("name", "$.name");

            var view = createJsonViewWithIterableFields(
                    jsonFile.toString(), "$.people[*]", Set.of(topField, iterableField));
            var evaluator = new DuckDbLogicalViewEvaluator(connection);
            var context = EvaluationContext.defaults();

            StepVerifier.create(
                            evaluator.evaluate(view, source -> null, context).collectList())
                    .assertNext(iterations -> {
                        // ['age','city'] selects 2 keys -> values 30, "Amsterdam"
                        assertThat(iterations).hasSize(2);

                        var vals = iterations.stream()
                                .map(it -> it.getValue("item.val"))
                                .toList();
                        assertThat(vals).containsExactlyInAnyOrder(Optional.of("30"), Optional.of("Amsterdam"));

                        // Ordinals should be 0-based
                        var ordinals = iterations.stream()
                                .map(it -> it.getValue("item.#"))
                                .toList();
                        assertThat(ordinals).containsExactlyInAnyOrder(Optional.of(0L), Optional.of(1L));
                    })
                    .verifyComplete();
        }
    }

    // --- Child wildcard tests ---

    @Nested
    class ChildWildcardEvaluation {

        @Test
        void evaluate_iterableFieldWithChildWildcard_selectsAllObjectValues() throws IOException {
            var jsonFile = tempDir.resolve("wildcard.json");
            Files.writeString(jsonFile, """
                    {
                        "people": [
                            {"name": "Alice", "details": {"age": 30, "city": "NYC", "active": true}}
                        ]
                    }""");

            var nestedField = expressionField("val", "$");
            var iterableField = iterableField("item", "$.details.*", Set.of(nestedField));
            var topField = expressionField("name", "$.name");

            var view = createJsonViewWithIterableFields(
                    jsonFile.toString(), "$.people[*]", Set.of(topField, iterableField));
            var evaluator = new DuckDbLogicalViewEvaluator(connection);
            var context = EvaluationContext.defaults();

            StepVerifier.create(
                            evaluator.evaluate(view, source -> null, context).collectList())
                    .assertNext(iterations -> {
                        // $.details.* selects all 3 object values
                        assertThat(iterations).hasSize(3);

                        var vals = iterations.stream()
                                .map(it -> it.getValue("item.val"))
                                .toList();
                        assertThat(vals)
                                .containsExactlyInAnyOrder(Optional.of("30"), Optional.of("NYC"), Optional.of("true"));

                        var ordinals = iterations.stream()
                                .map(it -> it.getValue("item.#"))
                                .toList();
                        assertThat(ordinals)
                                .containsExactlyInAnyOrder(Optional.of(0L), Optional.of(1L), Optional.of(2L));
                    })
                    .verifyComplete();
        }
    }

    // --- Recursive descent tests ---

    @Nested
    class RecursiveDescentEvaluation {

        @Test
        void evaluate_iterableFieldWithDeepScan_selectsAllMatchingNodes() throws IOException {
            var jsonFile = tempDir.resolve("recursive.json");
            Files.writeString(jsonFile, """
                    {
                        "people": [
                            {"name": "Alice", "address": {"city": "NYC", "office": {"city": "Boston"}}}
                        ]
                    }""");

            var nestedField = expressionField("val", "$");
            var iterableField = iterableField("item", "$..city", Set.of(nestedField));
            var topField = expressionField("name", "$.name");

            var view = createJsonViewWithIterableFields(
                    jsonFile.toString(), "$.people[*]", Set.of(topField, iterableField));
            var evaluator = new DuckDbLogicalViewEvaluator(connection);
            var context = EvaluationContext.defaults();

            StepVerifier.create(
                            evaluator.evaluate(view, source -> null, context).collectList())
                    .assertNext(iterations -> {
                        // $..city selects "NYC" (at $.address.city) and "Boston" (at $.address.office.city)
                        assertThat(iterations).hasSize(2);

                        var vals = iterations.stream()
                                .map(it -> it.getValue("item.val"))
                                .toList();
                        assertThat(vals).containsExactlyInAnyOrder(Optional.of("NYC"), Optional.of("Boston"));

                        var ordinals = iterations.stream()
                                .map(it -> it.getValue("item.#"))
                                .toList();
                        assertThat(ordinals).containsExactlyInAnyOrder(Optional.of(0L), Optional.of(1L));
                    })
                    .verifyComplete();
        }
    }

    // --- SQL source type inference tests ---

    @Nested
    class SqlSourceTypeInference {

        @Test
        void evaluate_sqlSourceWithIntegerColumn_producesIntegerNaturalDatatype() throws SQLException {
            try (var stmt = connection.createStatement()) {
                stmt.execute("CREATE OR REPLACE TABLE test_int AS SELECT 42 AS value");
            }

            var view = createSqlView("SELECT value FROM test_int", Set.of(expressionField("value", "value")));
            var evaluator = new DuckDbLogicalViewEvaluator(connection);
            var context = EvaluationContext.defaults();

            StepVerifier.create(evaluator.evaluate(view, source -> null, context))
                    .assertNext(iteration -> {
                        assertThat(iteration.getValue("value")).isEqualTo(Optional.of(42));
                        assertThat(iteration.getNaturalDatatype("value")).isEqualTo(Optional.of(XSD.INTEGER));
                    })
                    .verifyComplete();
        }

        @Test
        void evaluate_sqlSourceWithBooleanColumn_producesBooleanNaturalDatatype() throws SQLException {
            try (var stmt = connection.createStatement()) {
                stmt.execute("CREATE OR REPLACE TABLE test_bool AS SELECT true AS flag");
            }

            var view = createSqlView("SELECT flag FROM test_bool", Set.of(expressionField("flag", "flag")));
            var evaluator = new DuckDbLogicalViewEvaluator(connection);
            var context = EvaluationContext.defaults();

            StepVerifier.create(evaluator.evaluate(view, source -> null, context))
                    .assertNext(iteration ->
                            assertThat(iteration.getNaturalDatatype("flag")).isEqualTo(Optional.of(XSD.BOOLEAN)))
                    .verifyComplete();
        }

        @Test
        void evaluate_sqlSourceWithDateColumn_producesDateNaturalDatatype() throws SQLException {
            try (var stmt = connection.createStatement()) {
                stmt.execute("CREATE OR REPLACE TABLE test_date AS SELECT DATE '2023-06-15' AS d");
            }

            var view = createSqlView("SELECT d FROM test_date", Set.of(expressionField("d", "d")));
            var evaluator = new DuckDbLogicalViewEvaluator(connection);
            var context = EvaluationContext.defaults();

            StepVerifier.create(evaluator.evaluate(view, source -> null, context))
                    .assertNext(iteration ->
                            assertThat(iteration.getNaturalDatatype("d")).isEqualTo(Optional.of(XSD.DATE)))
                    .verifyComplete();
        }

        @Test
        void evaluate_sqlSourceWithTimestampColumn_producesDateTimeNaturalDatatype() throws SQLException {
            try (var stmt = connection.createStatement()) {
                stmt.execute("CREATE OR REPLACE TABLE test_ts AS SELECT TIMESTAMP '2009-10-10 12:12:22' AS ts");
            }

            var view = createSqlView("SELECT ts FROM test_ts", Set.of(expressionField("ts", "ts")));
            var evaluator = new DuckDbLogicalViewEvaluator(connection);
            var context = EvaluationContext.defaults();

            StepVerifier.create(evaluator.evaluate(view, source -> null, context))
                    .assertNext(iteration ->
                            assertThat(iteration.getNaturalDatatype("ts")).isEqualTo(Optional.of(XSD.DATETIME)))
                    .verifyComplete();
        }

        @Test
        void evaluate_sqlSourceWithDecimalColumn_producesDecimalNaturalDatatype() throws SQLException {
            try (var stmt = connection.createStatement()) {
                stmt.execute("CREATE OR REPLACE TABLE test_dec AS SELECT CAST(3.14 AS DECIMAL(10,2)) AS amount");
            }

            var view = createSqlView("SELECT amount FROM test_dec", Set.of(expressionField("amount", "amount")));
            var evaluator = new DuckDbLogicalViewEvaluator(connection);
            var context = EvaluationContext.defaults();

            StepVerifier.create(evaluator.evaluate(view, source -> null, context))
                    .assertNext(iteration ->
                            assertThat(iteration.getNaturalDatatype("amount")).isEqualTo(Optional.of(XSD.DECIMAL)))
                    .verifyComplete();
        }

        @Test
        void evaluate_sqlSourceWithDoubleColumn_producesDoubleNaturalDatatype() throws SQLException {
            try (var stmt = connection.createStatement()) {
                stmt.execute("CREATE OR REPLACE TABLE test_dbl AS SELECT CAST(2.718 AS DOUBLE) AS ratio");
            }

            var view = createSqlView("SELECT ratio FROM test_dbl", Set.of(expressionField("ratio", "ratio")));
            var evaluator = new DuckDbLogicalViewEvaluator(connection);
            var context = EvaluationContext.defaults();

            StepVerifier.create(evaluator.evaluate(view, source -> null, context))
                    .assertNext(iteration ->
                            assertThat(iteration.getNaturalDatatype("ratio")).isEqualTo(Optional.of(XSD.DOUBLE)))
                    .verifyComplete();
        }

        @Test
        void evaluate_sqlSourceWithVarcharColumn_producesNoNaturalDatatype() throws SQLException {
            try (var stmt = connection.createStatement()) {
                stmt.execute("CREATE OR REPLACE TABLE test_vc AS SELECT 'hello' AS name");
            }

            var view = createSqlView("SELECT name FROM test_vc", Set.of(expressionField("name", "name")));
            var evaluator = new DuckDbLogicalViewEvaluator(connection);
            var context = EvaluationContext.defaults();

            StepVerifier.create(evaluator.evaluate(view, source -> null, context))
                    .assertNext(iteration ->
                            assertThat(iteration.getNaturalDatatype("name")).isEmpty())
                    .verifyComplete();
        }

        @Test
        void evaluate_sqlSourceWithTimeColumn_producesTimeNaturalDatatype() throws SQLException {
            try (var stmt = connection.createStatement()) {
                stmt.execute("CREATE OR REPLACE TABLE test_time AS SELECT TIME '14:30:00' AS t");
            }

            var view = createSqlView("SELECT t FROM test_time", Set.of(expressionField("t", "t")));
            var evaluator = new DuckDbLogicalViewEvaluator(connection);
            var context = EvaluationContext.defaults();

            StepVerifier.create(evaluator.evaluate(view, source -> null, context))
                    .assertNext(iteration ->
                            assertThat(iteration.getNaturalDatatype("t")).isEqualTo(Optional.of(XSD.TIME)))
                    .verifyComplete();
        }

        @Test
        void evaluate_sqlSourceWithFloatColumn_producesDoubleNaturalDatatype() throws SQLException {
            try (var stmt = connection.createStatement()) {
                stmt.execute("CREATE OR REPLACE TABLE test_flt AS SELECT CAST(3.14 AS FLOAT) AS val");
            }

            var view = createSqlView("SELECT val FROM test_flt", Set.of(expressionField("val", "val")));
            var evaluator = new DuckDbLogicalViewEvaluator(connection);
            var context = EvaluationContext.defaults();

            StepVerifier.create(evaluator.evaluate(view, source -> null, context))
                    .assertNext(iteration ->
                            assertThat(iteration.getNaturalDatatype("val")).isEqualTo(Optional.of(XSD.DOUBLE)))
                    .verifyComplete();
        }

        @Test
        void evaluate_sqlSourceWithTimestampTzColumn_producesDateTimeNaturalDatatype() throws SQLException {
            try (var stmt = connection.createStatement()) {
                stmt.execute("CREATE OR REPLACE TABLE test_tstz AS SELECT TIMESTAMPTZ '2023-01-01 12:00:00+00' AS ts");
            }

            var view = createSqlView("SELECT ts FROM test_tstz", Set.of(expressionField("ts", "ts")));
            var evaluator = new DuckDbLogicalViewEvaluator(connection);
            var context = EvaluationContext.defaults();

            StepVerifier.create(evaluator.evaluate(view, source -> null, context))
                    .assertNext(iteration ->
                            assertThat(iteration.getNaturalDatatype("ts")).isEqualTo(Optional.of(XSD.DATETIME)))
                    .verifyComplete();
        }

        @Test
        void evaluate_sqlSourceWithMixedColumns_producesCorrectDatatypes() throws SQLException {
            try (var stmt = connection.createStatement()) {
                stmt.execute("CREATE OR REPLACE TABLE test_mixed ("
                        + "id INTEGER, name VARCHAR, active BOOLEAN, score DOUBLE, created DATE)");
                stmt.execute("INSERT INTO test_mixed VALUES (1, 'Alice', true, 95.5, DATE '2024-01-15')");
            }

            var view = createSqlView(
                    "SELECT id, name, active, score, created FROM test_mixed",
                    Set.of(
                            expressionField("id", "id"),
                            expressionField("name", "name"),
                            expressionField("active", "active"),
                            expressionField("score", "score"),
                            expressionField("created", "created")));
            var evaluator = new DuckDbLogicalViewEvaluator(connection);
            var context = EvaluationContext.defaults();

            StepVerifier.create(evaluator.evaluate(view, source -> null, context))
                    .assertNext(iteration -> {
                        assertThat(iteration.getNaturalDatatype("id")).isEqualTo(Optional.of(XSD.INTEGER));
                        assertThat(iteration.getNaturalDatatype("name")).isEmpty();
                        assertThat(iteration.getNaturalDatatype("active")).isEqualTo(Optional.of(XSD.BOOLEAN));
                        assertThat(iteration.getNaturalDatatype("score")).isEqualTo(Optional.of(XSD.DOUBLE));
                        assertThat(iteration.getNaturalDatatype("created")).isEqualTo(Optional.of(XSD.DATE));
                        // Index always has xsd:integer
                        assertThat(iteration.getNaturalDatatype("#")).isEqualTo(Optional.of(XSD.INTEGER));
                    })
                    .verifyComplete();
        }

        @Test
        void evaluate_sqlSource_arrowValueTypesMatchExpected() throws SQLException {
            try (var stmt = connection.createStatement()) {
                stmt.execute("CREATE OR REPLACE TABLE type_parity AS SELECT "
                        + "42 AS int_val, "
                        + "true AS bool_val, "
                        + "3.14 AS double_val, "
                        + "DATE '2023-06-15' AS date_val, "
                        + "'hello' AS str_val");
            }

            var view = createSqlView(
                    "SELECT * FROM type_parity",
                    Set.of(
                            expressionField("int_val", "int_val"),
                            expressionField("bool_val", "bool_val"),
                            expressionField("double_val", "double_val"),
                            expressionField("date_val", "date_val"),
                            expressionField("str_val", "str_val")));
            var evaluator = new DuckDbLogicalViewEvaluator(connection);
            var context = EvaluationContext.defaults();

            StepVerifier.create(evaluator.evaluate(view, source -> null, context))
                    .assertNext(iteration -> {
                        // Verify value types, not just natural datatypes
                        assertThat(iteration.getValue("int_val").orElseThrow()).hasToString("42");
                        assertThat(iteration.getValue("bool_val").orElseThrow()).hasToString("true");
                        assertThat(iteration.getValue("str_val").orElseThrow()).isEqualTo("hello");
                        // date and double are present and non-null
                        assertThat(iteration.getValue("date_val")).isPresent();
                        assertThat(iteration.getValue("double_val")).isPresent();
                    })
                    .verifyComplete();
        }

        @Test
        void evaluate_sqlSource_stringValueIsJavaString() throws SQLException {
            // Verifies that Arrow's Text type is normalized to java.lang.String
            try (var stmt = connection.createStatement()) {
                stmt.execute("CREATE OR REPLACE TABLE str_type_test AS SELECT 'hello' AS val");
            }

            var view = createSqlView("SELECT * FROM str_type_test", Set.of(expressionField("val", "val")));
            var evaluator = new DuckDbLogicalViewEvaluator(connection);
            var context = EvaluationContext.defaults();

            StepVerifier.create(evaluator.evaluate(view, source -> null, context))
                    .assertNext(iteration -> {
                        var val = iteration.getValue("val").orElseThrow();
                        // Arrow VarCharVector returns Text; must be normalized to String
                        assertThat(val).isInstanceOf(String.class);
                        assertThat(val).isEqualTo("hello");
                    })
                    .verifyComplete();
        }
    }

    // --- Source table cache integration tests ---

    @Nested
    class SourceTableCacheIntegration {

        @Test
        void evaluate_withCache_producesCorrectResults() throws IOException {
            var jsonFile = tempDir.resolve("cache_test.json");
            Files.writeString(jsonFile, """
                    [
                        {"name": "Alice"},
                        {"name": "Bob"}
                    ]""");

            var cache = new DuckDbSourceTableCache(connection);
            var view = createJsonView(jsonFile.toString(), null, Set.of(expressionField("name", "name")));
            var evaluator = new DuckDbLogicalViewEvaluator(connection, false, cache, null);
            var context = EvaluationContext.defaults();

            StepVerifier.create(
                            evaluator.evaluate(view, source -> null, context).collectList())
                    .assertNext(iterations -> {
                        assertThat(iterations).hasSize(2);
                        assertThat(iterations.get(0).getValue("name")).isEqualTo(Optional.of("Alice"));
                    })
                    .verifyComplete();

            assertThat(cache.size()).isEqualTo(1);
            cache.clear(connection);
        }

        @Test
        void evaluate_withCache_secondCallReusesCachedTable() throws IOException {
            var jsonFile = tempDir.resolve("cache_reuse.json");
            Files.writeString(jsonFile, """
                    [{"id": 1}, {"id": 2}]""");

            var cache = new DuckDbSourceTableCache(connection);
            var view = createJsonView(jsonFile.toString(), null, Set.of(expressionField("id", "id")));
            var evaluator = new DuckDbLogicalViewEvaluator(connection, false, cache, null);
            var context = EvaluationContext.defaults();

            // First evaluation creates the temp table
            var first = evaluator
                    .evaluate(view, source -> null, context)
                    .collectList()
                    .block();
            assertThat(cache.size()).isEqualTo(1);

            // Second evaluation reuses the same temp table
            var second = evaluator
                    .evaluate(view, source -> null, context)
                    .collectList()
                    .block();
            assertThat(cache.size()).isEqualTo(1);

            assertThat(first).hasSize(2);
            assertThat(second).hasSize(2);
            cache.clear(connection);
        }
    }

    // --- Helper methods ---

    /**
     * Creates a {@link LogicalSource} mock with a lenient stub on
     * {@link LogicalSource#resolveIteratorAsString()} that mirrors the production default-method
     * semantics. Mockito does not execute default interface methods on mocks, so the stub
     * reproduces the lookup chain: declared iterator first, then the formulation's default
     * (derived from its IRI for {@code rml:JSONPath} → {@code "$"} and {@code rml:XPath} →
     * {@code "/"} since mock formulations don't execute their own default methods either).
     * Tests can override either layer with explicit stubs.
     */
    private static LogicalSource newLogicalSourceMock() {
        var logicalSource = mock(LogicalSource.class);
        lenient().when(logicalSource.resolveIteratorAsString()).thenAnswer(invocation -> {
            var declared = logicalSource.getIterator();
            if (declared != null && !declared.isBlank()) {
                return Optional.of(declared);
            }
            var formulation = logicalSource.getReferenceFormulation();
            if (formulation == null) {
                return Optional.empty();
            }
            var iri = formulation.getAsResource();
            if (Rdf.Rml.JsonPath.equals(iri) || Rdf.Ql.JsonPath.equals(iri)) {
                return Optional.of("$");
            }
            if (Rdf.Rml.XPath.equals(iri) || Rdf.Ql.XPath.equals(iri)) {
                return Optional.of("/");
            }
            return Optional.empty();
        });
        return logicalSource;
    }

    private static ExpressionField expressionField(String fieldName, String reference) {
        var field = mock(ExpressionField.class);
        lenient().when(field.getFieldName()).thenReturn(fieldName);
        lenient().when(field.getReference()).thenReturn(reference);
        return field;
    }

    @SuppressWarnings("unchecked")
    private static IterableField iterableField(String fieldName, String iterator, Set<ExpressionField> nestedFields) {
        var field = mock(IterableField.class);
        lenient().when(field.getFieldName()).thenReturn(fieldName);
        lenient().when(field.getIterator()).thenReturn(iterator);
        lenient().when(field.getFields()).thenReturn((Set<Field>) (Set<?>) nestedFields);
        return field;
    }

    private static LogicalView createJsonView(String filePath, String iterator, Set<ExpressionField> fields) {
        return createViewWithRefFormulation(Rdf.Ql.JsonPath, filePath, iterator, fields);
    }

    private static LogicalView createJsonViewWithIterableFields(String filePath, String iterator, Set<Field> fields) {
        var fileSource = mock(FileSource.class);
        lenient().when(fileSource.getUrl()).thenReturn(filePath);

        var refFormulation = mock(ReferenceFormulation.class);
        lenient().when(refFormulation.getAsResource()).thenReturn(Rdf.Ql.JsonPath);

        var logicalSource = newLogicalSourceMock();
        lenient().when(logicalSource.getReferenceFormulation()).thenReturn(refFormulation);
        lenient().when(logicalSource.getSource()).thenReturn(fileSource);
        lenient().when(logicalSource.getIterator()).thenReturn(iterator);

        var view = mock(LogicalView.class);
        lenient().when(view.getViewOn()).thenReturn(logicalSource);
        lenient().when(view.getFields()).thenReturn(fields);
        lenient().when(view.getResourceName()).thenReturn("testView");
        lenient().when(view.getStructuralAnnotations()).thenReturn(Set.of());

        return view;
    }

    private static LogicalView createCsvView(String filePath, Set<ExpressionField> fields) {
        return createViewWithRefFormulation(Rdf.Ql.Csv, filePath, null, fields);
    }

    @SuppressWarnings("unchecked")
    private static LogicalView createCsvwView(
            String filePath, CsvwDialect dialect, Set<Object> nullValues, Set<ExpressionField> fields) {
        var csvwTable = mock(CsvwTable.class);
        lenient().when(csvwTable.getUrl()).thenReturn(filePath);
        lenient().when(csvwTable.getDialect()).thenReturn(dialect);
        lenient().when(csvwTable.getCsvwNulls()).thenReturn(nullValues);

        var refFormulation = mock(ReferenceFormulation.class);
        lenient().when(refFormulation.getAsResource()).thenReturn(Rdf.Ql.Csv);

        var logicalSource = newLogicalSourceMock();
        lenient().when(logicalSource.getReferenceFormulation()).thenReturn(refFormulation);
        lenient().when(logicalSource.getSource()).thenReturn(csvwTable);

        var view = mock(LogicalView.class);
        lenient().when(view.getViewOn()).thenReturn(logicalSource);
        lenient().when(view.getFields()).thenReturn((Set<Field>) (Set<?>) fields);
        lenient().when(view.getResourceName()).thenReturn("testView");
        lenient().when(view.getStructuralAnnotations()).thenReturn(Set.of());

        return view;
    }

    @SuppressWarnings("unchecked")
    private static LogicalView createCsvwViewWithoutDialect(String filePath, Set<ExpressionField> fields) {
        var csvwTable = mock(CsvwTable.class);
        lenient().when(csvwTable.getUrl()).thenReturn(filePath);
        lenient().when(csvwTable.getDialect()).thenReturn(null);
        lenient().when(csvwTable.getCsvwNulls()).thenReturn(Set.of());

        var refFormulation = mock(ReferenceFormulation.class);
        lenient().when(refFormulation.getAsResource()).thenReturn(Rdf.Ql.Csv);

        var logicalSource = newLogicalSourceMock();
        lenient().when(logicalSource.getReferenceFormulation()).thenReturn(refFormulation);
        lenient().when(logicalSource.getSource()).thenReturn(csvwTable);

        var view = mock(LogicalView.class);
        lenient().when(view.getViewOn()).thenReturn(logicalSource);
        lenient().when(view.getFields()).thenReturn((Set<Field>) (Set<?>) fields);
        lenient().when(view.getResourceName()).thenReturn("testView");
        lenient().when(view.getStructuralAnnotations()).thenReturn(Set.of());

        return view;
    }

    private static CsvwDialect mockCsvwDialect(
            String delimiter, String quoteChar, String encoding, boolean trim, String commentPrefix) {
        var dialect = mock(CsvwDialect.class);
        lenient().when(dialect.getDelimiter()).thenReturn(delimiter);
        lenient().when(dialect.getQuoteChar()).thenReturn(quoteChar);
        lenient().when(dialect.getEncoding()).thenReturn(encoding);
        lenient().when(dialect.hasHeader()).thenReturn(true);
        lenient().when(dialect.getHeaderRowCount()).thenReturn(1);
        lenient().when(dialect.getCommentPrefix()).thenReturn(commentPrefix);
        lenient().when(dialect.getDoubleQuote()).thenReturn(null);
        lenient().when(dialect.getSkipRows()).thenReturn(0);
        lenient().when(dialect.trim()).thenReturn(trim);
        return dialect;
    }

    @SuppressWarnings("unchecked")
    private static LogicalView createSqlView(String query, Set<ExpressionField> fields) {
        var refFormulation = mock(ReferenceFormulation.class);
        lenient().when(refFormulation.getAsResource()).thenReturn(Rdf.Ql.Rdb);

        var logicalSource = newLogicalSourceMock();
        lenient().when(logicalSource.getReferenceFormulation()).thenReturn(refFormulation);
        lenient().when(logicalSource.getQuery()).thenReturn(query);

        var view = mock(LogicalView.class);
        lenient().when(view.getViewOn()).thenReturn(logicalSource);
        lenient().when(view.getFields()).thenReturn((Set<Field>) (Set<?>) fields);
        lenient().when(view.getResourceName()).thenReturn("testView");
        lenient().when(view.getStructuralAnnotations()).thenReturn(Set.of());

        return view;
    }

    @SuppressWarnings("unchecked")
    private static LogicalView createViewWithRefFormulation(
            org.eclipse.rdf4j.model.Resource refIri, String filePath, String iterator, Set<ExpressionField> fields) {
        var fileSource = mock(FileSource.class);
        lenient().when(fileSource.getUrl()).thenReturn(filePath);

        var refFormulation = mock(ReferenceFormulation.class);
        lenient().when(refFormulation.getAsResource()).thenReturn(refIri);

        var logicalSource = newLogicalSourceMock();
        lenient().when(logicalSource.getReferenceFormulation()).thenReturn(refFormulation);
        lenient().when(logicalSource.getSource()).thenReturn(fileSource);
        lenient().when(logicalSource.getIterator()).thenReturn(iterator);

        var view = mock(LogicalView.class);
        lenient().when(view.getViewOn()).thenReturn(logicalSource);
        lenient().when(view.getFields()).thenReturn((Set<Field>) (Set<?>) fields);
        lenient().when(view.getResourceName()).thenReturn("testView");
        lenient().when(view.getStructuralAnnotations()).thenReturn(Set.of());

        return view;
    }
}
