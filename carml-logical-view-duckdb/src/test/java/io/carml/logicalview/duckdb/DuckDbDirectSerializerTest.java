package io.carml.logicalview.duckdb;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.FileInputStream;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.stream.Stream;
import org.eclipse.rdf4j.model.Model;
import org.eclipse.rdf4j.rio.RDFFormat;
import org.eclipse.rdf4j.rio.Rio;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

class DuckDbDirectSerializerTest {

    private static final String TEST_TABLE_QUERY = "SELECT * FROM test_table";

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

    /**
     * Creates the full column contract. Every value tuple therefore carries its subject and graph term
     * type, which the serializer requires.
     */
    private void createAndPopulateTestTable(String tableName, String... insertStatements) throws SQLException {
        try (var stmt = connection.createStatement()) {
            stmt.execute(
                    "CREATE OR REPLACE TABLE %s (%s VARCHAR, %s VARCHAR, %s VARCHAR, %s VARCHAR, %s VARCHAR, %s VARCHAR, %s VARCHAR, %s VARCHAR, %s VARCHAR)"
                            .formatted(
                                    tableName,
                                    DuckDbDirectSerializer.SUBJECT_COL,
                                    DuckDbDirectSerializer.SUBJECT_TYPE_COL,
                                    DuckDbDirectSerializer.PREDICATE_COL,
                                    DuckDbDirectSerializer.OBJECT_COL,
                                    DuckDbDirectSerializer.OBJECT_TYPE_COL,
                                    DuckDbDirectSerializer.OBJECT_LANG_COL,
                                    DuckDbDirectSerializer.OBJECT_DATATYPE_COL,
                                    DuckDbDirectSerializer.GRAPH_COL,
                                    DuckDbDirectSerializer.GRAPH_TYPE_COL));
            for (var insert : insertStatements) {
                stmt.execute(insert);
            }
        }
    }

    private static Model parseNTriples(Path path) throws IOException {
        try (var in = new FileInputStream(path.toFile())) {
            return Rio.parse(in, RDFFormat.NTRIPLES);
        }
    }

    private static Model parseNQuads(Path path) throws IOException {
        try (var in = new FileInputStream(path.toFile())) {
            return Rio.parse(in, RDFFormat.NQUADS);
        }
    }

    @Nested
    class NTriplesFormat {

        @BeforeEach
        void setUpTable() throws SQLException {
            createAndPopulateTestTable(
                    "nt_test",
                    "INSERT INTO nt_test VALUES ('http://example.org/s1', 'IRI', 'http://www.w3.org/1999/02/22-rdf-syntax-ns#type', 'http://example.org/Person', 'IRI', NULL, NULL, NULL, 'IRI')",
                    "INSERT INTO nt_test VALUES ('http://example.org/s1', 'IRI', 'http://example.org/name', 'Alice', 'LITERAL', NULL, NULL, NULL, 'IRI')",
                    "INSERT INTO nt_test VALUES ('http://example.org/s1', 'IRI', 'http://example.org/label', 'Alice', 'LITERAL', 'en', NULL, NULL, 'IRI')",
                    "INSERT INTO nt_test VALUES ('http://example.org/s1', 'IRI', 'http://example.org/age', '30', 'LITERAL', NULL, 'http://www.w3.org/2001/XMLSchema#integer', NULL, 'IRI')");
        }

        @Test
        void serialize_leavesInsertionOrderPreservationAsItFoundIt() throws SQLException {
            var outputPath = tempDir.resolve("setting_restored.nt");

            DuckDbDirectSerializer.serialize(connection, "SELECT * FROM nt_test", "nt", outputPath);

            try (var statement = connection.createStatement();
                    var resultSet = statement.executeQuery("SELECT current_setting('preserve_insertion_order')")) {
                resultSet.next();
                assertThat(resultSet.getString(1))
                        .as("the COPY borrows the setting for its own statement and must give it back")
                        .isEqualTo("true");
            }
        }

        @Test
        void serialize_leavesInsertionOrderPreservationOffWhereItWasAlreadyOff() throws IOException, SQLException {
            // The on-disk factory turns it off for the whole connection, to hold peak memory down
            // during table creation. Restoring the default rather than what was there would undo that
            // for the rest of the run, including the Java pipeline a failed COPY falls back to.
            try (var ownConnection = DriverManager.getConnection("jdbc:duckdb:");
                    var statement = ownConnection.createStatement()) {
                statement.execute("CREATE TABLE t (subject VARCHAR, subject_type VARCHAR, predicate VARCHAR, "
                        + "object VARCHAR, object_type VARCHAR, object_lang VARCHAR, object_datatype VARCHAR, "
                        + "graph VARCHAR, graph_type VARCHAR)");
                statement.execute("INSERT INTO t VALUES ('http://example.org/s', 'IRI', 'http://example.org/p', "
                        + "'o', 'LITERAL', NULL, NULL, NULL, 'IRI')");
                statement.execute("SET preserve_insertion_order = false");

                DuckDbDirectSerializer.serialize(
                        ownConnection, "SELECT * FROM t", "nt", tempDir.resolve("already_off.nt"));

                try (var check = ownConnection.createStatement();
                        var resultSet = check.executeQuery("SELECT current_setting('preserve_insertion_order')")) {
                    resultSet.next();
                    assertThat(resultSet.getString(1))
                            .as("a setting that was already off must not come back on")
                            .isEqualTo("false");
                }
            }
        }

        @Test
        void serialize_iriObject_wrapsInAngleBrackets() throws IOException {
            var outputPath = tempDir.resolve("iri_test.nt");

            var count = DuckDbDirectSerializer.serialize(
                    connection, "SELECT * FROM nt_test WHERE object_type = 'IRI'", "nt", outputPath);

            assertThat(count).isEqualTo(1L);
            var lines = Files.readAllLines(outputPath);
            assertThat(lines).hasSize(1);
            assertThat(lines.get(0))
                    .isEqualTo(
                            "<http://example.org/s1> <http://www.w3.org/1999/02/22-rdf-syntax-ns#type> <http://example.org/Person> .");
        }

        static Stream<Arguments> literalVariants() {
            return Stream.of(
                    Arguments.of(
                            "plainLiteral",
                            "SELECT * FROM nt_test WHERE object = 'Alice' AND object_lang IS NULL AND object_datatype IS NULL",
                            "<http://example.org/s1> <http://example.org/name> \"Alice\" ."),
                    Arguments.of(
                            "langTaggedLiteral",
                            "SELECT * FROM nt_test WHERE object_lang IS NOT NULL",
                            "<http://example.org/s1> <http://example.org/label> \"Alice\"@en ."),
                    Arguments.of(
                            "typedLiteral",
                            "SELECT * FROM nt_test WHERE object_datatype IS NOT NULL",
                            "<http://example.org/s1> <http://example.org/age> \"30\"^^<http://www.w3.org/2001/XMLSchema#integer> ."));
        }

        @ParameterizedTest(name = "{0}")
        @MethodSource("literalVariants")
        void serialize_literalVariant_producesExpectedOutput(String name, String query, String expectedLine)
                throws IOException {
            var outputPath = tempDir.resolve("literal_%s.nt".formatted(name));

            var count = DuckDbDirectSerializer.serialize(connection, query, "nt", outputPath);

            assertThat(count).isEqualTo(1L);
            var lines = Files.readAllLines(outputPath);
            assertThat(lines.get(0)).isEqualTo(expectedLine);
        }

        @Test
        void serialize_allTypes_producesCorrectLineCount() throws IOException {
            var outputPath = tempDir.resolve("all_types_test.nt");

            var count = DuckDbDirectSerializer.serialize(connection, "SELECT * FROM nt_test", "nt", outputPath);

            assertThat(count).isEqualTo(4L);
            var lines = Files.readAllLines(outputPath);
            assertThat(lines).hasSize(4);
        }

        @Test
        void serialize_allTypes_parseableByRdf4j() throws IOException {
            var outputPath = tempDir.resolve("all_types_rdf4j.nt");

            DuckDbDirectSerializer.serialize(connection, "SELECT * FROM nt_test", "nt", outputPath);

            var model = parseNTriples(outputPath);
            assertThat(model).hasSize(4);
        }
    }

    @Nested
    class NQuadsFormat {

        @BeforeEach
        void setUpTable() throws SQLException {
            createAndPopulateTestTable(
                    "nq_test",
                    "INSERT INTO nq_test VALUES ('http://example.org/s1', 'IRI', 'http://www.w3.org/1999/02/22-rdf-syntax-ns#type', 'http://example.org/Person', 'IRI', NULL, NULL, 'http://example.org/graph1', 'IRI')",
                    "INSERT INTO nq_test VALUES ('http://example.org/s1', 'IRI', 'http://example.org/name', 'Alice', 'LITERAL', NULL, NULL, 'http://example.org/graph1', 'IRI')",
                    "INSERT INTO nq_test VALUES ('http://example.org/s1', 'IRI', 'http://example.org/label', 'Bob', 'LITERAL', NULL, NULL, NULL, 'IRI')");
        }

        @Test
        void serialize_withGraph_includesGraphIri() throws IOException {
            var outputPath = tempDir.resolve("nq_graph_test.nq");

            var count = DuckDbDirectSerializer.serialize(
                    connection,
                    "SELECT * FROM nq_test WHERE graph IS NOT NULL AND object_type = 'IRI'",
                    "nq",
                    outputPath);

            assertThat(count).isEqualTo(1L);
            var lines = Files.readAllLines(outputPath);
            assertThat(lines.get(0))
                    .isEqualTo(
                            "<http://example.org/s1> <http://www.w3.org/1999/02/22-rdf-syntax-ns#type> <http://example.org/Person> <http://example.org/graph1> .");
        }

        @Test
        void serialize_withNullGraph_omitsGraphField() throws IOException {
            var outputPath = tempDir.resolve("nq_null_graph_test.nq");

            var count = DuckDbDirectSerializer.serialize(
                    connection, "SELECT * FROM nq_test WHERE graph IS NULL", "nq", outputPath);

            assertThat(count).isEqualTo(1L);
            var lines = Files.readAllLines(outputPath);
            // When graph is NULL in N-Quads, line looks like N-Triple (no graph field)
            assertThat(lines.get(0)).isEqualTo("<http://example.org/s1> <http://example.org/label> \"Bob\" .");
        }

        @Test
        void serialize_mixedGraphAndNoGraph_producesCorrectOutput() throws IOException {
            var outputPath = tempDir.resolve("nq_mixed_test.nq");

            var count = DuckDbDirectSerializer.serialize(connection, "SELECT * FROM nq_test", "nq", outputPath);

            assertThat(count).isEqualTo(3L);
            var lines = Files.readAllLines(outputPath);
            assertThat(lines).hasSize(3);
        }

        @Test
        void serialize_allQuads_parseableByRdf4j() throws IOException {
            var outputPath = tempDir.resolve("nq_rdf4j.nq");

            DuckDbDirectSerializer.serialize(connection, "SELECT * FROM nq_test", "nq", outputPath);

            var model = parseNQuads(outputPath);
            assertThat(model).hasSize(3);
        }
    }

    @Nested
    class BlankNodes {

        @BeforeEach
        void setUpTable() throws SQLException {
            createAndPopulateTestTable(
                    "bnode_test",
                    "INSERT INTO bnode_test VALUES ('_:b1', 'BNODE', 'http://example.org/name', 'Alice', 'LITERAL', NULL, NULL, NULL, 'IRI')",
                    "INSERT INTO bnode_test VALUES ('http://example.org/s1', 'IRI', 'http://example.org/knows', '_:b2', 'BNODE', NULL, NULL, NULL, 'IRI')");
        }

        @Test
        void serialize_blankNodeSubject_writesItWithoutAngleBrackets() throws IOException {
            var outputPath = tempDir.resolve("bnode_subject_test.nt");

            var count = DuckDbDirectSerializer.serialize(
                    connection, "SELECT * FROM bnode_test WHERE subject_type = 'BNODE'", "nt", outputPath);

            assertThat(count).isEqualTo(1L);
            var lines = Files.readAllLines(outputPath);
            assertThat(lines.get(0)).isEqualTo("_:b1 <http://example.org/name> \"Alice\" .");
        }

        @Test
        void serialize_blankNodeObject_writesItWithoutAngleBrackets() throws IOException {
            var outputPath = tempDir.resolve("bnode_object_test.nt");

            var count = DuckDbDirectSerializer.serialize(
                    connection, "SELECT * FROM bnode_test WHERE object_type = 'BNODE'", "nt", outputPath);

            assertThat(count).isEqualTo(1L);
            var lines = Files.readAllLines(outputPath);
            assertThat(lines.get(0)).isEqualTo("<http://example.org/s1> <http://example.org/knows> _:b2 .");
        }

        @Test
        void serialize_blankNodes_parseableByRdf4j() throws IOException {
            var outputPath = tempDir.resolve("bnode_rdf4j.nt");

            DuckDbDirectSerializer.serialize(connection, "SELECT * FROM bnode_test", "nt", outputPath);

            var model = parseNTriples(outputPath);
            assertThat(model).hasSize(2);
        }
    }

    @Nested
    class Escaping {

        @BeforeEach
        void setUpTable() throws SQLException {
            createAndPopulateTestTable("escape_test");
        }

        static Stream<Arguments> escapeVariants() {
            return Stream.of(
                    Arguments.of(
                            "quotes",
                            "She said \"hello\"",
                            "<http://example.org/s1> <http://example.org/text> \"She said \\\"hello\\\"\" ."),
                    Arguments.of(
                            "backslash",
                            "C:\\Users\\Alice",
                            "<http://example.org/s1> <http://example.org/text> \"C:\\\\Users\\\\Alice\" ."),
                    Arguments.of(
                            "tab", "col1\tcol2", "<http://example.org/s1> <http://example.org/text> \"col1\\tcol2\" ."),
                    Arguments.of(
                            "carriageReturn",
                            "before\rafter",
                            "<http://example.org/s1> <http://example.org/text> \"before\\rafter\" ."));
        }

        @ParameterizedTest(name = "{0}")
        @MethodSource("escapeVariants")
        void serialize_escapedLiteral_producesExpectedOutput(String name, String insertValue, String expectedLine)
                throws IOException, SQLException {
            try (var pstmt = connection.prepareStatement(
                    "INSERT INTO escape_test VALUES ('http://example.org/s1', 'IRI', 'http://example.org/text', ?, 'LITERAL', NULL, NULL, NULL, 'IRI')")) {
                pstmt.setString(1, insertValue);
                pstmt.execute();
            }
            try {
                var outputPath = tempDir.resolve("escape_%s.nt".formatted(name));
                DuckDbDirectSerializer.serialize(connection, "SELECT * FROM escape_test", "nt", outputPath);

                var content = Files.readString(outputPath).trim();
                assertThat(content).isEqualTo(expectedLine);
            } finally {
                try (var stmt = connection.createStatement()) {
                    stmt.execute("DELETE FROM escape_test");
                }
            }
        }

        @Test
        void serialize_newlineInLiteral_escapesAsBackslashN() throws IOException, SQLException {
            try (var stmt = connection.createStatement()) {
                stmt.execute(
                        "INSERT INTO escape_test VALUES ('http://example.org/s1', 'IRI', 'http://example.org/text', 'line1' || CHR(10) || 'line2', 'LITERAL', NULL, NULL, NULL, 'IRI')");
            }
            try {
                var outputPath = tempDir.resolve("newline_escape_test.nt");
                DuckDbDirectSerializer.serialize(connection, "SELECT * FROM escape_test", "nt", outputPath);

                var content = Files.readString(outputPath);
                assertThat(content.trim())
                        .isEqualTo("<http://example.org/s1> <http://example.org/text> \"line1\\nline2\" .");
            } finally {
                try (var stmt = connection.createStatement()) {
                    stmt.execute("DELETE FROM escape_test");
                }
            }
        }

        @Test
        void serialize_multipleEscapeCharacters_escapesAllCorrectly() throws IOException, SQLException {
            try (var stmt = connection.createStatement()) {
                // Stored value: he said "hi\<LF><TAB>here" (backslash, then literal newline, then literal tab)
                stmt.execute(
                        "INSERT INTO escape_test VALUES ('http://example.org/s1', 'IRI', 'http://example.org/text', 'he said \"hi\\' || CHR(10) || CHR(9) || 'here\"', 'LITERAL', NULL, NULL, NULL, 'IRI')");
            }
            try {
                var outputPath = tempDir.resolve("multi_escape_test.nt");
                DuckDbDirectSerializer.serialize(connection, "SELECT * FROM escape_test", "nt", outputPath);

                var content = Files.readString(outputPath);
                assertThat(content.trim())
                        .isEqualTo(
                                "<http://example.org/s1> <http://example.org/text> \"he said \\\"hi\\\\\\n\\there\\\"\" .");
            } finally {
                try (var stmt = connection.createStatement()) {
                    stmt.execute("DELETE FROM escape_test");
                }
            }
        }

        @Test
        void serialize_escapedLiterals_parseableByRdf4j() throws IOException, SQLException {
            try (var stmt = connection.createStatement()) {
                stmt.execute(
                        "INSERT INTO escape_test VALUES ('http://example.org/s1', 'IRI', 'http://example.org/q', 'She said \"hello\"', 'LITERAL', NULL, NULL, NULL, 'IRI')");
                stmt.execute(
                        "INSERT INTO escape_test VALUES ('http://example.org/s1', 'IRI', 'http://example.org/p', 'C:\\Users\\Alice', 'LITERAL', NULL, NULL, NULL, 'IRI')");
                stmt.execute(
                        "INSERT INTO escape_test VALUES ('http://example.org/s1', 'IRI', 'http://example.org/t', 'col1' || CHR(9) || 'col2', 'LITERAL', NULL, NULL, NULL, 'IRI')");
            }
            try {
                var outputPath = tempDir.resolve("escape_rdf4j.nt");
                DuckDbDirectSerializer.serialize(connection, "SELECT * FROM escape_test", "nt", outputPath);

                var model = parseNTriples(outputPath);
                assertThat(model).hasSize(3);
            } finally {
                try (var stmt = connection.createStatement()) {
                    stmt.execute("DELETE FROM escape_test");
                }
            }
        }
    }

    @Nested
    class ErrorHandling {

        @Test
        void serialize_invalidFormat_throwsIllegalArgumentException() {
            var outputPath = tempDir.resolve("error_test.ttl");

            var exception = assertThrows(
                    IllegalArgumentException.class,
                    () -> DuckDbDirectSerializer.serialize(connection, "SELECT 1", "turtle", outputPath));

            assertThat(exception.getMessage()).contains("Unsupported RDF format");
            assertThat(exception.getMessage()).contains("turtle");
        }

        @Test
        void serialize_nullConnection_throwsNullPointerException() {
            var outputPath = tempDir.resolve("null_conn_test.nt");

            assertThrows(
                    NullPointerException.class,
                    () -> DuckDbDirectSerializer.serialize(null, "SELECT 1", "nt", outputPath));
        }

        @Test
        void serialize_nullResultQuery_throwsNullPointerException() {
            var outputPath = tempDir.resolve("null_query_test.nt");

            assertThrows(
                    NullPointerException.class,
                    () -> DuckDbDirectSerializer.serialize(connection, null, "nt", outputPath));
        }

        @Test
        void serialize_nullFormat_throwsNullPointerException() {
            var outputPath = tempDir.resolve("null_format_test.nt");

            assertThrows(
                    NullPointerException.class,
                    () -> DuckDbDirectSerializer.serialize(connection, "SELECT 1", null, outputPath));
        }

        @Test
        void serialize_nullOutputPath_throwsNullPointerException() {
            assertThrows(
                    NullPointerException.class,
                    () -> DuckDbDirectSerializer.serialize(connection, "SELECT 1", "nt", null));
        }

        @Test
        void serialize_invalidQuery_throwsDuckDbDirectSerializationException() {
            var outputPath = tempDir.resolve("invalid_query_test.nt");

            assertThrows(
                    DuckDbDirectSerializationException.class,
                    () -> DuckDbDirectSerializer.serialize(
                            connection, "SELECT * FROM nonexistent_table", "nt", outputPath));
        }

        @Test
        void serialize_queryWithoutSubjectTypeColumn_failsNamingTheColumn() throws SQLException {
            try (var stmt = connection.createStatement()) {
                stmt.execute("CREATE OR REPLACE TABLE no_subject_type (subject VARCHAR, predicate VARCHAR,"
                        + " object VARCHAR, object_type VARCHAR, object_lang VARCHAR, object_datatype VARCHAR,"
                        + " graph VARCHAR, graph_type VARCHAR)");
            }
            var outputPath = tempDir.resolve("missing_subject_type.nt");

            // The columns are required, and a producer that omits one gets DuckDB's own
            // column-not-found error rather than a silently different term type.
            var exception = assertThrows(
                    DuckDbDirectSerializationException.class,
                    () -> DuckDbDirectSerializer.serialize(
                            connection, "SELECT * FROM no_subject_type", "nt", outputPath));

            // On the first line, not buried under the driver's generic "unsuccessful or closed pending
            // query result" lead — a caller that logs only the first line has to see the cause.
            assertThat(firstLine(exception)).contains(DuckDbDirectSerializer.SUBJECT_TYPE_COL);
        }

        @Test
        void serialize_nQuadsQueryWithoutGraphTypeColumn_failsNamingTheColumn() throws SQLException {
            try (var stmt = connection.createStatement()) {
                stmt.execute("CREATE OR REPLACE TABLE no_graph_type (subject VARCHAR, subject_type VARCHAR,"
                        + " predicate VARCHAR, object VARCHAR, object_type VARCHAR, object_lang VARCHAR,"
                        + " object_datatype VARCHAR, graph VARCHAR)");
            }
            var outputPath = tempDir.resolve("missing_graph_type.nq");

            var exception = assertThrows(
                    DuckDbDirectSerializationException.class,
                    () -> DuckDbDirectSerializer.serialize(
                            connection, "SELECT * FROM no_graph_type", "nq", outputPath));

            assertThat(firstLine(exception)).contains(DuckDbDirectSerializer.GRAPH_TYPE_COL);
        }

        @Test
        void serialize_nTriplesQueryWithoutGraphTypeColumn_succeeds() throws IOException, SQLException {
            // The graph columns are read for N-Quads only, so N-Triples output does not require them.
            try (var stmt = connection.createStatement()) {
                stmt.execute("CREATE OR REPLACE TABLE nt_no_graph (subject VARCHAR, subject_type VARCHAR,"
                        + " predicate VARCHAR, object VARCHAR, object_type VARCHAR, object_lang VARCHAR,"
                        + " object_datatype VARCHAR)");
                stmt.execute("INSERT INTO nt_no_graph VALUES ('http://example.org/s', 'IRI',"
                        + " 'http://example.org/p', 'v', 'LITERAL', NULL, NULL)");
            }
            var outputPath = tempDir.resolve("nt_no_graph.nt");

            var count = DuckDbDirectSerializer.serialize(connection, "SELECT * FROM nt_no_graph", "nt", outputPath);

            assertThat(count).isEqualTo(1L);
            assertThat(Files.readString(outputPath))
                    .isEqualTo("<http://example.org/s> <http://example.org/p> \"v\" .\n");
        }

        private static String firstLine(Exception exception) {
            return exception.getMessage().lines().findFirst().orElseThrow();
        }
    }

    @Nested
    class EmptyResults {

        @Test
        void serialize_emptyResultSet_writesEmptyFile() throws IOException, SQLException {
            createAndPopulateTestTable("empty_test");
            var outputPath = tempDir.resolve("empty_test.nt");

            var count = DuckDbDirectSerializer.serialize(connection, "SELECT * FROM empty_test", "nt", outputPath);

            assertThat(count).isZero();
            assertThat(Files.exists(outputPath)).isTrue();
            var content = Files.readString(outputPath);
            assertThat(content).isEmpty();
        }
    }

    @Nested
    class ColumnConstants {

        @Test
        void columnConstants_haveExpectedValues() {
            assertThat(DuckDbDirectSerializer.SUBJECT_COL).isEqualTo("subject");
            assertThat(DuckDbDirectSerializer.SUBJECT_TYPE_COL).isEqualTo("subject_type");
            assertThat(DuckDbDirectSerializer.PREDICATE_COL).isEqualTo("predicate");
            assertThat(DuckDbDirectSerializer.OBJECT_COL).isEqualTo("object");
            assertThat(DuckDbDirectSerializer.OBJECT_TYPE_COL).isEqualTo("object_type");
            assertThat(DuckDbDirectSerializer.OBJECT_LANG_COL).isEqualTo("object_lang");
            assertThat(DuckDbDirectSerializer.OBJECT_DATATYPE_COL).isEqualTo("object_datatype");
            assertThat(DuckDbDirectSerializer.GRAPH_COL).isEqualTo("graph");
            assertThat(DuckDbDirectSerializer.GRAPH_TYPE_COL).isEqualTo("graph_type");
        }
    }

    @Nested
    class SubqueryInput {

        @Test
        void serialize_withSubquery_producesCorrectOutput() throws IOException, SQLException {
            createAndPopulateTestTable(
                    "subquery_source",
                    "INSERT INTO subquery_source VALUES ('http://example.org/s1', 'IRI', 'http://example.org/p1', 'http://example.org/o1', 'IRI', NULL, NULL, NULL, 'IRI')",
                    "INSERT INTO subquery_source VALUES ('http://example.org/s2', 'IRI', 'http://example.org/p2', 'value', 'LITERAL', NULL, NULL, NULL, 'IRI')");

            var outputPath = tempDir.resolve("subquery_test.nt");
            var subquery = "SELECT * FROM subquery_source WHERE object_type = 'IRI'";

            var count = DuckDbDirectSerializer.serialize(connection, subquery, "nt", outputPath);

            assertThat(count).isEqualTo(1L);
            var lines = Files.readAllLines(outputPath);
            assertThat(lines.get(0))
                    .isEqualTo("<http://example.org/s1> <http://example.org/p1> <http://example.org/o1> .");
        }
    }

    @Nested
    class SqlGeneration {

        @Test
        void buildSerializationSql_ntFormat_containsExpectedExpressions() {
            var sql = DuckDbDirectSerializer.buildSerializationSql(TEST_TABLE_QUERY, "nt");

            assertThat(sql).contains("REPLACE").contains("CASE WHEN").contains("test_table");
        }

        @Test
        void buildSerializationSql_nqFormat_containsGraphExpression() {
            var sql = DuckDbDirectSerializer.buildSerializationSql(TEST_TABLE_QUERY, "nq");

            assertThat(sql).contains("REPLACE").contains("CASE WHEN").contains("\"graph\"");
        }

        @Test
        void buildSerializationSql_discriminatesOnTheTermTypeColumns() {
            var sql = DuckDbDirectSerializer.buildSerializationSql(TEST_TABLE_QUERY, "nq");

            assertThat(sql).contains("\"subject_type\" = 'BNODE'").contains("\"graph_type\" = 'BNODE'");
        }

        @Test
        void buildSerializationSql_neverInfersATermTypeFromTheValue() {
            // The prefix heuristic this replaced could not tell a blank node from an IRI that happens to
            // start with _:, and written as LIKE '_:%' it also mangled every one-letter-scheme IRI —
            // because in LIKE, _ is the single-character wildcard.
            var sql = DuckDbDirectSerializer.buildSerializationSql(TEST_TABLE_QUERY, "nq");

            assertThat(sql).doesNotContain("starts_with").doesNotContain("LIKE");
        }

        @Test
        void buildSerializationSql_escapeChain_appliesTheBackslashRuleFirst() {
            // The chain nests innermost-first, so the backslash REPLACE has to be the one wrapping the
            // bare column: run it later and it would double every backslash the other rules introduce.
            var sql = DuckDbDirectSerializer.buildSerializationSql(TEST_TABLE_QUERY, "nt");

            assertThat(sql).contains("REPLACE(\"object\", CHR(92), '\\\\')");
        }
    }

    @Nested
    class LangTaggedWithDatatype {

        @Test
        void serialize_langTagTakesPrecedenceOverDatatype_whenBothPresent() throws IOException, SQLException {
            // Per RDF spec, when both lang and datatype are present, lang takes precedence
            createAndPopulateTestTable(
                    "lang_dt_test",
                    "INSERT INTO lang_dt_test VALUES ('http://example.org/s1', 'IRI', 'http://example.org/label', 'Hello', 'LITERAL', 'en', 'http://www.w3.org/2001/XMLSchema#string', NULL, 'IRI')");

            var outputPath = tempDir.resolve("lang_dt_test.nt");
            DuckDbDirectSerializer.serialize(connection, "SELECT * FROM lang_dt_test", "nt", outputPath);

            var lines = Files.readAllLines(outputPath);
            // Language tag should take precedence in the CASE expression
            assertThat(lines.get(0)).isEqualTo("<http://example.org/s1> <http://example.org/label> \"Hello\"@en .");
        }
    }
}
