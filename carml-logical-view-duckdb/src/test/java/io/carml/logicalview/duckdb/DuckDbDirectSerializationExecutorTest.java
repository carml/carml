package io.carml.logicalview.duckdb;

import static org.assertj.core.api.Assertions.as;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.InstanceOfAssertFactories.STRING;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.carml.logicalview.directserialization.DedupPlan;
import io.carml.logicalview.directserialization.DirectPlan;
import io.carml.logicalview.directserialization.DirectSerializationOutcome;
import io.carml.logicalview.directserialization.Guard;
import io.carml.logicalview.directserialization.GuardKind;
import io.carml.logicalview.directserialization.OutputFormat;
import io.carml.logicalview.directserialization.PomBranch;
import io.carml.logicalview.directserialization.TemplatePart;
import io.carml.logicalview.directserialization.TermRecipe;
import io.carml.output.NTriplesTermEncoder;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import org.eclipse.rdf4j.model.Model;
import org.eclipse.rdf4j.model.util.Values;
import org.eclipse.rdf4j.rio.RDFFormat;
import org.eclipse.rdf4j.rio.Rio;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * Tests the direct path against real data in DuckDB: what the guards do, what the count means, and
 * how many times the data is touched.
 */
class DuckDbDirectSerializationExecutorTest {

    private static final String VIEW_SQL = "SELECT * FROM people";

    private static final AtomicInteger OUTPUT_SEQUENCE = new AtomicInteger();

    @TempDir
    Path tempDir;

    // --- Fixtures ---

    /** A plan over {@code people(id, name)}: one class triple and one reference-literal statement. */
    private static DirectPlan planWithGuards(Guard... guards) {
        return planFor(OutputFormat.NTRIPLES, guards);
    }

    private static DirectPlan planFor(OutputFormat format, Guard... guards) {
        return new DirectPlan(
                new TermRecipe.TemplateIri(List.of(
                        new TemplatePart.Literal("http://example.org/person/"), new TemplatePart.FieldRef("id"))),
                List.of(new PomBranch(
                        new TermRecipe.ConstantIri("http://example.org/name"),
                        new TermRecipe.ReferenceLiteral("name", Optional.empty(), Optional.empty()),
                        Optional.empty(),
                        Set.of("id", "name"),
                        Set.of())),
                DedupPlan.NONE,
                List.of(guards),
                format);
    }

    private static void createPeople(Connection connection, String... valueTuples) throws SQLException {
        try (var statement = connection.createStatement()) {
            statement.execute("CREATE OR REPLACE TABLE people (id VARCHAR, name VARCHAR)");
            for (var tuple : valueTuples) {
                statement.execute("INSERT INTO people VALUES %s".formatted(tuple));
            }
        }
    }

    private Path outputPath(String suffix) {
        return tempDir.resolve("executor-%d.%s".formatted(OUTPUT_SEQUENCE.incrementAndGet(), suffix));
    }

    @Nested
    class Writing {

        @Test
        @DisplayName("a plan whose guards hold writes every statement and reports the count")
        void execute_writesEveryStatement_whenGuardsHold() throws Exception {
            try (var connection = DriverManager.getConnection("jdbc:duckdb:")) {
                createPeople(connection, "('1', 'Alice')", "('2', 'Bob')");
                var output = outputPath("nt");

                var outcome = DuckDbDirectSerializationExecutor.execute(
                        connection, planWithGuards(new Guard(GuardKind.IRI_SAFE_ASCII, "id")), VIEW_SQL, output);

                assertThat(outcome).isEqualTo(new DirectSerializationOutcome.Written(2L));
                assertThat(Files.readAllLines(output))
                        .containsExactlyInAnyOrder(
                                "<http://example.org/person/1> <http://example.org/name> \"Alice\" .",
                                "<http://example.org/person/2> <http://example.org/name> \"Bob\" .");
            }
        }

        @Test
        @DisplayName("an empty source writes an empty file and reports zero")
        void execute_reportsZero_forAnEmptySource() throws Exception {
            try (var connection = DriverManager.getConnection("jdbc:duckdb:")) {
                createPeople(connection);
                var output = outputPath("nt");

                var outcome = DuckDbDirectSerializationExecutor.execute(connection, planWithGuards(), VIEW_SQL, output);

                assertThat(outcome).isEqualTo(new DirectSerializationOutcome.Written(0L));
                assertThat(Files.readString(output)).isEmpty();
            }
        }

        @Test
        @DisplayName("the count comes back as a long, exact at a scale no test-sized table reaches by accident")
        void execute_reportsTheCountAsALong() throws Exception {
            // executeUpdate's int would cap at 2^31; executeLargeUpdate does not. 12,345 rows is far from
            // that ceiling but proves the wide accessor reports the same number the file holds.
            try (var connection = DriverManager.getConnection("jdbc:duckdb:")) {
                try (var statement = connection.createStatement()) {
                    statement.execute("CREATE OR REPLACE TABLE people AS"
                            + " SELECT CAST(i AS VARCHAR) AS id, CAST(i AS VARCHAR) AS name FROM range(0, 12345) t(i)");
                }
                var output = outputPath("nt");

                var outcome = DuckDbDirectSerializationExecutor.execute(connection, planWithGuards(), VIEW_SQL, output);

                assertThat(outcome).isEqualTo(new DirectSerializationOutcome.Written(12345L));
                assertThat(Files.readAllLines(output)).hasSize(12345);
            }
        }

        @Test
        @DisplayName("N-Quads output is accepted, and OTHER is refused")
        void execute_refusesAFormatItCannotProduce() throws Exception {
            try (var connection = DriverManager.getConnection("jdbc:duckdb:")) {
                createPeople(connection, "('1', 'Alice')");

                var quads = DuckDbDirectSerializationExecutor.execute(
                        connection, planFor(OutputFormat.NQUADS), VIEW_SQL, outputPath("nq"));
                assertThat(quads).isEqualTo(new DirectSerializationOutcome.Written(1L));

                var other = outputPath("ttl");
                var otherPlan = planFor(OutputFormat.OTHER);
                var exception = assertThrows(
                        IllegalArgumentException.class,
                        () -> DuckDbDirectSerializationExecutor.execute(connection, otherPlan, VIEW_SQL, other));

                assertThat(exception.getMessage()).contains("OTHER");
                assertThat(other).doesNotExist();
            }
        }
    }

    @Nested
    class Guards {

        @Test
        @DisplayName("a violated guard is reported with its row count, and nothing is written")
        void execute_reportsTheViolatedGuard_andWritesNothing() throws Exception {
            try (var connection = DriverManager.getConnection("jdbc:duckdb:")) {
                createPeople(connection, "('ok', 'Alice')", "('a b', 'Bob')", "('c/d', 'Carol')");
                var output = outputPath("nt");
                var guard = new Guard(GuardKind.IRI_SAFE_ASCII, "id");

                var outcome =
                        DuckDbDirectSerializationExecutor.execute(connection, planWithGuards(guard), VIEW_SQL, output);

                assertThat(outcome).isEqualTo(new DirectSerializationOutcome.GuardViolated(guard, 2L));
                assertThat(output).doesNotExist();
            }
        }

        @Test
        @DisplayName("the same mapping over conforming data takes the direct path")
        void execute_takesTheDirectPath_onceTheDataConforms() throws Exception {
            try (var connection = DriverManager.getConnection("jdbc:duckdb:")) {
                createPeople(connection, "('ok', 'Alice')", "('also-ok', 'Bob')");

                var outcome = DuckDbDirectSerializationExecutor.execute(
                        connection,
                        planWithGuards(new Guard(GuardKind.IRI_SAFE_ASCII, "id")),
                        VIEW_SQL,
                        outputPath("nt"));

                assertThat(outcome).isEqualTo(new DirectSerializationOutcome.Written(2L));
            }
        }

        @Test
        @DisplayName("with several guards violated, the first in plan order is reported")
        void execute_reportsTheFirstViolatedGuard() throws Exception {
            try (var connection = DriverManager.getConnection("jdbc:duckdb:")) {
                createPeople(connection, "('a b', 'not an integer')");
                var second = new Guard(GuardKind.CANONICAL_XSD_INTEGER, "name");
                var first = new Guard(GuardKind.IRI_SAFE_ASCII, "id");

                var outcome = DuckDbDirectSerializationExecutor.execute(
                        connection, planWithGuards(first, second), VIEW_SQL, outputPath("nt"));

                assertThat(outcome).isEqualTo(new DirectSerializationOutcome.GuardViolated(first, 1L));
            }
        }

        @Test
        @DisplayName("a later guard's violation is reported when the earlier guards pass")
        void execute_reportsALaterGuard_whenTheEarlierOnesPass() throws Exception {
            // Each guard's count has to be read from its own column: report the wrong one and the
            // diagnostic names a field whose values are fine.
            try (var connection = DriverManager.getConnection("jdbc:duckdb:")) {
                createPeople(connection, "('ok', 'not an integer')");
                var passing = new Guard(GuardKind.IRI_SAFE_ASCII, "id");
                var violated = new Guard(GuardKind.CANONICAL_XSD_INTEGER, "name");

                var outcome = DuckDbDirectSerializationExecutor.execute(
                        connection, planWithGuards(passing, violated), VIEW_SQL, outputPath("nt"));

                assertThat(outcome).isEqualTo(new DirectSerializationOutcome.GuardViolated(violated, 1L));
            }
        }

        @Test
        @DisplayName("a NULL value is not a guard violation, since such a row emits no statement anyway")
        void execute_doesNotCountNullsAsViolations() throws Exception {
            try (var connection = DriverManager.getConnection("jdbc:duckdb:")) {
                createPeople(connection, "('1', 'Alice')", "(NULL, 'Bob')");

                var outcome = DuckDbDirectSerializationExecutor.execute(
                        connection,
                        planWithGuards(new Guard(GuardKind.IRI_SAFE_ASCII, "id")),
                        VIEW_SQL,
                        outputPath("nt"));

                assertThat(outcome).isEqualTo(new DirectSerializationOutcome.Written(1L));
            }
        }
    }

    @Nested
    class NullReferenceExclusion {

        /**
         * The per-branch filter is what stops a NULL term from becoming a blank line, so the test builds
         * both plans and compares: without the filter the file gains an empty line the count still
         * includes, which parses away silently.
         */
        @Test
        @DisplayName("the branch filter is what keeps a NULL reference out of the file")
        void execute_excludesNullReferenceRows_whereAnUnfilteredPlanWouldWriteABlankLine() throws Exception {
            try (var connection = DriverManager.getConnection("jdbc:duckdb:")) {
                createPeople(connection, "('1', 'Alice')", "('2', NULL)");

                var filtered = outputPath("nt");
                var filteredOutcome =
                        DuckDbDirectSerializationExecutor.execute(connection, planWithGuards(), VIEW_SQL, filtered);

                var unfiltered = outputPath("nt");
                var unfilteredCount = DuckDbDirectSerializer.serialize(
                        connection,
                        DuckDbDirectPlanCompiler.termSql(planRequiringNothing(), VIEW_SQL),
                        "nt",
                        unfiltered);

                assertThat(filteredOutcome).isEqualTo(new DirectSerializationOutcome.Written(1L));
                assertThat(Files.readString(filtered, StandardCharsets.UTF_8))
                        .isEqualTo("<http://example.org/person/1> <http://example.org/name> \"Alice\" .\n");

                assertThat(unfilteredCount).isEqualTo(2L);
                assertThat(Files.readString(unfiltered, StandardCharsets.UTF_8)).endsWith("\n\n");
            }
        }

        /** The same statement shape with the NULL filter removed — what F45 describes. */
        private static DirectPlan planRequiringNothing() {
            return new DirectPlan(
                    new TermRecipe.TemplateIri(List.of(
                            new TemplatePart.Literal("http://example.org/person/"), new TemplatePart.FieldRef("id"))),
                    List.of(new PomBranch(
                            new TermRecipe.ConstantIri("http://example.org/name"),
                            new TermRecipe.ReferenceLiteral("name", Optional.empty(), Optional.empty()),
                            Optional.empty(),
                            Set.of(),
                            Set.of())),
                    DedupPlan.NONE,
                    List.of(),
                    OutputFormat.NTRIPLES);
        }
    }

    @Nested
    class Preconditions {

        @Test
        @DisplayName("a field whose column keeps its own type is refused, not serialized")
        void execute_refusesANonVarcharField() throws Exception {
            try (var connection = DriverManager.getConnection("jdbc:duckdb:")) {
                try (var statement = connection.createStatement()) {
                    statement.execute("CREATE OR REPLACE TABLE people (id VARCHAR, name INTEGER)");
                    statement.execute("INSERT INTO people VALUES ('1', 30)");
                }
                var output = outputPath("nt");

                var outcome = DuckDbDirectSerializationExecutor.execute(connection, planWithGuards(), VIEW_SQL, output);

                assertThat(outcome).isInstanceOf(DirectSerializationOutcome.Refused.class);
                assertThat(((DirectSerializationOutcome.Refused) outcome).reason())
                        .contains("name")
                        .contains("INTEGER")
                        .contains("not VARCHAR");
                assertThat(output).doesNotExist();
            }
        }

        @Test
        @DisplayName("a field with a type companion is refused, even though its own column is VARCHAR")
        void execute_refusesAFieldWithATypeCompanion() throws Exception {
            // The companion is what the evaluator resolves a natural datatype from, and a JSON view
            // projects one for every field while keeping the value column VARCHAR — so this is the half
            // of the precondition that a column-type check alone would miss.
            try (var connection = DriverManager.getConnection("jdbc:duckdb:")) {
                try (var statement = connection.createStatement()) {
                    statement.execute(
                            "CREATE OR REPLACE TABLE people (id VARCHAR, name VARCHAR," + " \"name.__type\" VARCHAR)");
                    statement.execute("INSERT INTO people VALUES ('1', '30', 'BIGINT')");
                }
                var output = outputPath("nt");

                var outcome = DuckDbDirectSerializationExecutor.execute(connection, planWithGuards(), VIEW_SQL, output);

                assertThat(outcome).isInstanceOf(DirectSerializationOutcome.Refused.class);
                assertThat(((DirectSerializationOutcome.Refused) outcome).reason())
                        .contains("name")
                        .contains("type companion");
                assertThat(output).doesNotExist();
            }
        }

        @Test
        @DisplayName("a field the view does not project at all is refused")
        void execute_refusesAMissingField() throws Exception {
            try (var connection = DriverManager.getConnection("jdbc:duckdb:")) {
                try (var statement = connection.createStatement()) {
                    statement.execute("CREATE OR REPLACE TABLE people (id VARCHAR)");
                    statement.execute("INSERT INTO people VALUES ('1')");
                }

                var outcome = DuckDbDirectSerializationExecutor.execute(
                        connection, planWithGuards(), VIEW_SQL, outputPath("nt"));

                assertThat(outcome).isInstanceOf(DirectSerializationOutcome.Refused.class);
                assertThat(((DirectSerializationOutcome.Refused) outcome).reason())
                        .contains("no column for field 'name'");
            }
        }

        @Test
        @DisplayName("the precondition is checked before the guards, so a refusal costs no data scan")
        void execute_checksThePreconditionBeforeTheGuards() throws Exception {
            try (var connection = DriverManager.getConnection("jdbc:duckdb:")) {
                try (var statement = connection.createStatement()) {
                    statement.execute("CREATE OR REPLACE TABLE people (id VARCHAR, name INTEGER)");
                }
                var recorder = new SqlRecorder();

                DuckDbDirectSerializationExecutor.execute(
                        recorder.wrap(connection),
                        planWithGuards(new Guard(GuardKind.IRI_SAFE_ASCII, "id")),
                        VIEW_SQL,
                        outputPath("nt"));

                assertThat(recorder.executed()).hasSize(1);
                assertThat(recorder.executed().get(0)).startsWith("DESCRIBE");
            }
        }
    }

    @Nested
    class FormatMatching {

        @Test
        @DisplayName("a plan declaring N-Triples while producing graph terms is refused")
        void execute_refusesAGraphBearingNTriplesPlan() throws Exception {
            // The planner cannot produce this pair — it vetoes a named graph map for N-Triples output —
            // so it stands guard over a hand-built plan and a future planner bug. Serializing it would
            // drop every graph term and report the statements as written.
            try (var connection = DriverManager.getConnection("jdbc:duckdb:")) {
                createPeople(connection, "('1', 'Alice')");
                var output = outputPath("nt");
                var graphed = graphBearingPlan(OutputFormat.NTRIPLES);

                var exception = assertThrows(
                        IllegalArgumentException.class,
                        () -> DuckDbDirectSerializationExecutor.execute(connection, graphed, VIEW_SQL, output));

                assertThat(exception.getMessage()).contains("graph").contains("NTRIPLES");
                assertThat(output).doesNotExist();
            }
        }

        @Test
        @DisplayName("the plan's own format decides, so the caller cannot ask for another one")
        void execute_takesTheFormatFromThePlan() throws Exception {
            try (var connection = DriverManager.getConnection("jdbc:duckdb:")) {
                createPeople(connection, "('1', 'Alice')");
                var quads = outputPath("nq");
                var triples = outputPath("nt");

                assertThat(DuckDbDirectSerializationExecutor.execute(
                                connection, graphBearingPlan(OutputFormat.NQUADS), VIEW_SQL, quads))
                        .isEqualTo(new DirectSerializationOutcome.Written(1L));
                assertThat(DuckDbDirectSerializationExecutor.execute(
                                connection, planFor(OutputFormat.NTRIPLES), VIEW_SQL, triples))
                        .isEqualTo(new DirectSerializationOutcome.Written(1L));

                // The graph is present in the N-Quads output and the N-Triples plan produced none, which
                // is the difference the format used to be able to get wrong.
                assertThat(Files.readString(quads, StandardCharsets.UTF_8)).contains("<http://example.org/g> .");
                assertThat(Files.readString(triples, StandardCharsets.UTF_8)).doesNotContain("http://example.org/g");
            }
        }

        private static DirectPlan graphBearingPlan(OutputFormat format) {
            return new DirectPlan(
                    new TermRecipe.ConstantIri("http://example.org/s"),
                    List.of(new PomBranch(
                            new TermRecipe.ConstantIri("http://example.org/p"),
                            new TermRecipe.ReferenceLiteral("name", Optional.empty(), Optional.empty()),
                            Optional.of(new TermRecipe.ConstantIri("http://example.org/g")),
                            Set.of("name"),
                            Set.of())),
                    DedupPlan.NONE,
                    List.of(),
                    format);
        }
    }

    @Nested
    class QueryExecutions {

        @Test
        @DisplayName("a plan with guards reads the data twice: the guard check, then the COPY")
        void execute_runsTheGuardCheckAndTheCopy_andNothingElse() throws Exception {
            try (var connection = DriverManager.getConnection("jdbc:duckdb:")) {
                createPeople(connection, "('1', 'Alice')");
                var recorder = new SqlRecorder();

                DuckDbDirectSerializationExecutor.execute(
                        recorder.wrap(connection),
                        planWithGuards(new Guard(GuardKind.IRI_SAFE_ASCII, "id")),
                        VIEW_SQL,
                        outputPath("nt"));

                assertThat(recorder.executed()).hasSize(3);
                assertThat(recorder.executed().get(0)).startsWith("DESCRIBE");
                assertThat(recorder.executed().get(1))
                        .startsWith("WITH carml_view_0 AS")
                        .contains("count(*) FILTER");
                // The serializer nests the term query as a derived table, so its CTE sits inside the COPY.
                assertThat(recorder.executed().get(2))
                        .startsWith("COPY (select")
                        .contains("WITH carml_view_0 AS");
                assertThat(dataReadingStatements(recorder)).hasSize(2);
            }
        }

        @Test
        @DisplayName("a plan without guards reads the data exactly once")
        void execute_runsOnlyTheCopy_whenThereAreNoGuards() throws Exception {
            try (var connection = DriverManager.getConnection("jdbc:duckdb:")) {
                createPeople(connection, "('1', 'Alice')");
                var recorder = new SqlRecorder();

                DuckDbDirectSerializationExecutor.execute(
                        recorder.wrap(connection), planWithGuards(), VIEW_SQL, outputPath("nt"));

                assertThat(recorder.executed()).hasSize(2);
                assertThat(recorder.executed().get(0)).startsWith("DESCRIBE");
                assertThat(dataReadingStatements(recorder))
                        .singleElement(as(STRING))
                        .startsWith("COPY (");
            }
        }

        @Test
        @DisplayName("the COPY runs through the wide accessor, so the count cannot cap at 2^31")
        void execute_readsTheCountThroughExecuteLargeUpdate() throws Exception {
            // No test can reach 2^31 rows, so the guarantee is pinned at the call rather than at the
            // value: executeUpdate returns an int and would truncate there, executeLargeUpdate does not.
            try (var connection = DriverManager.getConnection("jdbc:duckdb:")) {
                createPeople(connection, "('1', 'Alice')");
                var recorder = new SqlRecorder();

                DuckDbDirectSerializationExecutor.execute(
                        recorder.wrap(connection), planWithGuards(), VIEW_SQL, outputPath("nt"));

                var copyIndex = recorder.executed()
                        .indexOf(recorder.executed().stream()
                                .filter(sql -> sql.startsWith("COPY ("))
                                .findFirst()
                                .orElseThrow());
                assertThat(recorder.accessors().get(copyIndex)).isEqualTo("executeLargeUpdate");
            }
        }

        @Test
        @DisplayName("a driver that reports no count yields zero, not a negative outcome")
        void execute_clampsADriverThatReportsNoCount() throws Exception {
            // JDBC lets a driver answer SUCCESS_NO_INFO (-2). The file is written either way, and the
            // outcome is built after the write, so a negative reaching it would throw with output already
            // on disk and no way to tell that from a refusal.
            try (var connection = DriverManager.getConnection("jdbc:duckdb:")) {
                createPeople(connection, "('1', 'Alice')");
                var recorder = new SqlRecorder().answeringCopyWith(Statement.SUCCESS_NO_INFO);
                var output = outputPath("nt");

                var outcome = DuckDbDirectSerializationExecutor.execute(
                        recorder.wrap(connection), planWithGuards(), VIEW_SQL, output);

                assertThat(outcome).isEqualTo(new DirectSerializationOutcome.Written(0L));
                assertThat(Files.readAllLines(output)).hasSize(1);
            }
        }

        @Test
        @DisplayName("the term query is neither counted nor described — only the view's schema is")
        void execute_neverRunsTheTermQueryASecondTime() throws Exception {
            // The count used to come from a separate SELECT COUNT(*) over the term query, and the
            // term-type columns from a DESCRIBE of it. Both are gone: COPY TO reports the count, and the
            // term-type columns are required rather than discovered. The one DESCRIBE that remains
            // inspects the source view, which is why it names no contract column.
            try (var connection = DriverManager.getConnection("jdbc:duckdb:")) {
                createPeople(connection, "('1', 'Alice')");
                var recorder = new SqlRecorder();

                DuckDbDirectSerializationExecutor.execute(
                        recorder.wrap(connection), planWithGuards(), VIEW_SQL, outputPath("nt"));

                assertThat(recorder.executed()).noneMatch(sql -> sql.startsWith("select count(*) from"));
                assertThat(recorder.executed())
                        .filteredOn(sql -> sql.startsWith("DESCRIBE"))
                        .singleElement(as(STRING))
                        .doesNotContain(DuckDbDirectSerializer.SUBJECT_TYPE_COL);
                assertThat(dataReadingStatements(recorder)).hasSize(1);
            }
        }

        /** {@code DESCRIBE} binds a query without running it, so it is not a pass over the data. */
        private static List<String> dataReadingStatements(SqlRecorder recorder) {
            return recorder.executed().stream()
                    .filter(sql -> sql.contains(VIEW_SQL) && !sql.startsWith("DESCRIBE"))
                    .toList();
        }
    }

    @Nested
    class ArgumentChecks {

        @Test
        @DisplayName("every argument is required")
        void execute_rejectsNullArguments() throws Exception {
            try (var connection = DriverManager.getConnection("jdbc:duckdb:")) {
                var plan = planWithGuards();
                var output = outputPath("nt");

                assertThrows(
                        NullPointerException.class,
                        () -> DuckDbDirectSerializationExecutor.execute(null, plan, VIEW_SQL, output));
                assertThrows(
                        NullPointerException.class,
                        () -> DuckDbDirectSerializationExecutor.execute(connection, null, VIEW_SQL, output));
                assertThrows(
                        NullPointerException.class,
                        () -> DuckDbDirectSerializationExecutor.execute(connection, plan, null, output));
                assertThrows(
                        NullPointerException.class,
                        () -> DuckDbDirectSerializationExecutor.execute(connection, plan, VIEW_SQL, null));
            }
        }

        @Test
        @DisplayName("a broken view query surfaces as a direct-serialization failure")
        void execute_wrapsSqlFailures() throws Exception {
            try (var connection = DriverManager.getConnection("jdbc:duckdb:")) {
                var plan = planWithGuards(new Guard(GuardKind.IRI_SAFE_ASCII, "id"));
                var output = outputPath("nt");

                assertThrows(
                        DuckDbDirectSerializationException.class,
                        () -> DuckDbDirectSerializationExecutor.execute(
                                connection, plan, "SELECT * FROM no_such_table", output));
            }
        }

        @Test
        @DisplayName("a plan the compiler refuses costs no query at all")
        void execute_refusesBeforeTouchingTheData() throws Exception {
            // The term SQL is built before the guards are checked, so a plan that cannot be rendered is
            // rejected without reading a row — including the guard pass, which would otherwise scan.
            try (var connection = DriverManager.getConnection("jdbc:duckdb:")) {
                createPeople(connection, "('1', 'Alice')");
                var recorder = new SqlRecorder();
                var dedupingPlan = new DirectPlan(
                        new TermRecipe.ConstantIri("http://example.org/s"),
                        List.of(new PomBranch(
                                new TermRecipe.ConstantIri("http://example.org/p"),
                                new TermRecipe.ReferenceLiteral("name", Optional.empty(), Optional.empty()),
                                Optional.empty(),
                                Set.of("name"),
                                Set.of())),
                        DedupPlan.DISTINCT,
                        List.of(new Guard(GuardKind.IRI_SAFE_ASCII, "id")),
                        OutputFormat.NTRIPLES);
                var wrapped = recorder.wrap(connection);
                var output = outputPath("nt");

                assertThrows(
                        IllegalArgumentException.class,
                        () -> DuckDbDirectSerializationExecutor.execute(wrapped, dedupingPlan, VIEW_SQL, output));

                assertThat(recorder.executed()).isEmpty();
                assertThat(output).doesNotExist();
            }
        }
    }

    /**
     * Adversarial constants driven through the compiler's literal splicing and a real {@code COPY TO},
     * compared against the Java encoder for the same term. Nothing else covers both together: the
     * compiler's own tests read the generated SQL without running it, and the serializer's tests bind
     * already-materialized values through JDBC, which skips the splicing entirely.
     *
     * <p>Constants matter more here than references do, because a {@link Guard} only ever names a field —
     * a constant has no runtime net under it.
     */
    @Nested
    class AdversarialConstants {

        static Stream<Arguments> constants() {
            return Stream.of(
                    Arguments.of("backslashOnly", "\\"),
                    Arguments.of("doubleBackslash", "\\\\double-back"),
                    Arguments.of("backslashAtEnd", "only\\"),
                    Arguments.of("rawNewline", "line1\nline2"),
                    Arguments.of("crlf", "line1\r\nline2"),
                    Arguments.of("tab", "col1\tcol2"),
                    Arguments.of("singleQuote", "it's"),
                    Arguments.of("doubledQuote", "it''s"),
                    Arguments.of("backslashQuote", "\\'"),
                    Arguments.of("doubleQuote", "she said \"hi\""),
                    Arguments.of("leadingNul", "\u0000leading"),
                    Arguments.of("trailingNul", "trailing\u0000"),
                    Arguments.of("onlyNul", "\u0000"),
                    Arguments.of("doubledNul", "\u0000\u0000"),
                    Arguments.of("quoteBackslashNul", "quote\"and\\back\u0000nul"),
                    Arguments.of("nonAscii", "café 中文"),
                    Arguments.of("everyC0Control", codePointRange(0x00, 0x1F)),
                    Arguments.of("delete", "before\u007Fafter"),
                    Arguments.of("braces", "a{b}c"),
                    Arguments.of("jooqPlaceholderShaped", "{0} and {1}"));
        }

        @ParameterizedTest(name = "{0}")
        @MethodSource("constants")
        @DisplayName("a spliced constant reaches the file as the same term the Java encoder writes")
        void execute_writesASplicedConstantAsTheJavaEncoderWouldIt(String name, String lexicalForm) throws Exception {
            try (var connection = DriverManager.getConnection("jdbc:duckdb:")) {
                createPeople(connection, "('1', 'Alice')");
                var output = outputPath("nt");

                var outcome = DuckDbDirectSerializationExecutor.execute(
                        connection, constantObjectPlan(lexicalForm), VIEW_SQL, output);

                assertThat(outcome).isEqualTo(new DirectSerializationOutcome.Written(1L));
                var fromSql = Files.readString(output, StandardCharsets.UTF_8);
                var fromJava = javaEncoded(lexicalForm);

                if (lexicalForm.chars().allMatch(character -> character < 0x80)) {
                    assertThat(fromSql).isEqualTo(fromJava);
                } else {
                    // Non-ASCII is where the two paths deliberately differ: the Java encoder escapes it,
                    // DuckDB writes raw UTF-8. Both name the same term.
                    assertThat(parse(fromSql)).isEqualTo(parse(fromJava));
                }
            }
        }

        @Test
        @DisplayName("a spliced constant IRI survives the same way")
        void execute_writesASplicedConstantIri() throws Exception {
            try (var connection = DriverManager.getConnection("jdbc:duckdb:")) {
                createPeople(connection, "('1', 'Alice')");
                var output = outputPath("nt");
                var iri = "http://example.org/it's/a/path";

                var plan = new DirectPlan(
                        new TermRecipe.ConstantIri(iri),
                        List.of(new PomBranch(
                                new TermRecipe.ConstantIri("http://example.org/p"),
                                new TermRecipe.ConstantIri(iri),
                                Optional.empty(),
                                Set.of(),
                                Set.of())),
                        DedupPlan.NONE,
                        List.of(),
                        OutputFormat.NTRIPLES);

                DuckDbDirectSerializationExecutor.execute(connection, plan, VIEW_SQL, output);

                assertThat(Files.readString(output, StandardCharsets.UTF_8))
                        .isEqualTo("<%s> <http://example.org/p> <%s> .\n".formatted(iri, iri));
            }
        }

        private static DirectPlan constantObjectPlan(String lexicalForm) {
            return new DirectPlan(
                    new TermRecipe.ConstantIri("http://example.org/s"),
                    List.of(new PomBranch(
                            new TermRecipe.ConstantIri("http://example.org/p"),
                            new TermRecipe.ConstantLiteral(lexicalForm, Optional.empty(), Optional.empty()),
                            Optional.empty(),
                            Set.of(),
                            Set.of())),
                    DedupPlan.NONE,
                    List.of(),
                    OutputFormat.NTRIPLES);
        }

        private static String javaEncoded(String lexicalForm) {
            var encoder = NTriplesTermEncoder.builder().build();
            return new String(
                    encoder.encodeNQuad(
                            Values.iri("http://example.org/s"),
                            Values.iri("http://example.org/p"),
                            Values.literal(lexicalForm),
                            null),
                    StandardCharsets.UTF_8);
        }

        private static Model parse(String nTriples) throws IOException {
            try (var in = new ByteArrayInputStream(nTriples.getBytes(StandardCharsets.UTF_8))) {
                return Rio.parse(in, RDFFormat.NTRIPLES);
            }
        }

        private static String codePointRange(int from, int toInclusive) {
            return IntStream.rangeClosed(from, toInclusive)
                    .collect(StringBuilder::new, StringBuilder::appendCodePoint, StringBuilder::append)
                    .toString();
        }
    }

    /**
     * Records the SQL every {@link Statement} created on a wrapped connection is asked to run, so a
     * test can assert how often the data is touched.
     */
    private static final class SqlRecorder {

        private final List<String> executed = new ArrayList<>();

        private final List<String> accessors = new ArrayList<>();

        private Long copyAnswer;

        List<String> executed() {
            return List.copyOf(executed);
        }

        /** The {@code Statement} method each recorded statement was run through. */
        List<String> accessors() {
            return List.copyOf(accessors);
        }

        Connection wrap(Connection delegate) {
            return (Connection) Proxy.newProxyInstance(
                    Connection.class.getClassLoader(), new Class<?>[] {Connection.class}, connectionHandler(delegate));
        }

        private InvocationHandler connectionHandler(Connection delegate) {
            return (proxy, method, args) -> {
                var result = invoke(delegate, method, args);
                if (result instanceof Statement statement) {
                    return Proxy.newProxyInstance(
                            Statement.class.getClassLoader(),
                            new Class<?>[] {Statement.class},
                            statementHandler(statement));
                }
                return result;
            };
        }

        private InvocationHandler statementHandler(Statement delegate) {
            return (proxy, method, args) -> {
                if (method.getName().startsWith("execute") && args != null && args[0] instanceof String sql) {
                    executed.add(sql);
                    accessors.add(method.getName());
                    if (copyAnswer != null && sql.startsWith("COPY (")) {
                        invoke(delegate, method, args);
                        return copyAnswer;
                    }
                }
                return invoke(delegate, method, args);
            };
        }

        /** Makes the COPY report this instead of its real count, to stand in for a driver that cannot. */
        SqlRecorder answeringCopyWith(long answer) {
            this.copyAnswer = answer;
            return this;
        }

        private static Object invoke(Object delegate, Method method, Object[] args) throws Throwable {
            try {
                return method.invoke(delegate, args);
            } catch (InvocationTargetException e) {
                throw e.getCause();
            }
        }
    }

    @Nested
    class PlanSets {

        /** A second plan over a second table, so the two cannot be served by one CTE. */
        private static DirectPlan ordersPlan() {
            return new DirectPlan(
                    new TermRecipe.TemplateIri(List.of(
                            new TemplatePart.Literal("http://example.org/order/"), new TemplatePart.FieldRef("oid"))),
                    List.of(new PomBranch(
                            new TermRecipe.ConstantIri("http://example.org/label"),
                            new TermRecipe.ReferenceLiteral("label", Optional.empty(), Optional.empty()),
                            Optional.empty(),
                            Set.of("oid", "label"),
                            Set.of())),
                    DedupPlan.NONE,
                    List.of(),
                    OutputFormat.NTRIPLES);
        }

        private static void createOrders(Connection connection, String... valueTuples) throws SQLException {
            try (var statement = connection.createStatement()) {
                statement.execute("CREATE OR REPLACE TABLE orders (oid VARCHAR, label VARCHAR)");
                for (var tuple : valueTuples) {
                    statement.execute("INSERT INTO orders VALUES %s".formatted(tuple));
                }
            }
        }

        @Test
        @DisplayName("two plans write into one file, and the count covers both")
        void execute_writesEveryPlansStatements() throws Exception {
            try (var connection = DriverManager.getConnection("jdbc:duckdb:")) {
                createPeople(connection, "('1', 'Alice')", "('2', 'Bob')");
                createOrders(connection, "('a', 'first')");
                var output = outputPath("nt");

                var outcome = DuckDbDirectSerializationExecutor.execute(
                        connection,
                        List.of(planWithGuards(), ordersPlan()),
                        List.of(VIEW_SQL, "SELECT * FROM orders"),
                        output);

                assertThat(outcome).isEqualTo(new DirectSerializationOutcome.Written(3));
                assertThat(Files.readString(output, StandardCharsets.UTF_8).lines())
                        .containsExactlyInAnyOrder(
                                "<http://example.org/person/1> <http://example.org/name> \"Alice\" .",
                                "<http://example.org/person/2> <http://example.org/name> \"Bob\" .",
                                "<http://example.org/order/a> <http://example.org/label> \"first\" .");
            }
        }

        @Test
        @DisplayName("a guard the second plan fails stops the first from being written")
        void execute_writesNothing_whenALaterPlansGuardFails() throws Exception {
            try (var connection = DriverManager.getConnection("jdbc:duckdb:")) {
                createPeople(connection, "('1', 'Alice')");
                createOrders(connection, "('a b', 'first')");
                var output = outputPath("nt");

                var guardedOrders = new DirectPlan(
                        ordersPlan().subject(),
                        ordersPlan().branches(),
                        DedupPlan.NONE,
                        List.of(new Guard(GuardKind.IRI_SAFE_ASCII, "oid")),
                        OutputFormat.NTRIPLES);

                var outcome = DuckDbDirectSerializationExecutor.execute(
                        connection,
                        List.of(planWithGuards(), guardedOrders),
                        List.of(VIEW_SQL, "SELECT * FROM orders"),
                        output);

                assertThat(outcome).isInstanceOf(DirectSerializationOutcome.GuardViolated.class);
                assertThat(output).doesNotExist();
            }
        }

        @Test
        @DisplayName("a precondition a later plan fails stops the first from being written")
        void execute_writesNothing_whenALaterPlansPreconditionFails() throws Exception {
            try (var connection = DriverManager.getConnection("jdbc:duckdb:")) {
                createPeople(connection, "('1', 'Alice')");
                try (var statement = connection.createStatement()) {
                    // A real INTEGER column, which the plan's fields must not be: the SQL path would
                    // render its own string form rather than the XSD canonical one.
                    statement.execute("CREATE OR REPLACE TABLE orders (oid VARCHAR, label INTEGER)");
                    statement.execute("INSERT INTO orders VALUES ('a', 7)");
                }
                var output = outputPath("nt");

                var outcome = DuckDbDirectSerializationExecutor.execute(
                        connection,
                        List.of(planWithGuards(), ordersPlan()),
                        List.of(VIEW_SQL, "SELECT * FROM orders"),
                        output);

                assertThat(outcome).isInstanceOf(DirectSerializationOutcome.Refused.class);
                assertThat(((DirectSerializationOutcome.Refused) outcome).reason())
                        .contains("label");
                assertThat(output).doesNotExist();
            }
        }

        @Test
        @DisplayName("plans made for different serializations cannot share one file")
        void execute_refusesAMixedFormatSet() throws Exception {
            try (var connection = DriverManager.getConnection("jdbc:duckdb:")) {
                var plans = List.of(planFor(OutputFormat.NTRIPLES), planFor(OutputFormat.NQUADS));
                var views = List.of(VIEW_SQL, VIEW_SQL);
                var output = outputPath("nt");

                var exception = assertThrows(
                        IllegalArgumentException.class,
                        () -> DuckDbDirectSerializationExecutor.execute(connection, plans, views, output));

                assertThat(exception.getMessage()).contains("same output format");
            }
        }
    }
}
