package io.carml.logicalview.duckdb;

import static org.assertj.core.api.Assertions.assertThat;

import io.carml.logicalview.directserialization.DedupPlan;
import io.carml.logicalview.directserialization.DirectPlan;
import io.carml.logicalview.directserialization.Guard;
import io.carml.logicalview.directserialization.GuardKind;
import io.carml.logicalview.directserialization.OutputFormat;
import io.carml.logicalview.directserialization.PomBranch;
import io.carml.logicalview.directserialization.TermRecipe;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * A guard means the same thing in Java and in SQL, or the direct path is unsound: {@link GuardKind}
 * decides eligibility with {@code java.util.regex}, and the query built from the same pattern decides
 * it again with RE2 inside DuckDB.
 *
 * <p>The check goes through {@link DuckDbDirectPlanCompiler}'s generated SQL rather than a
 * hand-written {@code regexp_matches}, so a change in how the pattern is rendered — anchoring,
 * quoting, casting — is caught too.
 */
class GuardKindDuckDbAgreementTest {

    private static final String VIEW_SQL = "SELECT * FROM guard_probe";

    private static Connection connection;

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
     * Values chosen to separate the two engines rather than to exercise the guards: a trailing newline
     * is the one that matters most, because Java's {@code $} also matches before a line terminator, so
     * {@code find()} would accept what {@code matches()} and RE2 both reject.
     */
    static Stream<String> discriminatingValues() {
        return Stream.of(
                "",
                "abc",
                "ABC-123",
                "a.b_c~d-e",
                "~._-",
                "a b",
                "a/b",
                "a?b",
                "a#b",
                "a%b",
                "%41",
                "café",
                "中",
                "abc\n",
                "\nabc",
                "a\nb",
                "a\tb",
                "a\u0000b",
                "0",
                "-0",
                "007",
                "+42",
                "42",
                " 42 ",
                "1e3",
                "42\n",
                "-7",
                "9007199254740993");
    }

    static Stream<Arguments> valuesPerGuardKind() {
        return Stream.of(GuardKind.values())
                .flatMap(kind -> discriminatingValues().map(value -> Arguments.of(kind, value)));
    }

    @ParameterizedTest(name = "{0} on [{1}]")
    @MethodSource("valuesPerGuardKind")
    @DisplayName("RE2 in DuckDB and java.util.regex agree on every value")
    void guardKind_agreesBetweenJavaAndDuckDb(GuardKind kind, String value) throws SQLException {
        insertOnly(value);

        assertThat(duckDbRejects(kind)).as("%s on [%s]", kind, visible(value)).isEqualTo(!kind.accepts(value));
    }

    @Test
    @DisplayName("the corpus separates accepted from rejected for every guard kind")
    void discriminatingValues_produceBothVerdictsForEveryGuardKind() {
        // Without this, agreement could hold vacuously — a guard that rejected everything, or a corpus
        // that only held values every guard accepts, would pass the test above.
        for (var kind : GuardKind.values()) {
            var accepted = discriminatingValues().filter(kind::accepts).toList();
            assertThat(accepted).as("%s accepts nothing in the corpus", kind).isNotEmpty();
            assertThat(accepted).as("%s accepts everything in the corpus", kind).hasSizeLessThan((int)
                    discriminatingValues().count());
        }
    }

    @Test
    @DisplayName("a NULL is never a violation, in either engine")
    void nullValue_isNeverAViolation() throws SQLException {
        insertOnly(null);

        for (var kind : GuardKind.values()) {
            assertThat(duckDbRejects(kind)).as("%s on NULL", kind).isFalse();
        }
    }

    private static void insertOnly(String value) throws SQLException {
        try (var statement = connection.createStatement()) {
            statement.execute("CREATE OR REPLACE TABLE guard_probe (v VARCHAR)");
        }
        try (var insert = connection.prepareStatement("INSERT INTO guard_probe VALUES (?)")) {
            insert.setString(1, value);
            insert.execute();
        }
    }

    /** Runs the generated guard query and reports whether it counted the single row as a violation. */
    private static boolean duckDbRejects(GuardKind kind) throws SQLException {
        var guardCheckSql = DuckDbDirectPlanCompiler.guardCheckSql(planGuarding(kind), VIEW_SQL, 0);

        try (var statement = connection.createStatement();
                var resultSet = statement.executeQuery(guardCheckSql)) {
            resultSet.next();
            return resultSet.getLong(1) == 1L;
        }
    }

    private static DirectPlan planGuarding(GuardKind kind) {
        return new DirectPlan(
                new TermRecipe.ConstantIri("http://example.org/s"),
                List.of(new PomBranch(
                        new TermRecipe.ConstantIri("http://example.org/p"),
                        new TermRecipe.ReferenceLiteral("v", Optional.empty(), Optional.empty()),
                        Optional.empty(),
                        Set.of("v"),
                        Set.of())),
                DedupPlan.NONE,
                List.of(new Guard(kind, "v")),
                OutputFormat.NTRIPLES);
    }

    private static String visible(String value) {
        var rendered = new StringBuilder();
        value.codePoints()
                .forEach(codePoint -> rendered.append(
                        codePoint < 0x20 || codePoint == 0x7F
                                ? "<%02X>".formatted(codePoint)
                                : new String(Character.toChars(codePoint))));
        return rendered.toString();
    }
}
