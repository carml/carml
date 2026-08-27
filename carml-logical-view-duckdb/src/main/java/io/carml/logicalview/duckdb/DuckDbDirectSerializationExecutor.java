package io.carml.logicalview.duckdb;

import static io.carml.logicalview.duckdb.DuckDbSourceStrategy.TYPE_SUFFIX;

import io.carml.logicalview.directserialization.DirectPlan;
import io.carml.logicalview.directserialization.OutputFormat;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import lombok.AccessLevel;
import lombok.NoArgsConstructor;
import lombok.extern.slf4j.Slf4j;

/**
 * Runs a {@link DirectPlan} against DuckDB: checks the plan's guards against the data, and on
 * success writes the mapping's statements with a single {@code COPY TO}.
 *
 * <p>Preconditions come first and the guards second, each before anything is written, because a
 * {@code COPY TO} that has already written a file cannot be taken back. The precondition check is a
 * {@code DESCRIBE}, which binds without reading rows; the guard check is one aggregate pass. A plan
 * carrying no guards therefore reads the data exactly once.
 *
 * <p><strong>Thread safety:</strong> stateless, but the {@link Connection} must not be shared with
 * concurrent callers — DuckDB JDBC connections are single-threaded, the same discipline
 * {@link DuckDbLogicalViewEvaluator} follows.
 */
@Slf4j
@NoArgsConstructor(access = AccessLevel.PRIVATE)
public final class DuckDbDirectSerializationExecutor {

    private static final String VARCHAR_TYPE = "VARCHAR";

    /**
     * Executes one plan.
     *
     * @param duckdbConn the DuckDB JDBC connection, not shared with other threads
     * @param plan the plan to execute
     * @param viewSql the compiled view query the plan's fields are read from
     * @param outputPath the file to write, left untouched unless the outcome is
     *     {@link DirectSerializationOutcome.Written}
     * @return what came of it — see {@link DirectSerializationOutcome}
     * @throws IllegalArgumentException if the plan's format cannot be produced, or the plan asks for
     *     deduplication
     * @throws DuckDbDirectSerializationException if DuckDB rejects one of the queries
     */
    public static DirectSerializationOutcome execute(
            Connection duckdbConn, DirectPlan plan, String viewSql, Path outputPath) {
        Objects.requireNonNull(duckdbConn, "duckdbConn must not be null");
        Objects.requireNonNull(plan, "plan must not be null");
        Objects.requireNonNull(viewSql, "viewSql must not be null");
        Objects.requireNonNull(outputPath, "outputPath must not be null");

        var rdfFormat = rdfFormatOf(plan.format());
        requireFormatCarriesThePlansGraphs(plan);
        // Built before the data is touched, so a plan the compiler refuses costs no query.
        var termSql = DuckDbDirectPlanCompiler.termSql(plan, viewSql);

        var unmetPrecondition = findUnmetPrecondition(duckdbConn, plan, viewSql);
        if (unmetPrecondition.isPresent()) {
            return unmetPrecondition.get();
        }

        var violation = findGuardViolation(duckdbConn, plan, viewSql);
        if (violation.isPresent()) {
            return violation.get();
        }

        var statementCount = DuckDbDirectSerializer.serialize(duckdbConn, termSql, rdfFormat, outputPath);
        LOG.debug("Direct serialization wrote {} statements to [{}]", statementCount, outputPath);
        return new DirectSerializationOutcome.Written(statementCount);
    }

    private static String rdfFormatOf(OutputFormat format) {
        return switch (format) {
            case NTRIPLES -> DuckDbDirectSerializer.FORMAT_NTRIPLES;
            case NQUADS -> DuckDbDirectSerializer.FORMAT_NQUADS;
            case OTHER ->
                throw new IllegalArgumentException(
                        "Direct serialization produces N-Triples or N-Quads, not %s".formatted(format));
        };
    }

    /**
     * The planner refuses a named graph map for N-Triples output, so a plan cannot legitimately hold both
     * — but a plan built by hand can, and serializing it would drop every graph term while reporting the
     * statements as written.
     */
    private static void requireFormatCarriesThePlansGraphs(DirectPlan plan) {
        if (plan.format() == OutputFormat.NTRIPLES
                && plan.branches().stream().anyMatch(branch -> branch.graph().isPresent())) {
            throw new IllegalArgumentException(
                    "The plan produces graph terms, which %s cannot carry".formatted(plan.format()));
        }
    }

    /**
     * Refuses a plan whose fields are not the plain string columns it assumed.
     *
     * <p>Two ways a field can fail that, and one {@code DESCRIBE} answers both: the value column may
     * carry a type of its own, or the view may project a type companion for it — which is what the
     * evaluator resolves a natural datatype from, and a natural datatype means canonicalization that
     * SQL concatenation does not reproduce. Both were measured: a Parquet {@code INTEGER} column shows
     * up in the first form only, and a JSON number in the second only, so neither check subsumes the
     * other.
     *
     * <p>This is not a return of the term-type probe that this class used to run. That one inspected
     * columns the generated SQL produces itself, which is why discovering them at runtime was a smell.
     * This inspects the <em>source view's</em> schema, which no amount of static analysis here can know.
     */
    private static Optional<DirectSerializationOutcome> findUnmetPrecondition(
            Connection duckdbConn, DirectPlan plan, String viewSql) {
        var referencedFields = referencedFields(plan);
        if (referencedFields.isEmpty()) {
            return Optional.empty();
        }

        var columnTypes = describeColumnTypes(duckdbConn, viewSql);
        for (var fieldName : referencedFields) {
            var reason = unmetReason(fieldName, columnTypes);
            if (reason.isPresent()) {
                LOG.debug("Direct serialization not taken: {}", reason.get());
                return Optional.of(new DirectSerializationOutcome.Refused(reason.get()));
            }
        }
        return Optional.empty();
    }

    private static Optional<String> unmetReason(String fieldName, Map<String, String> columnTypes) {
        var columnType = columnTypes.get(fieldName);
        if (columnType == null) {
            return Optional.of("the view projects no column for field '%s'".formatted(fieldName));
        }
        if (!VARCHAR_TYPE.equals(columnType)) {
            return Optional.of("field '%s' is a %s column, not VARCHAR".formatted(fieldName, columnType));
        }
        if (columnTypes.containsKey(fieldName + TYPE_SUFFIX)) {
            return Optional.of("field '%s' carries a type companion, so its values may have a natural datatype"
                    .formatted(fieldName));
        }
        return Optional.empty();
    }

    /** Every field any recipe of the plan reads, subject and graphs included. */
    private static Set<String> referencedFields(DirectPlan plan) {
        return Stream.concat(
                        plan.subject().referencedFields().stream(),
                        plan.branches().stream()
                                .flatMap(branch -> Stream.concat(
                                        Stream.concat(
                                                branch.predicate().referencedFields().stream(),
                                                branch.object().referencedFields().stream()),
                                        branch.graph().stream().flatMap(graph -> graph.referencedFields().stream()))))
                .collect(Collectors.toCollection(LinkedHashSet::new));
    }

    /** Column name to declared type, via {@code DESCRIBE}, which binds the query without running it. */
    @SuppressWarnings("java:S2077") // the query is generated by DuckDbViewCompiler, not user input
    private static Map<String, String> describeColumnTypes(Connection duckdbConn, String viewSql) {
        var columnTypes = new LinkedHashMap<String, String>();

        try (var statement = duckdbConn.createStatement();
                var resultSet = statement.executeQuery("DESCRIBE %s".formatted(viewSql))) {
            while (resultSet.next()) {
                columnTypes.put(resultSet.getString(1), resultSet.getString(2));
            }
        } catch (SQLException e) {
            throw new DuckDbDirectSerializationException("Failed to inspect the schema of the compiled view", e);
        }
        return columnTypes;
    }

    private static Optional<DirectSerializationOutcome.GuardViolated> findGuardViolation(
            Connection duckdbConn, DirectPlan plan, String viewSql) {
        var guards = plan.guards();
        if (guards.isEmpty()) {
            return Optional.empty();
        }

        var offendingRowCounts = countGuardViolations(duckdbConn, plan, viewSql);
        var violated = IntStream.range(0, guards.size())
                .filter(index -> offendingRowCounts.get(index) > 0)
                .mapToObj(index ->
                        new DirectSerializationOutcome.GuardViolated(guards.get(index), offendingRowCounts.get(index)))
                .toList();

        violated.forEach(guardViolated -> LOG.debug(
                "Guard {} on field '{}' is violated by {} row(s); direct serialization not taken",
                guardViolated.guard().kind(),
                guardViolated.guard().fieldName(),
                guardViolated.offendingRowCount()));

        return violated.stream().findFirst();
    }

    @SuppressWarnings("java:S2077") // SQL is generated from the plan by DuckDbDirectPlanCompiler, not from user input
    private static List<Long> countGuardViolations(Connection duckdbConn, DirectPlan plan, String viewSql) {
        var guardCheckSql = DuckDbDirectPlanCompiler.guardCheckSql(plan, viewSql);
        var counts = new ArrayList<Long>(plan.guards().size());

        try (var statement = duckdbConn.createStatement();
                var resultSet = statement.executeQuery(guardCheckSql)) {
            if (!resultSet.next()) {
                throw new IllegalStateException(
                        "The guard aggregate returned no row, which an aggregate without GROUP BY cannot do");
            }
            for (var column = 1; column <= plan.guards().size(); column++) {
                counts.add(resultSet.getLong(column));
            }
        } catch (SQLException e) {
            throw new DuckDbDirectSerializationException(
                    "Failed to check the direct serialization plan's guards against the data", e);
        }
        return List.copyOf(counts);
    }
}
