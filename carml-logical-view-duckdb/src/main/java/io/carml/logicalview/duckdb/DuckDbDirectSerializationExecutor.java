package io.carml.logicalview.duckdb;

import io.carml.logicalview.directserialization.DirectPlan;
import io.carml.logicalview.directserialization.DirectSerializationOutcome;
import io.carml.logicalview.directserialization.OutputFormat;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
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
 * Runs a set of {@link DirectPlan}s against DuckDB: checks every plan's preconditions and guards
 * against the data, and only then writes the whole set's statements with a single {@code COPY TO}.
 *
 * <p>Everything that can refuse comes first. A {@code COPY TO} that has already written a file
 * cannot be taken back, and the set is all-or-nothing, so a plan refused late would leave the output
 * holding only the other plans' statements. The precondition check is a {@code DESCRIBE}, which binds
 * without reading rows. The guard check is one aggregate pass per guarded plan. A set carrying no
 * guards therefore reads each view exactly once.
 *
 * <p><strong>Thread safety:</strong> stateless, but the {@link Connection} must not be shared with
 * concurrent callers. DuckDB JDBC connections are single-threaded, the same discipline
 * {@link DuckDbLogicalViewEvaluator} follows.
 */
@Slf4j
@NoArgsConstructor(access = AccessLevel.PRIVATE)
public final class DuckDbDirectSerializationExecutor {

    /**
     * Executes one plan.
     *
     * @see #execute(Connection, List, List, Path)
     */
    public static DirectSerializationOutcome execute(
            Connection duckdbConn, DirectPlan plan, String viewSql, Path outputPath) {
        Objects.requireNonNull(plan, "plan must not be null");
        Objects.requireNonNull(viewSql, "viewSql must not be null");
        return execute(duckdbConn, List.of(plan), List.of(viewSql), outputPath);
    }

    /**
     * Executes a whole set of plans into one output file.
     *
     * @param duckdbConn the DuckDB JDBC connection, not shared with other threads
     * @param plans the plans to execute, which must together be the whole output
     * @param viewSqls the compiled view query per plan, positionally
     * @param outputPath the file to write, left untouched unless the outcome is
     *     {@link DirectSerializationOutcome.Written}
     * @return what came of it, as a {@link DirectSerializationOutcome}
     * @throws IllegalArgumentException if the plans disagree on the output format, if the lists
     *     disagree in size or are empty, if a plan's format cannot be produced, or if a plan asks for
     *     deduplication
     * @throws DuckDbDirectSerializationException if DuckDB rejects one of the queries
     */
    public static DirectSerializationOutcome execute(
            Connection duckdbConn, List<DirectPlan> plans, List<String> viewSqls, Path outputPath) {
        Objects.requireNonNull(duckdbConn, "duckdbConn must not be null");
        Objects.requireNonNull(viewSqls, "viewSqls must not be null");
        return execute(duckdbConn, plans, viewSqls, null, outputPath);
    }

    /**
     * As {@link #execute(Connection, List, List, Path)}, reusing a schema the caller has already read.
     * The check still runs: what it guards against is a plan built on an oracle from somewhere else.
     *
     * @param columnTypes the schema per plan, positionally, or {@code null} to read it here
     */
    static DirectSerializationOutcome execute(
            Connection duckdbConn,
            List<DirectPlan> plans,
            List<String> viewSqls,
            List<Map<String, String>> columnTypes,
            Path outputPath) {
        Objects.requireNonNull(duckdbConn, "duckdbConn must not be null");
        Objects.requireNonNull(plans, "plans must not be null");
        Objects.requireNonNull(viewSqls, "viewSqls must not be null");
        Objects.requireNonNull(outputPath, "outputPath must not be null");
        if (columnTypes != null && columnTypes.size() != plans.size()) {
            throw new IllegalArgumentException("columnTypes must carry one schema per plan, or be absent");
        }

        var format = requireHomogeneousFormat(plans);
        var rdfFormat = rdfFormatOf(format);
        plans.forEach(DuckDbDirectSerializationExecutor::requireFormatCarriesThePlansGraphs);
        // Built before the data is touched, so a plan the compiler refuses costs no query.
        var termSql = DuckDbDirectPlanCompiler.termSql(plans, viewSqls);

        var unmetPrecondition = IntStream.range(0, plans.size())
                .mapToObj(index -> findUnmetPrecondition(
                        duckdbConn,
                        plans.get(index),
                        viewSqls.get(index),
                        columnTypes == null ? null : columnTypes.get(index)))
                .flatMap(Optional::stream)
                .findFirst();
        if (unmetPrecondition.isPresent()) {
            return unmetPrecondition.get();
        }

        var violation = IntStream.range(0, plans.size())
                .mapToObj(index -> findGuardViolation(duckdbConn, plans.get(index), viewSqls.get(index), index))
                .flatMap(Optional::stream)
                .findFirst();
        if (violation.isPresent()) {
            return violation.get();
        }

        var statementCount = DuckDbDirectSerializer.serialize(duckdbConn, termSql, rdfFormat, outputPath);
        LOG.debug(
                "Direct serialization wrote {} statements for {} mapping(s) to [{}]",
                statementCount,
                plans.size(),
                outputPath);
        return new DirectSerializationOutcome.Written(statementCount);
    }

    /**
     * One {@code COPY} writes one file in one serialization, so a set whose plans were made for
     * different ones has no single answer — and the mismatch would silently drop graph terms.
     */
    private static OutputFormat requireHomogeneousFormat(List<DirectPlan> plans) {
        var formats = plans.stream().map(DirectPlan::format).collect(Collectors.toCollection(LinkedHashSet::new));
        if (formats.size() != 1) {
            throw new IllegalArgumentException(
                    "Every plan of a run must carry the same output format, but got %s".formatted(formats));
        }
        return formats.iterator().next();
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
     * <p>It inspects the <em>source view's</em> schema, which the plan can only have taken on trust.
     * It does not inspect the contract columns the generated SQL produces itself.
     */
    private static Optional<DirectSerializationOutcome> findUnmetPrecondition(
            Connection duckdbConn, DirectPlan plan, String viewSql, Map<String, String> knownColumnTypes) {
        var referencedFields = referencedFields(plan);
        if (referencedFields.isEmpty()) {
            return Optional.empty();
        }

        var columnTypes =
                knownColumnTypes != null ? knownColumnTypes : DuckDbViewColumnTypes.describe(duckdbConn, viewSql);
        for (var fieldName : referencedFields) {
            var reason = DuckDbViewColumnTypes.unmetReason(fieldName, columnTypes);
            if (reason.isPresent()) {
                LOG.debug("Direct serialization not taken: {}", reason.get());
                return Optional.of(new DirectSerializationOutcome.Refused(reason.get()));
            }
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

    private static Optional<DirectSerializationOutcome.GuardViolated> findGuardViolation(
            Connection duckdbConn, DirectPlan plan, String viewSql, int index) {
        var guards = plan.guards();
        if (guards.isEmpty()) {
            return Optional.empty();
        }

        var offendingRowCounts = countGuardViolations(duckdbConn, plan, viewSql, index);
        var violated = IntStream.range(0, guards.size())
                .filter(guardIndex -> offendingRowCounts.get(guardIndex) > 0)
                .mapToObj(guardIndex -> new DirectSerializationOutcome.GuardViolated(
                        guards.get(guardIndex), offendingRowCounts.get(guardIndex)))
                .toList();

        violated.forEach(guardViolated -> LOG.debug(
                "Guard {} on field '{}' is violated by {} row(s); direct serialization not taken",
                guardViolated.guard().kind(),
                guardViolated.guard().fieldName(),
                guardViolated.offendingRowCount()));

        return violated.stream().findFirst();
    }

    @SuppressWarnings("java:S2077") // SQL is generated from the plan by DuckDbDirectPlanCompiler, not from user input
    private static List<Long> countGuardViolations(Connection duckdbConn, DirectPlan plan, String viewSql, int index) {
        var guardCheckSql = DuckDbDirectPlanCompiler.guardCheckSql(plan, viewSql, index);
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
