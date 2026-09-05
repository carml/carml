package io.carml.logicalview.duckdb;

import io.carml.logicalsourceresolver.sourceresolver.SourceResolverException;
import io.carml.logicalview.directserialization.DirectPlanSetResult;
import io.carml.logicalview.directserialization.DirectSerializationOutcome;
import io.carml.logicalview.directserialization.DirectSerializationPlanner;
import io.carml.logicalview.directserialization.DirectSerializationRequest;
import io.carml.logicalview.directserialization.FieldKind;
import io.carml.logicalview.directserialization.FieldTypeOracle;
import io.carml.logicalview.directserialization.OutputFormat;
import java.nio.file.Path;
import java.sql.Connection;
import java.util.List;
import java.util.Map;
import java.util.stream.IntStream;
import lombok.AccessLevel;
import lombok.NoArgsConstructor;
import lombok.extern.slf4j.Slf4j;

/**
 * Plans and runs a whole mapping set through DuckDB alone, on the factory's own connection.
 *
 * <p>Each view is compiled here rather than reused from a per-view evaluator, because the planner
 * needs to know what every field holds and the compiled view's schema is the only place that says so.
 *
 * <p>A view DuckDB cannot compile is refused, not raised. The caller can always do without this path,
 * so falling back costs a slower run where failing costs the run. A defect in CARML's own plan
 * construction still propagates; the engine boundary catches the rest.
 */
@Slf4j
@NoArgsConstructor(access = AccessLevel.PRIVATE)
final class DuckDbDirectSerialization {

    /** The planner never rejects a {@code VARCHAR} field, which is what makes this a shape-only pass. */
    private static final FieldTypeOracle ALL_FIELDS_VARCHAR = fieldName -> FieldKind.VARCHAR;

    /**
     * @param duckdbConn the factory's base connection, which this has to itself. It runs before any
     *     evaluator is matched, and DuckDB JDBC connections are single-threaded.
     * @throws IllegalArgumentException if {@code requests} is empty. That is a caller defect, not a run
     *     with nothing to do: the mapper refuses a mapping set with no executable TriplesMap earlier.
     */
    static DirectSerializationOutcome trySerializeToFile(
            Connection duckdbConn,
            DuckDbCompileContext compileContext,
            List<DirectSerializationRequest> requests,
            OutputFormat format,
            boolean globalDedupRequired,
            Path outputPath) {

        if (requests.isEmpty()) {
            throw new IllegalArgumentException("Direct serialization needs at least one mapping to serialize");
        }

        // Shape first. A mapping refused even when every field is assumed to be a plain string is
        // refused for reasons no schema can change. Answering that before compiling keeps a
        // RefObjectMap mapping from creating source tables and binding them with DESCRIBE, only to
        // reach a verdict that was already available.
        var shapeResult = DirectSerializationPlanner.create()
                .planAll(
                        requests.stream()
                                .map(request -> request.toPlanRequest(format, ALL_FIELDS_VARCHAR))
                                .toList(),
                        globalDedupRequired);
        if (!shapeResult.isFullyEligible()) {
            return new DirectSerializationOutcome.Ineligible(shapeResult.allIneligibilities());
        }

        List<String> viewSqls;
        try {
            viewSqls = requests.stream()
                    .map(request -> compileContext.compile(request.effectiveView(), request.evaluationContext()))
                    .toList();
        } catch (UnsupportedOperationException | SourceResolverException e) {
            // The same shapes the factory declines to match on, refused for the same reason: the
            // reactive evaluator handles them, and it is the one that will.
            return new DirectSerializationOutcome.Refused(
                    "the in-process database cannot compile every view of this run: %s".formatted(e.getMessage()));
        }

        // Read once for the planner and the executor's check both. DESCRIBE binds the source, so
        // asking twice fetches or sniffs twice for a view whose source is remote.
        var columnTypes = viewSqls.stream()
                .map(viewSql -> DuckDbViewColumnTypes.describe(duckdbConn, viewSql))
                .toList();

        var planResult = plan(requests, columnTypes, format, globalDedupRequired);
        if (!planResult.isFullyEligible()) {
            return new DirectSerializationOutcome.Ineligible(planResult.allIneligibilities());
        }

        return DuckDbDirectSerializationExecutor.execute(
                duckdbConn, planResult.directPlans(), viewSqls, columnTypes, outputPath);
    }

    private static DirectPlanSetResult plan(
            List<DirectSerializationRequest> requests,
            List<Map<String, String>> columnTypes,
            OutputFormat format,
            boolean globalDedupRequired) {

        var planRequests = IntStream.range(0, requests.size())
                .mapToObj(index ->
                        requests.get(index).toPlanRequest(format, DuckDbViewColumnTypes.oracle(columnTypes.get(index))))
                .toList();

        return DirectSerializationPlanner.create().planAll(planRequests, globalDedupRequired);
    }
}
