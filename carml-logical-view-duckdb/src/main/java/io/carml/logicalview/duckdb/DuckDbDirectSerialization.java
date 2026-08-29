package io.carml.logicalview.duckdb;

import io.carml.logicalsourceresolver.sourceresolver.SourceResolverException;
import io.carml.logicalview.directserialization.DirectPlanSetResult;
import io.carml.logicalview.directserialization.DirectSerializationOutcome;
import io.carml.logicalview.directserialization.DirectSerializationPlanner;
import io.carml.logicalview.directserialization.DirectSerializationRequest;
import io.carml.logicalview.directserialization.OutputFormat;
import java.nio.file.Path;
import java.sql.Connection;
import java.util.List;
import java.util.stream.IntStream;
import lombok.AccessLevel;
import lombok.NoArgsConstructor;
import lombok.extern.slf4j.Slf4j;

/**
 * Plans and runs a whole mapping set through DuckDB alone, on the factory's own connection.
 *
 * <p>Compiling each view here rather than reusing a per-view evaluator is what makes the field types
 * knowable: the planner has to be told what every field holds, and the compiled view's schema is the
 * only place that answer exists.
 *
 * <p>A view DuckDB cannot compile is reported as a refusal rather than raised — the caller can always
 * do without this path, so falling back costs a slower run while failing costs the run. A defect in
 * CARML's own plan construction is not covered by that and still propagates; the engine boundary
 * holds the net for everything else.
 */
@Slf4j
@NoArgsConstructor(access = AccessLevel.PRIVATE)
final class DuckDbDirectSerialization {

    /**
     * @param duckdbConn the factory's base connection, which direct serialization has to itself: it
     *     runs before any evaluator is matched, and DuckDB JDBC connections are single-threaded
     * @throws IllegalArgumentException if {@code requests} is empty, which is a caller defect rather
     *     than a run with nothing to do — the mapper refuses a mapping set with no executable
     *     TriplesMap long before this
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

        var planResult = plan(duckdbConn, requests, viewSqls, format, globalDedupRequired);
        if (!planResult.isFullyEligible()) {
            return new DirectSerializationOutcome.Ineligible(planResult.allIneligibilities());
        }

        return DuckDbDirectSerializationExecutor.execute(duckdbConn, planResult.directPlans(), viewSqls, outputPath);
    }

    private static DirectPlanSetResult plan(
            Connection duckdbConn,
            List<DirectSerializationRequest> requests,
            List<String> viewSqls,
            OutputFormat format,
            boolean globalDedupRequired) {

        var planRequests = IntStream.range(0, requests.size())
                .mapToObj(index -> {
                    var columnTypes = DuckDbViewColumnTypes.describe(duckdbConn, viewSqls.get(index));
                    return requests.get(index).toPlanRequest(format, DuckDbViewColumnTypes.oracle(columnTypes));
                })
                .toList();

        return DirectSerializationPlanner.create().planAll(planRequests, globalDedupRequired);
    }
}
