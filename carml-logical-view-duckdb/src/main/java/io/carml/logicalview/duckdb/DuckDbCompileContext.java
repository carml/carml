package io.carml.logicalview.duckdb;

import io.carml.logicalview.EvaluationContext;
import io.carml.model.LogicalView;
import io.carml.model.Mapping;
import java.util.function.UnaryOperator;

/**
 * The caches and mapping context a view has to be compiled with. Passing fewer of them does not
 * produce a slower compile but a different one: source paths anchored on the mapping directory, and
 * URL-resolvable sources, do not resolve at all without them.
 */
record DuckDbCompileContext(
        UnaryOperator<String> sourceTableResolver,
        DuckDbDatabaseAttacher databaseAttacher,
        JsonNdjsonTranscodeCache ndjsonTranscodeCache,
        DuckDbHttpSourceCache httpSourceCache,
        Mapping mapping) {

    String compile(LogicalView view, EvaluationContext evaluationContext) {
        return DuckDbViewCompiler.compile(
                        view,
                        evaluationContext,
                        sourceTableResolver,
                        databaseAttacher,
                        ndjsonTranscodeCache,
                        mapping,
                        httpSourceCache)
                .sql();
    }
}
