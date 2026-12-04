package io.carml.logicalview.directserialization;

import io.carml.logicalview.EvaluationContext;
import io.carml.model.LogicalView;
import io.carml.model.PredicateObjectMap;
import io.carml.model.TriplesMap;
import java.util.Collection;
import java.util.List;
import java.util.Objects;

/**
 * One mapping put to the planner.
 *
 * <p>{@code predicateObjectMaps} is the subset actually evaluated for this mapping, which is
 * narrower than the TriplesMap's own set once a view has been decomposed; {@code emitsClassTriples}
 * says whether this is the decomposition group that emits {@code rdf:type} statements, so a
 * decomposed mapping does not plan them twice.
 */
public record DirectPlanRequest(
        TriplesMap triplesMap,
        LogicalView effectiveView,
        EvaluationContext evaluationContext,
        Collection<PredicateObjectMap> predicateObjectMaps,
        OutputFormat format,
        FieldTypeOracle fieldTypeOracle,
        boolean emitsClassTriples) {

    public DirectPlanRequest {
        Objects.requireNonNull(triplesMap, "triplesMap must not be null");
        Objects.requireNonNull(effectiveView, "effectiveView must not be null");
        Objects.requireNonNull(evaluationContext, "evaluationContext must not be null");
        Objects.requireNonNull(format, "format must not be null");
        Objects.requireNonNull(fieldTypeOracle, "fieldTypeOracle must not be null");
        predicateObjectMaps = List.copyOf(predicateObjectMaps);
    }
}
