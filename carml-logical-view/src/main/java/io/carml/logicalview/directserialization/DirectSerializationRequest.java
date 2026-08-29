package io.carml.logicalview.directserialization;

import io.carml.logicalview.EvaluationContext;
import io.carml.model.LogicalView;
import io.carml.model.PredicateObjectMap;
import io.carml.model.TriplesMap;
import java.util.Collection;
import java.util.List;
import java.util.Objects;

/**
 * One mapping put to a {@link DirectSerializationCapability}.
 *
 * <p>The same input as {@link DirectPlanRequest} minus the two things only the capability can supply:
 * the field types, which it reads from the compiled view, and the output format, which is one
 * property of the run rather than of a mapping.
 *
 * <p>{@code predicateObjectMaps} is the subset actually evaluated for this mapping, which is
 * narrower than the TriplesMap's own set once a view has been decomposed; {@code emitsClassTriples}
 * says whether this is the decomposition group that emits {@code rdf:type} statements, so a
 * decomposed mapping does not plan them twice.
 */
public record DirectSerializationRequest(
        TriplesMap triplesMap,
        LogicalView effectiveView,
        EvaluationContext evaluationContext,
        Collection<PredicateObjectMap> predicateObjectMaps,
        boolean emitsClassTriples) {

    public DirectSerializationRequest {
        Objects.requireNonNull(triplesMap, "triplesMap must not be null");
        Objects.requireNonNull(effectiveView, "effectiveView must not be null");
        Objects.requireNonNull(evaluationContext, "evaluationContext must not be null");
        predicateObjectMaps = List.copyOf(predicateObjectMaps);
    }

    public DirectPlanRequest toPlanRequest(OutputFormat format, FieldTypeOracle fieldTypeOracle) {
        return new DirectPlanRequest(
                triplesMap,
                effectiveView,
                evaluationContext,
                predicateObjectMaps,
                format,
                fieldTypeOracle,
                emitsClassTriples);
    }
}
