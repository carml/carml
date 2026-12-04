package io.carml.logicalview;

import static java.util.stream.Collectors.toUnmodifiableSet;

import io.carml.model.Field;
import io.carml.model.ForeignKeyAnnotation;
import io.carml.model.InclusionAnnotation;
import io.carml.model.Join;
import io.carml.model.LogicalView;
import io.carml.model.LogicalViewJoin;
import io.carml.model.NotNullAnnotation;
import io.carml.model.StructuralAnnotation;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.stream.IntStream;

/**
 * Decides which join rewrites the structural annotations make safe. All logical view evaluators use
 * these rules.
 */
public final class JoinAnnotations {

    private JoinAnnotations() {}

    /**
     * Returns true if a left join gives the same rows as an inner join. This is true only if each
     * child row has a parent match. The child view must have both of these annotations:
     *
     * <ul>
     *   <li>a not-null annotation on all child join fields,
     *   <li>a foreign key or inclusion annotation from the child join fields to the parent join fields.
     * </ul>
     *
     * <p>A not-null annotation alone is not sufficient. A child join field can have a value that no
     * parent row has.
     *
     * <p>The field pairs of the annotation must be equal to the field pairs of the join conditions. A
     * join condition that is not a reference never qualifies.
     */
    public static boolean isLeftToInnerConvertible(LogicalViewJoin join, Set<StructuralAnnotation> childAnnotations) {
        var conditionPairs = referencePairs(join.getJoinConditions());
        return !conditionPairs.isEmpty()
                && childAnnotations != null
                && childKeysNotNull(conditionPairs, childAnnotations)
                && childAnnotations.stream()
                        .anyMatch(annotation ->
                                coversJoin(annotation, true, join.getParentLogicalView(), conditionPairs));
    }

    /**
     * Returns true if the annotations show that the child rows stay the same when the join is
     * removed. The caller must also make sure that the mapping uses no field of the join.
     *
     * <ul>
     *   <li>A left join needs a foreign key annotation on the join field pairs. Then each child row
     *       has at most one parent row, and the join adds no rows.
     *   <li>An inner join also needs a not-null annotation on the child join fields. Without it, the
     *       inner join removes child rows that have no value in a child join field.
     * </ul>
     *
     * <p>An inclusion annotation does not qualify. It allows more than one parent row for each child
     * row.
     */
    public static boolean isRemovable(
            LogicalViewJoin join, boolean innerJoin, Set<StructuralAnnotation> childAnnotations) {
        return isForeignKeyJoin(join, childAnnotations)
                && (!innerJoin || childKeysNotNull(referencePairs(join.getJoinConditions()), childAnnotations));
    }

    /**
     * Returns true if a foreign key annotation on the child view maps exactly the join field pairs.
     * Then each child row has at most one parent row, and the child join fields determine the fields
     * of the join.
     */
    public static boolean isForeignKeyJoin(LogicalViewJoin join, Set<StructuralAnnotation> childAnnotations) {
        return childAnnotations != null
                && childAnnotations.stream()
                        .filter(ForeignKeyAnnotation.class::isInstance)
                        .map(ForeignKeyAnnotation.class::cast)
                        .anyMatch(fk -> isForeignKeyJoin(join, fk));
    }

    /** Returns true if this foreign key annotation maps exactly the join field pairs. */
    public static boolean isForeignKeyJoin(LogicalViewJoin join, ForeignKeyAnnotation foreignKey) {
        var conditionPairs = referencePairs(join.getJoinConditions());
        return !conditionPairs.isEmpty() && coversJoin(foreignKey, false, join.getParentLogicalView(), conditionPairs);
    }

    private static boolean childKeysNotNull(
            Set<Map.Entry<String, String>> conditionPairs, Set<StructuralAnnotation> childAnnotations) {
        var notNullFields = childAnnotations.stream()
                .filter(NotNullAnnotation.class::isInstance)
                .flatMap(annotation -> fieldNames(annotation.getOnFields()).stream())
                .collect(toUnmodifiableSet());
        return conditionPairs.stream().map(Map.Entry::getKey).allMatch(notNullFields::contains);
    }

    private static boolean coversJoin(
            StructuralAnnotation annotation,
            boolean acceptInclusion,
            LogicalView parentView,
            Set<Map.Entry<String, String>> conditionPairs) {
        return switch (annotation) {
            case ForeignKeyAnnotation fk ->
                coversJoin(fk.getTargetView(), fk.getOnFields(), fk.getTargetFields(), parentView, conditionPairs);
            case InclusionAnnotation inclusion
            when acceptInclusion ->
                coversJoin(
                        inclusion.getTargetView(),
                        inclusion.getOnFields(),
                        inclusion.getTargetFields(),
                        parentView,
                        conditionPairs);
            default -> false;
        };
    }

    private static boolean coversJoin(
            LogicalView targetView,
            List<Field> onFields,
            List<Field> targetFields,
            LogicalView parentView,
            Set<Map.Entry<String, String>> conditionPairs) {
        if (targetView != parentView
                || onFields == null
                || targetFields == null
                || onFields.size() != targetFields.size()) {
            return false;
        }
        var onNames = onFields.stream().map(Field::getFieldName).toList();
        var targetNames = targetFields.stream().map(Field::getFieldName).toList();
        // A field without rml:fieldName does not match a join field
        if (onNames.contains(null) || targetNames.contains(null)) {
            return false;
        }
        var annotationPairs = IntStream.range(0, onNames.size())
                .mapToObj(i -> Map.entry(onNames.get(i), targetNames.get(i)))
                .collect(toUnmodifiableSet());
        return annotationPairs.equals(conditionPairs);
    }

    private static Set<Map.Entry<String, String>> referencePairs(Set<Join> conditions) {
        if (conditions == null
                || conditions.stream()
                        .anyMatch(condition -> condition.getChildMap().getReference() == null
                                || condition.getParentMap().getReference() == null)) {
            return Set.of();
        }
        return conditions.stream()
                .map(condition -> Map.entry(
                        condition.getChildMap().getReference(),
                        condition.getParentMap().getReference()))
                .collect(toUnmodifiableSet());
    }

    private static Set<String> fieldNames(List<Field> fields) {
        return fields == null
                ? Set.of()
                : fields.stream()
                        .map(Field::getFieldName)
                        .filter(Objects::nonNull)
                        .collect(toUnmodifiableSet());
    }
}
