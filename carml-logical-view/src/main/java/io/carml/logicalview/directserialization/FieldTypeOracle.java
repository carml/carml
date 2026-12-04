package io.carml.logicalview.directserialization;

/**
 * Answers what a view field holds, so the planner can decide eligibility without a database
 * connection.
 *
 * <p>{@link FieldKind#VARCHAR} is an assertion about the whole column: single-valued (never a list),
 * and carrying no natural datatype. A field whose values reach a term as a collection must not be
 * reported as {@code VARCHAR} — the direct path emits one line per row and cannot fan out.
 */
@FunctionalInterface
public interface FieldTypeOracle {

    FieldKind kindOf(String fieldName);

    /** Nothing is known about any field, so nothing that depends on a field type is eligible. */
    static FieldTypeOracle unknown() {
        return fieldName -> FieldKind.UNKNOWN;
    }
}
