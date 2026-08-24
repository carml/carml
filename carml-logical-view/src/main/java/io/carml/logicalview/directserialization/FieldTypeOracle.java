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

    /**
     * Reports every field as {@link FieldKind#VARCHAR}. This is an assertion by the caller, not a
     * fact about any source: a view's index and join keys acquire a datatype even where the source
     * columns are all strings, so a real oracle has to answer per field.
     */
    static FieldTypeOracle allVarchar() {
        return fieldName -> FieldKind.VARCHAR;
    }

    /** Nothing is known about any field, so nothing that depends on a field type is eligible. */
    static FieldTypeOracle unknown() {
        return fieldName -> FieldKind.UNKNOWN;
    }
}
