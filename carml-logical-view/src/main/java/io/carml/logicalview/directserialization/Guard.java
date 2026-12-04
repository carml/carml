package io.carml.logicalview.directserialization;

import java.util.Objects;

/**
 * A {@link GuardKind} to check against one field. A plan is only usable once every one of its guards
 * holds for every row.
 */
public record Guard(GuardKind kind, String fieldName) {

    public Guard {
        Objects.requireNonNull(kind, "kind must not be null");
        Objects.requireNonNull(fieldName, "fieldName must not be null");
    }
}
