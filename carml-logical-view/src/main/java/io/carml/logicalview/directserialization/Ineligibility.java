package io.carml.logicalview.directserialization;

import java.util.Objects;

/**
 * One reason a plan could not be produced, with enough detail to name the construct responsible.
 */
public record Ineligibility(IneligibilityReason reason, String detail) {

    public Ineligibility {
        Objects.requireNonNull(reason, "reason must not be null");
        Objects.requireNonNull(detail, "detail must not be null");
    }

    public static Ineligibility of(IneligibilityReason reason, String detail) {
        return new Ineligibility(reason, detail);
    }

    @Override
    public String toString() {
        return "%s: %s".formatted(reason, detail);
    }
}
