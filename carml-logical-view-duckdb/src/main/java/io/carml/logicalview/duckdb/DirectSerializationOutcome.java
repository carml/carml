package io.carml.logicalview.duckdb;

import io.carml.logicalview.directserialization.Guard;
import java.util.Objects;

/**
 * What came of an attempt to serialize a mapping entirely inside DuckDB.
 *
 * <p>Only {@link Written} leaves an output file. {@link GuardViolated} and {@link Refused} both mean
 * the caller must produce this mapping's statements through the Java pipeline instead — a normal
 * result, not an error. They differ in what failed: the data in one case, the view's schema in the
 * other.
 */
public sealed interface DirectSerializationOutcome {

    /**
     * The statements were written; {@code statementCount} is what {@code COPY TO} reported.
     *
     * <p>The serializer clamps a driver's {@code SUCCESS_NO_INFO} to zero before this is built, so a
     * negative value is not reachable — the check stands against a future producer computing it some
     * other way.
     */
    record Written(long statementCount) implements DirectSerializationOutcome {

        public Written {
            if (statementCount < 0) {
                throw new IllegalArgumentException(
                        "statementCount must not be negative, but was %d".formatted(statementCount));
            }
        }
    }

    /**
     * A guard failed, so nothing was written.
     *
     * @param guard the first guard found to be violated; a plan can have more
     * @param offendingRowCount how many rows violate it, for diagnostics only
     */
    record GuardViolated(Guard guard, long offendingRowCount) implements DirectSerializationOutcome {

        public GuardViolated {
            Objects.requireNonNull(guard, "guard must not be null");
        }
    }

    /**
     * The view cannot satisfy a precondition the plan depends on, so nothing was written.
     *
     * <p>Reached when a field the plan reads is not the plain string column the plan assumed — which no
     * guard can detect, because the divergence is in the field's type rather than in its values.
     */
    record Refused(String reason) implements DirectSerializationOutcome {

        public Refused {
            Objects.requireNonNull(reason, "reason must not be null");
        }
    }
}
