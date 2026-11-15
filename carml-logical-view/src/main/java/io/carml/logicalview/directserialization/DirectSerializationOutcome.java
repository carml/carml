package io.carml.logicalview.directserialization;

import java.util.List;
import java.util.Objects;

/**
 * What came of an attempt to serialize a mapping set entirely inside the in-process database.
 *
 * <p>Only {@link Written} leaves an output file. Every other variant means the caller produces the
 * statements through the Java pipeline instead, which is a normal result and not an error. They are
 * kept apart because they answer "why not" differently: the mapping's shape ({@link Ineligible}), the
 * data ({@link GuardViolated}), the view's schema ({@link Refused}), or no engine to do it
 * ({@link Unavailable}).
 */
public sealed interface DirectSerializationOutcome {

    /**
     * The statements were written. {@code statementCount} is what the copy operation reported, or
     * {@link #UNKNOWN_COUNT} if it reported nothing. Any other negative value is rejected.
     */
    record Written(long statementCount) implements DirectSerializationOutcome {

        /**
         * The database wrote the file but did not report a row count, as a JDBC driver does when it
         * answers {@code SUCCESS_NO_INFO}. Distinct from zero, which is a real count.
         */
        public static final long UNKNOWN_COUNT = -1L;

        public Written {
            if (statementCount < 0 && statementCount != UNKNOWN_COUNT) {
                throw new IllegalArgumentException(
                        "statementCount must not be negative, but was %d".formatted(statementCount));
            }
        }
    }

    /**
     * No plan could be made for at least one mapping of the set, so nothing was written.
     *
     * <p>Carries every reason the planner recorded, across the whole set: eligibility is
     * all-or-nothing, so one refused mapping refuses the run.
     */
    record Ineligible(List<Ineligibility> ineligibilities) implements DirectSerializationOutcome {

        public Ineligible {
            ineligibilities = List.copyOf(ineligibilities);
            if (ineligibilities.isEmpty()) {
                throw new IllegalArgumentException("An Ineligible outcome must carry at least one reason");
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

    /**
     * Nothing in this run can serialize directly — no evaluator offers the capability at all, or a
     * run option such as strict mode needs the mapping engine — so no mapping was even planned.
     */
    record Unavailable(String reason) implements DirectSerializationOutcome {

        public Unavailable {
            Objects.requireNonNull(reason, "reason must not be null");
        }
    }
}
