package io.carml.logicalview.directserialization;

import java.util.List;
import java.util.Optional;

/**
 * The verdict for one mapping. A plan is present exactly when no reason was recorded: a statement
 * the direct path cannot produce cannot be left out of it, so one rejected branch rejects the
 * mapping.
 *
 * <p>All reasons are collected rather than the first one returned, so a report can list everything
 * standing in the way — except behind a whole-mapping veto, which is answered on its own because a
 * limit or a logical target has to be removed before any term map matters.
 */
public record DirectPlanResult(Optional<DirectPlan> plan, List<Ineligibility> ineligibilities) {

    public DirectPlanResult {
        ineligibilities = List.copyOf(ineligibilities);
        if (plan.isPresent() != ineligibilities.isEmpty()) {
            throw new IllegalArgumentException(
                    "A DirectPlanResult carries a plan or reasons against one, never both or neither");
        }
    }

    public static DirectPlanResult eligible(DirectPlan plan) {
        return new DirectPlanResult(Optional.of(plan), List.of());
    }

    public static DirectPlanResult ineligible(List<Ineligibility> ineligibilities) {
        return new DirectPlanResult(Optional.empty(), ineligibilities);
    }

    public boolean isEligible() {
        return plan.isPresent();
    }
}
