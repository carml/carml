package io.carml.logicalview.directserialization;

import java.util.List;
import java.util.stream.Stream;

/**
 * The verdict for a whole mapping set, in request order.
 *
 * <p>A set-level reason overrules the individual verdicts: {@link #directPlans()} is empty while one
 * is present, however many mappings were eligible on their own.
 */
public record DirectPlanSetResult(List<DirectPlanResult> results, List<Ineligibility> setIneligibilities) {

    public DirectPlanSetResult {
        results = List.copyOf(results);
        setIneligibilities = List.copyOf(setIneligibilities);
    }

    /** Whether every mapping in the set can run through the direct path. */
    public boolean isFullyEligible() {
        return setIneligibilities.isEmpty() && results.stream().allMatch(DirectPlanResult::isEligible);
    }

    /**
     * The plans that may be executed, which is nothing at all unless the whole set is eligible.
     *
     * <p>Returning the eligible subset would be a trap: the mappings that were refused still have to be
     * produced, so a caller that executed the subset and stopped would write output silently missing
     * their statements.
     */
    public List<DirectPlan> directPlans() {
        if (!isFullyEligible()) {
            return List.of();
        }
        return results.stream().flatMap(result -> result.plan().stream()).toList();
    }

    public List<Ineligibility> allIneligibilities() {
        return Stream.concat(setIneligibilities.stream(), results.stream().flatMap(r -> r.ineligibilities().stream()))
                .toList();
    }
}
