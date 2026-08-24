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

    /** The plans that may be executed; empty when a set-level reason applies. */
    public List<DirectPlan> directPlans() {
        if (!setIneligibilities.isEmpty()) {
            return List.of();
        }
        return results.stream().flatMap(result -> result.plan().stream()).toList();
    }

    public List<Ineligibility> allIneligibilities() {
        return Stream.concat(setIneligibilities.stream(), results.stream().flatMap(r -> r.ineligibilities().stream()))
                .toList();
    }
}
