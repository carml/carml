package io.carml.logicalview.directserialization;

import java.util.Objects;
import java.util.Optional;
import java.util.Set;

/**
 * One statement shape: the predicate, object and optional graph that go with the plan's subject.
 *
 * <p>{@code requiredNonNullFields} covers subject, predicate, object and graph together, because RML
 * yields no term for a NULL reference and a statement missing any term is not emitted at all.
 */
public record PomBranch(
        TermRecipe predicate, TermRecipe object, Optional<TermRecipe> graph, Set<String> requiredNonNullFields) {

    public PomBranch {
        Objects.requireNonNull(predicate, "predicate must not be null");
        Objects.requireNonNull(object, "object must not be null");
        Objects.requireNonNull(graph, "graph must not be null");
        requiredNonNullFields = Set.copyOf(requiredNonNullFields);
    }
}
