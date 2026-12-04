package io.carml.logicalview.directserialization;

import java.util.Objects;
import java.util.Optional;
import java.util.Set;

/**
 * One statement shape: the predicate, object and optional graph that go with the plan's subject.
 *
 * <p>{@code requiredNonNullFields} covers subject, predicate and object, because RML yields no term for
 * a NULL reference and a statement missing one of those terms is not emitted at all. A graph is
 * different: when its term is absent the statement is still emitted, into the default graph. So a
 * nullable graph map produces <em>two</em> branches — this one, with the graph's fields among the
 * required-non-null set, and a companion carrying no graph whose {@code anyNullFields} holds those same
 * fields.
 *
 * <p>{@code anyNullFields} means "at least one of these is NULL", not all of them: a template yields no
 * term as soon as any single reference it reads is absent.
 */
public record PomBranch(
        TermRecipe predicate,
        TermRecipe object,
        Optional<TermRecipe> graph,
        Set<String> requiredNonNullFields,
        Set<String> anyNullFields) {

    public PomBranch {
        Objects.requireNonNull(predicate, "predicate must not be null");
        Objects.requireNonNull(object, "object must not be null");
        Objects.requireNonNull(graph, "graph must not be null");
        requiredNonNullFields = Set.copyOf(requiredNonNullFields);
        anyNullFields = Set.copyOf(anyNullFields);
        if (graph.isPresent() && !anyNullFields.isEmpty()) {
            throw new IllegalArgumentException(
                    "A branch that carries a graph cannot also require one of its fields to be absent");
        }
    }
}
