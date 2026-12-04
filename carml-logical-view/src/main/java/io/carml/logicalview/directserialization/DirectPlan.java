package io.carml.logicalview.directserialization;

import java.util.List;
import java.util.Objects;

/**
 * Everything needed to generate one mapping's statements in SQL: a subject, the statement shapes that
 * hang off it, the deduplication the query must carry, and the guards that must hold first.
 *
 * <p>{@code branches} is never empty. A mapping with nothing to emit is refused before it is planned.
 *
 * <p>The plan carries the {@code format} it was made for, and an executor reads it from here instead
 * of taking a format of its own. Otherwise a caller could plan N-Quads and write N-Triples, which
 * drops every graph term and still reports the statements as written.
 */
public record DirectPlan(
        TermRecipe subject, List<PomBranch> branches, DedupPlan dedup, List<Guard> guards, OutputFormat format) {

    public DirectPlan {
        Objects.requireNonNull(subject, "subject must not be null");
        Objects.requireNonNull(dedup, "dedup must not be null");
        Objects.requireNonNull(format, "format must not be null");
        // The compiler relies on this. Without it, it emits a CTE with no query after it, and DuckDB
        // raises a SQLException where every other violated plan invariant raises IllegalArgumentException.
        if (branches == null || branches.isEmpty()) {
            throw new IllegalArgumentException("branches must not be empty");
        }
        branches = List.copyOf(branches);
        guards = List.copyOf(guards);
    }
}
