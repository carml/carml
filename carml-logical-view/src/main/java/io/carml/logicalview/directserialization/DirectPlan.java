package io.carml.logicalview.directserialization;

import java.util.List;
import java.util.Objects;

/**
 * Everything needed to generate one mapping's statements in SQL: one subject, the statement shapes
 * that hang off it, the deduplication the query must carry, and the guards that have to hold before
 * any of it may be used.
 *
 * <p>{@code branches} is never empty: a mapping with nothing to emit is refused rather than planned,
 * so a generator never has to build a union of nothing.
 *
 * <p>The plan carries the {@code format} it was made for. An executor reads it from here rather than
 * taking it as an argument of its own, so a caller cannot plan for one serialization and write another
 * — which would drop every graph term of an N-Quads plan written as N-Triples, and report the
 * statements as written.
 */
public record DirectPlan(
        TermRecipe subject, List<PomBranch> branches, DedupPlan dedup, List<Guard> guards, OutputFormat format) {

    public DirectPlan {
        Objects.requireNonNull(subject, "subject must not be null");
        Objects.requireNonNull(dedup, "dedup must not be null");
        Objects.requireNonNull(format, "format must not be null");
        branches = List.copyOf(branches);
        guards = List.copyOf(guards);
    }
}
