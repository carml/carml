package io.carml.logicalview.directserialization;

/**
 * What deduplication the generated query has to carry.
 */
public enum DedupPlan {
    NONE,

    /**
     * Distinct over the serialized lines. Each branch emits a complete statement, so distinct lines
     * is distinct statements — but that is not what any current {@code DedupStrategy} does, which is
     * why the planner never yields this yet.
     */
    DISTINCT
}
