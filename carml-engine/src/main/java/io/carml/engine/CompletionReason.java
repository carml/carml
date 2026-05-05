package io.carml.engine;

/**
 * Indicates why a mapping execution ended.
 */
public enum CompletionReason {

    /** Source data was fully consumed; mapping completed normally. */
    END_OF_SOURCE,

    /** Execution was cancelled via {@link MappingExecution#cancel()} (streaming mode). */
    CANCELLED,

    /** A fatal error terminated execution. */
    ERROR
}
