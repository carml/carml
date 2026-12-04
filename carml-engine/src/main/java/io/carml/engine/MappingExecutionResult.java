package io.carml.engine;

import java.time.Duration;

/**
 * Summary of a completed mapping execution for a single {@link ResolvedMapping}. Emitted as part of
 * the {@link MappingExecutionObserver#onMappingComplete} callback.
 *
 * <p>Note: this is distinct from {@link MappingResult}, which represents target-routed mapping
 * output during pipeline execution.
 *
 * @param statementsGenerated total number of RDF statements generated, or {@link #UNKNOWN_COUNT}
 * @param iterationsProcessed total number of {@link io.carml.logicalview.ViewIteration}s processed,
 *     or {@link #UNKNOWN_COUNT}
 * @param iterationsDeduplicated number of iterations eliminated by deduplication
 * @param errorsEncountered number of errors encountered during execution
 * @param duration wall-clock duration of the mapping execution; direct serialization has no
 *     per-mapping duration to report and repeats the whole run's, so summing this across
 *     mappings over-reports there
 * @param completionReason why the mapping execution ended
 */
public record MappingExecutionResult(
        long statementsGenerated,
        long iterationsProcessed,
        long iterationsDeduplicated,
        long errorsEncountered,
        Duration duration,
        CompletionReason completionReason) {

    /**
     * A count this execution cannot attribute to one mapping, distinct from a count of zero.
     *
     * <p>Reported by direct serialization, where the whole run is one query and its total belongs to
     * no single mapping. An aggregate over parts that include it is itself unknown, never their sum.
     */
    public static final long UNKNOWN_COUNT = -1L;
}
