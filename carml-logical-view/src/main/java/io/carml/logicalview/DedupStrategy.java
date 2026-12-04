package io.carml.logicalview;

import java.time.Duration;
import java.util.Set;
import reactor.core.publisher.Flux;

/**
 * Strategy for deduplicating {@link ViewIteration} streams based on key fields. Different
 * strategies trade off between exactness, memory usage, and latency.
 */
public interface DedupStrategy {

    /**
     * Deduplicates the given source flux based on the specified key fields.
     *
     * @param source the source flux of view iterations
     * @param keyFields the fields to use as the deduplication key
     * @return a deduplicated flux
     */
    Flux<ViewIteration> deduplicate(Flux<ViewIteration> source, Set<String> keyFields);

    /**
     * Names this strategy's semantics for a caller that has to reason about deduplication before any
     * iteration exists — a planner deciding whether an equivalent can be expressed elsewhere. The
     * default is {@link DedupSemantics#UNSUPPORTED} so that a strategy which forgets to declare its
     * semantics is refused rather than silently taken for one of the two below.
     *
     * @return this strategy's semantics
     */
    default DedupSemantics semantics() {
        return DedupSemantics.UNSUPPORTED;
    }

    /** The {@link DedupStrategy} semantics a caller may reason about without running the strategy. */
    enum DedupSemantics {

        /** Every iteration is passed through. */
        PASS_THROUGH,

        /** Iterations with a previously seen key-field combination are dropped. */
        EXACT,

        /** Anything else, including strategies that have not declared themselves. */
        UNSUPPORTED
    }

    /**
     * Returns an exact deduplication strategy using a thread-safe {@code ConcurrentHashMap}-backed
     * set to track seen composite keys. For each iteration, the key field values are extracted into
     * a list; iterations with a previously seen combination are filtered out. Absent field values
     * (e.g. from left joins) are represented as {@code null} within the key list. Guarantees perfect
     * deduplication but may use significant memory for large datasets.
     *
     * @return an exact dedup strategy
     */
    static DedupStrategy exact() {
        return new ExactDedupStrategy();
    }

    /**
     * Returns a windowed deduplication strategy that deduplicates within a time window. This bounds
     * memory usage for streaming scenarios.
     *
     * @param window the time window duration
     * @return a windowed dedup strategy
     * @throws UnsupportedOperationException not yet supported
     */
    static DedupStrategy windowed(Duration window) {
        throw new UnsupportedOperationException("Windowed dedup strategy is not yet implemented");
    }

    /**
     * Returns a probabilistic deduplication strategy using a Bloom filter. This provides
     * constant-memory deduplication with a configurable false-positive rate.
     *
     * @param fpRate the acceptable false-positive rate (e.g. 0.01 for 1%)
     * @param expectedSize the expected number of distinct elements
     * @return a probabilistic dedup strategy
     * @throws UnsupportedOperationException not yet supported
     */
    static DedupStrategy probabilistic(double fpRate, long expectedSize) {
        throw new UnsupportedOperationException("Probabilistic dedup strategy is not yet implemented");
    }

    /**
     * Returns a simple equality deduplication strategy that assumes all key fields are non-null.
     * Uses {@code orElseThrow()} instead of {@code orElse(null)} for key extraction, avoiding
     * null-safe comparison overhead. Suitable when all projected fields are covered by
     * {@link io.carml.model.NotNullAnnotation}.
     *
     * @return a simple equality dedup strategy
     */
    static DedupStrategy simpleEquality() {
        return new SimpleEqualityDedupStrategy();
    }

    /**
     * Returns a no-op deduplication strategy that passes all iterations through unchanged.
     *
     * @return a pass-through dedup strategy
     */
    static DedupStrategy none() {
        return new NoneDedupStrategy();
    }
}
