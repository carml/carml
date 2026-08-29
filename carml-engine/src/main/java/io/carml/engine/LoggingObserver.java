package io.carml.engine;

import static io.carml.util.LogUtil.log;

import io.carml.logicalview.LogicalViewEvaluator;
import io.carml.logicalview.ViewIteration;
import io.carml.model.LogicalTarget;
import java.time.Duration;
import java.util.Locale;
import java.util.Set;
import lombok.extern.slf4j.Slf4j;
import org.eclipse.rdf4j.model.Statement;

/**
 * A {@link MappingExecutionObserver} implementation that logs mapping execution events using
 * structured SLF4J logging at appropriate levels.
 *
 * <p>Logging levels:
 * <ul>
 *   <li>{@code INFO} -- mapping start and complete with summary statistics</li>
 *   <li>{@code DEBUG} -- view evaluation start/complete, checkpoint progress</li>
 *   <li>{@code TRACE} -- individual iterations, statements, and deduplication events</li>
 *   <li>{@code WARN} -- errors encountered during mapping execution</li>
 * </ul>
 *
 * <p>Usage:
 * <pre>{@code
 * var mapper = RdfRmlMapper.builder()
 *     .observer(LoggingObserver.create())
 *     .build();
 * }</pre>
 *
 * <p>This observer accumulates no state and is safe for use with unbounded streams.
 */
@Slf4j
public final class LoggingObserver implements MappingExecutionObserver {

    private LoggingObserver() {}

    /**
     * Creates a new {@link LoggingObserver} instance.
     *
     * @return a new logging observer
     */
    public static LoggingObserver create() {
        return new LoggingObserver();
    }

    @Override
    public void onMappingStart(ResolvedMapping mapping) {
        if (LOG.isInfoEnabled()) {
            LOG.info("Mapping {} started", log(mapping.getOriginalTriplesMap()));
        }
    }

    @Override
    public void onMappingComplete(ResolvedMapping mapping, MappingExecutionResult result) {
        if (LOG.isInfoEnabled()) {
            LOG.info("Mapping {} completed: {}", log(mapping.getOriginalTriplesMap()), formatSummary(result));
        }
    }

    /**
     * Formats the human-readable summary for {@code onMappingComplete}. Always shows statement
     * count, iteration count, and duration. Deduplication and error counts are included only when
     * non-zero; the completion reason is shown only when it differs from the normal
     * {@link CompletionReason#END_OF_SOURCE} terminal state.
     */
    static String formatSummary(MappingExecutionResult result) {
        var summary = new StringBuilder();
        summary.append(formatCount(result.statementsGenerated())).append(" statements, ");
        summary.append(formatCount(result.iterationsProcessed())).append(" iterations");
        if (result.iterationsDeduplicated() > 0) {
            summary.append(", ")
                    .append(formatNumber(result.iterationsDeduplicated()))
                    .append(" deduplicated");
        }
        if (result.errorsEncountered() > 0) {
            summary.append(", ")
                    .append(formatNumber(result.errorsEncountered()))
                    .append(" errors");
        }
        summary.append(" (").append(formatDuration(result.duration()));
        if (result.completionReason() != CompletionReason.END_OF_SOURCE) {
            summary.append(", reason: ").append(result.completionReason());
        }
        summary.append(")");
        return summary.toString();
    }

    /** A count an execution could not attribute to this mapping is said to be unknown, not zero. */
    private static String formatCount(long count) {
        return count == MappingExecutionResult.UNKNOWN_COUNT ? "an unreported number of" : formatNumber(count);
    }

    @Override
    public void onCheckpoint(ResolvedMapping mapping, CheckpointInfo checkpoint) {
        if (LOG.isDebugEnabled()) {
            LOG.debug(
                    "Mapping {} checkpoint: {} statements (+{}), {} iterations (+{}) (total: {}, since last: {})",
                    log(mapping.getOriginalTriplesMap()),
                    formatNumber(checkpoint.totalStatementsGenerated()),
                    formatNumber(checkpoint.statementsGeneratedSinceLastCheckpoint()),
                    formatNumber(checkpoint.totalIterationsProcessed()),
                    formatNumber(checkpoint.iterationsProcessedSinceLastCheckpoint()),
                    formatDuration(checkpoint.totalDuration()),
                    formatDuration(checkpoint.timeSinceLastCheckpoint()));
        }
    }

    @Override
    public void onViewEvaluationStart(ResolvedMapping mapping, LogicalViewEvaluator evaluator) {
        if (LOG.isDebugEnabled()) {
            if (mapping.isImplicitView()) {
                LOG.debug(
                        "Implicit view of TriplesMap {} evaluation started (evaluator: {})",
                        log(mapping.getOriginalTriplesMap()),
                        evaluator.getClass().getSimpleName());
            } else {
                LOG.debug(
                        "View {} (derived from TriplesMap {}) evaluation started (evaluator: {})",
                        log(mapping.getEffectiveView()),
                        log(mapping.getOriginalTriplesMap()),
                        evaluator.getClass().getSimpleName());
            }
        }
    }

    @Override
    public void onViewIteration(ResolvedMapping mapping, ViewIteration iteration) {
        if (LOG.isTraceEnabled()) {
            if (mapping.isImplicitView()) {
                LOG.trace(
                        "Implicit view of TriplesMap {} iteration {} (keys: {})",
                        log(mapping.getOriginalTriplesMap()),
                        iteration.getIndex(),
                        iteration.getKeys());
            } else {
                LOG.trace(
                        "View {} (derived from TriplesMap {}) iteration {} (keys: {})",
                        log(mapping.getEffectiveView()),
                        log(mapping.getOriginalTriplesMap()),
                        iteration.getIndex(),
                        iteration.getKeys());
            }
        }
    }

    @Override
    public void onViewEvaluationComplete(ResolvedMapping mapping, long iterationCount, Duration duration) {
        if (LOG.isDebugEnabled()) {
            if (mapping.isImplicitView()) {
                LOG.debug(
                        "Implicit view of TriplesMap {} evaluation completed: {} iterations ({})",
                        log(mapping.getOriginalTriplesMap()),
                        formatNumber(iterationCount),
                        formatDuration(duration));
            } else {
                LOG.debug(
                        "View {} (derived from TriplesMap {}) evaluation completed: {} iterations ({})",
                        log(mapping.getEffectiveView()),
                        log(mapping.getOriginalTriplesMap()),
                        formatNumber(iterationCount),
                        formatDuration(duration));
            }
        }
    }

    @Override
    public void onStatementGenerated(
            ResolvedMapping mapping, ViewIteration source, Statement statement, Set<LogicalTarget> logicalTargets) {
        if (LOG.isTraceEnabled()) {
            // mapping may be null on the post-merge firing path (merged rdf:List / rdf:Container
            // results aggregate across iterations, so no single ResolvedMapping is meaningful).
            LOG.trace(
                    "Mapping {} generated statement: {} (iteration: {}, logicalTargets: {})",
                    mapping != null ? log(mapping.getOriginalTriplesMap()) : "n/a",
                    statement,
                    source != null ? source.getIndex() : "n/a",
                    logicalTargets != null ? logicalTargets.size() : 0);
        }
    }

    @Override
    public void onIterationDeduplicated(ResolvedMapping mapping, ViewIteration iteration) {
        if (LOG.isTraceEnabled()) {
            LOG.trace(
                    "Mapping {} deduplicated iteration {}", log(mapping.getOriginalTriplesMap()), iteration.getIndex());
        }
    }

    @Override
    public void onError(ResolvedMapping mapping, ViewIteration iteration, MappingError error) {
        if (LOG.isWarnEnabled()) {
            var mappingDescription = log(mapping.getOriginalTriplesMap());
            var iterationIndex = iteration != null ? String.valueOf(iteration.getIndex()) : "n/a";
            var expression = error.expression().orElse("n/a");

            if (error.cause().isPresent()) {
                LOG.warn(
                        "Mapping {} error at iteration {}: {} (expression: {})",
                        mappingDescription,
                        iterationIndex,
                        error.message(),
                        expression,
                        error.cause().get());
            } else {
                LOG.warn(
                        "Mapping {} error at iteration {}: {} (expression: {})",
                        mappingDescription,
                        iterationIndex,
                        error.message(),
                        expression);
            }
        }
    }

    /**
     * Formats a number with thousands separators for readability.
     *
     * @param number the number to format
     * @return the formatted number string (e.g. "1,250")
     */
    static String formatNumber(long number) {
        return String.format(Locale.US, "%,d", number);
    }

    /**
     * Formats a duration into a human-readable string. Uses the most significant unit(s) for
     * conciseness: milliseconds for sub-second durations, seconds with one decimal for durations
     * under a minute, and minutes with seconds for longer durations.
     *
     * @param duration the duration to format
     * @return a human-readable duration string (e.g. "1.2s", "2m 30s", "450ms")
     */
    static String formatDuration(Duration duration) {
        var totalMillis = duration.toMillis();
        if (totalMillis < 1000) {
            return "%dms".formatted(totalMillis);
        }

        var totalSeconds = duration.getSeconds();
        var millis = duration.toMillisPart();
        var tenths = (millis + 50) / 100;

        // Rounding up tenths may push us to the next second
        var effectiveSeconds = tenths >= 10 ? totalSeconds + 1 : totalSeconds;
        var effectiveTenths = tenths >= 10 ? 0 : tenths;

        if (effectiveSeconds < 60) {
            return "%d.%ds".formatted(effectiveSeconds, effectiveTenths);
        }

        var minutes = effectiveSeconds / 60;
        var seconds = effectiveSeconds % 60;
        if (seconds == 0) {
            return "%dm".formatted(minutes);
        }
        return "%dm %ds".formatted(minutes, seconds);
    }
}
