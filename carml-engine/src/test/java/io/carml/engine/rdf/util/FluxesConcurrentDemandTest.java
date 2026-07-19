package io.carml.engine.rdf.util;

import static io.carml.engine.rdf.util.Fluxes.concatSequential;
import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.ArrayList;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Timeout;
import reactor.core.publisher.Flux;
import reactor.core.scheduler.Schedulers;

/**
 * Drives {@link Fluxes#concatSequential} through the topology the mapping pipeline uses, to prove
 * the concatenation survives demand that arrives on a different thread than the one producing the
 * values.
 *
 * <p>That cross-thread demand is inherent to the pipeline: an outer {@code flatMap} runs mappings
 * concurrently, and when one mapping holds that operator's lock a different thread's drain loop
 * issues the replenishing request into a second mapping's chain. A concatenation whose outstanding
 * demand lives in a single word can lose such a request across a source switch when the completing
 * source emitted nothing — it skips its demand-deactivation step, so the racing request is delivered
 * to the previous, already-terminated subscription and dropped. The next source is then never asked
 * for anything and the sequence stalls without terminating, which surfaces as a hang rather than a
 * failed assertion.
 *
 * <p>The per-row sequence therefore <em>starts</em> with a source that completes without emitting,
 * which is the shape the engine produces whenever a row contributes no leading statements. Rebuilding
 * {@link Fluxes#concatSequential} on the varargs {@code Flux.concat} or {@link Flux#concatWith} was
 * measured to stall 3 of these 5 repetitions, so the repetition count is what turns a probabilistic
 * race into a dependable signal; a healthy run of all five takes about two seconds.
 *
 * <p>This is the behavioural half of the guard and is necessarily probabilistic. The deterministic
 * half lives in {@link FluxesTest} (the assembled operator identity) and
 * {@link SequentialConcatConventionTest} (no engine code concatenating outside the helper).
 */
class FluxesConcurrentDemandTest {

    /** More concurrent sequences than cores, so mappings genuinely overlap in the outer flatMap. */
    private static final int SEQUENCES = 30;

    private static final int ROWS_PER_SEQUENCE = 25_000;

    private static final int ITEMS_PER_ROW = 5;

    private static final long EXPECTED_ITEMS = (long) SEQUENCES * ROWS_PER_SEQUENCE * ITEMS_PER_ROW;

    /**
     * A bounded pool reproduces the interleaving while capping thread growth. Four threads is enough
     * for the outer flatMap's drain to change hands mid-sequence, which is what creates the
     * cross-thread request.
     */
    private static final int POOL_SIZE = 4;

    @RepeatedTest(5)
    @Timeout(value = 120, unit = TimeUnit.SECONDS)
    void concatSequential_withEmptyLeadingSource_completesUnderCrossThreadDemand() {
        var executor = Executors.newFixedThreadPool(POOL_SIZE);
        var scheduler = Schedulers.fromExecutorService(executor, "concat-demand-test");
        try {
            var rows = IntStream.range(0, ROWS_PER_SEQUENCE).boxed().toList();

            var count = Flux.range(0, SEQUENCES)
                    .flatMap(sequence ->
                            Flux.fromIterable(rows).subscribeOn(scheduler).concatMap(row -> perRow(sequence, row)))
                    .count()
                    // A stall is the failure mode, so bound the wait: block(Duration) reports it as a
                    // timeout rather than hanging until the JUnit timeout kills the whole class.
                    .block(Duration.ofSeconds(30));

            assertThat(count).isEqualTo(EXPECTED_ITEMS);
        } finally {
            scheduler.dispose();
            executor.shutdownNow();
        }
    }

    /**
     * Mirrors the per-row byte sequence: a leading source that contributes nothing, followed by one
     * source per emitted value.
     *
     * <p>Sources are stream-backed rather than {@link Flux#just}, matching how the engine builds
     * per-row output. That distinction matters here: scalar sources are special-cased by the concat
     * operators and never reach the demand arbiter this test is exercising.
     */
    private static Flux<String> perRow(int sequence, int row) {
        var sources = new ArrayList<Flux<String>>(ITEMS_PER_ROW + 1);
        sources.add(Flux.fromStream(Stream::empty));
        IntStream.range(0, ITEMS_PER_ROW)
                .mapToObj(item -> Flux.fromStream(() -> Stream.of("%d/%d/%d".formatted(sequence, row, item))))
                .forEach(sources::add);

        return concatSequential(sources);
    }
}
