package io.carml.logicalview.join.duckdb;

import static org.assertj.core.api.Assertions.assertThat;

import io.carml.logicalsourceresolver.PausableFluxBridge;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import org.jspecify.annotations.NonNull;
import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Timeout;
import reactor.core.publisher.BaseSubscriber;
import reactor.core.scheduler.Schedulers;

/**
 * Drives the {@link PausableFluxBridge} ↔ {@link DuckDbPausableSource} pair through the topology
 * the spilled-join path sees under the auto evaluator mode: the producer runs its emission loop
 * inside {@code start()} on the subscribing thread while replenishing requests are issued straight
 * into the bridge's sink from another thread (here, a {@code publishOn} consumer's drain loop with
 * a small prefetch; in the engine, a concurrently evaluated mapping's {@code flatMap} drain). No
 * request-marshaling operator such as {@code subscribeOn} may sit between the requester and the
 * bridge — such an operator would queue the request behind the blocked subscribe call on its own
 * worker, which is a different (assembly-level) hazard this pair never faces in the engine.
 *
 * <p>That cross-thread demand is what a single-threaded run can never produce: there, the
 * replenishing request propagates synchronously inside {@code sink.next()} before the producer's
 * own decrement-and-pause decision, so demand never overruns. With the consumer on its own thread
 * the producer overruns demand and parks roughly once per prefetch cycle, and every park races the
 * incoming request. A bridge that gates the resume on {@code start()} having returned — or a
 * source that parks on a flag a stale pause decision can overwrite — loses that race permanently:
 * the demand is recorded but the unpark never delivered, and the stream stalls without
 * terminating, surfacing here as the bounded wait timing out.
 *
 * <p>The assertion is the <em>exact</em> item count, not mere completion, so a rewrite that avoids
 * the stall by dropping rows cannot pass.
 *
 * <p>This is the probabilistic half of the guard; the deterministic interleavings live in
 * {@link DuckDbPausableSourceDemandInterleavingTest}. Its catch rate was measured, not assumed: on
 * a tree with the delivery mechanism reverted (resume gated on {@code startCompleted}, park
 * condition on the {@code paused} flag), 30 of 30 repetitions stalled to the 10-second timeout
 * (Wilson 95% CI lower bound 88.6%). Five repetitions therefore catch that regression with
 * probability effectively 1, and 0.9999 even at the interval's lower bound. A healthy run takes
 * well under a second per repetition.
 */
class DuckDbPausableSourceConcurrentDemandTest {

    private static final int ITEM_COUNT = 10_000;

    /**
     * Small prefetch maximizes park/replenish cycles (roughly one per 12 items at the default 75%
     * replenish threshold), giving the race the most opportunities per repetition.
     */
    private static final int PREFETCH = 16;

    @RepeatedTest(5)
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    void parkInPlaceProducer_survivesCrossThreadReplenishingDemand() throws InterruptedException {
        var consumerExecutor = Executors.newSingleThreadExecutor();
        var consumerScheduler = Schedulers.fromExecutorService(consumerExecutor, "pausable-demand-consumer");
        try {
            var sourceRef = new AtomicReference<DuckDbPausableSource>();
            var flux = PausableFluxBridge.<Integer>builder()
                    .sourceFactory(emitter -> {
                        var source = new DuckDbPausableSource(
                                self -> {
                                    for (int i = 0; i < ITEM_COUNT; i++) {
                                        if (self.isCancelled()) {
                                            return;
                                        }
                                        emitter.next(i);
                                        self.awaitDemand();
                                    }
                                    self.complete();
                                    emitter.complete();
                                },
                                emitter::outstandingDemand);
                        sourceRef.set(source);
                        return source;
                    })
                    .onDispose(() -> {
                        var source = sourceRef.get();
                        if (source != null) {
                            source.cancel();
                        }
                    })
                    .flux();

            var received = new AtomicLong();
            var error = new AtomicReference<Throwable>();
            var terminated = new CountDownLatch(1);
            var subscriber = new BaseSubscriber<Integer>() {
                @Override
                protected void hookOnNext(@NonNull Integer value) {
                    received.incrementAndGet();
                }

                @Override
                protected void hookOnComplete() {
                    terminated.countDown();
                }

                @Override
                protected void hookOnError(@NonNull Throwable throwable) {
                    error.set(throwable);
                    terminated.countDown();
                }
            };

            // Subscribe on a plain thread: it becomes the producer thread and stays inside
            // start() until the source completes, exactly like the engine's join path. The
            // publishOn consumer replenishes in prefetch batches from its own thread, and those
            // requests reach the bridge's sink directly.
            var producer = new Thread(
                    () -> flux.publishOn(consumerScheduler, PREFETCH).subscribe(subscriber),
                    "pausable-demand-producer");
            producer.start();

            // A stall is the failure mode, so bound the wait; on timeout, cancel so the failed
            // repetition unparks the producer via onDispose → cancel() and leaks no thread.
            var completedInTime = terminated.await(10, TimeUnit.SECONDS);
            if (!completedInTime) {
                subscriber.cancel();
            }
            producer.join(TimeUnit.SECONDS.toMillis(5));

            assertThat(error.get()).as("subscriber received an error").isNull();
            assertThat(completedInTime)
                    .as("stream did not complete — a replenishing request failed to wake the parked producer")
                    .isTrue();
            assertThat(received).hasValue(ITEM_COUNT);
        } finally {
            consumerScheduler.dispose();
            consumerExecutor.shutdownNow();
        }
    }
}
