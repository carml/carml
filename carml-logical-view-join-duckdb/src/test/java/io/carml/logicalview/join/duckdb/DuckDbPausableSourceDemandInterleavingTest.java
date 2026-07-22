package io.carml.logicalview.join.duckdb;

import io.carml.logicalsourceresolver.PausableFluxBridge;
import org.jspecify.annotations.NonNull;
import org.junit.jupiter.api.Test;
import org.reactivestreams.Subscription;
import reactor.core.publisher.BaseSubscriber;
import reactor.core.publisher.Flux;

import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
import java.util.function.Consumer;
import java.util.function.Function;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Deterministic interleaving tests for the {@link PausableFluxBridge} ↔ {@link DuckDbPausableSource}
 * pair, covering cross-thread demand arriving while the producer's emission loop is still inside
 * {@code start()}.
 *
 * <p>The producer runs its entire emission loop on the subscribing thread and parks in
 * {@link DuckDbPausableSource#awaitDemand()} when demand is exhausted. A replenishing
 * {@code request()} from another thread must wake it, in every interleaving:
 *
 * <ul>
 *   <li><b>Request lands between the demand decrement and the pause decision</b> — the emitter has
 *       observed a stale negative demand count and is about to pause; the request that would satisfy
 *       it arrives before {@code pause()} executes. The producer must not park against the now-met
 *       demand (and if a resume was delivered in that window, the subsequent {@code pause()} must
 *       not overwrite it into a lost wakeup).
 *   <li><b>Request arrives while the producer is parked</b> — the request is the only remaining
 *       wakeup source and must be delivered to the parked thread even though {@code start()} has not
 *       returned.
 * </ul>
 *
 * <p>All waits are bounded so a lost wakeup surfaces as a fast assertion failure instead of a hung
 * build.
 */
class DuckDbPausableSourceDemandInterleavingTest {

    private static final int ITEM_COUNT = 3;

    @Test
    void givenRequestBetweenDemandDecrementAndPauseDecision_thenAllItemsDeliveredAndCompleted()
            throws InterruptedException {
        // Given
        var windowOpen = new CountDownLatch(1);
        var windowClose = new CountDownLatch(1);
        var harness = harnessBlockingInDecrementToPauseWindow(windowOpen, windowClose);

        // When — the producer emits item 1 taking demand negative and blocks in the window; the
        // test thread then requests more, closing the window afterwards so pause() executes with a
        // stale demand observation.
        harness.subscribeOnProducerThread();
        assertThat(windowOpen.await(5, TimeUnit.SECONDS))
                .as("producer never reached the decrement→pause window")
                .isTrue();
        harness.subscriber.request(10);
        windowClose.countDown();

        // Then
        harness.assertAllItemsDeliveredAndCompleted();
    }

    @Test
    void givenRequestArrivesWhileProducerParkedInsideStart_thenProducerUnparkedAndCompletes()
            throws InterruptedException {
        // Given — no hook: with initial demand 1 the source emits item 0 (demand 1→0), then item 1
        // (0→-1), pauses itself, and parks inside start().
        var harness = new Harness(
                emitter -> new DuckDbPausableSource(emitThreeItems(emitter, () -> {}), emitter::outstandingDemand));

        // When — wait until the producer thread is observably parked on the source, then request.
        harness.subscribeOnProducerThread();
        assertThat(harness.awaitProducerParked())
                .as("producer never parked inside start()")
                .isTrue();
        harness.subscriber.request(10);

        // Then
        harness.assertAllItemsDeliveredAndCompleted();
    }

    /**
     * Builds a harness whose source blocks inside the decrement→pause window of the second
     * emission: {@code Emitter.next()} invokes {@code isPaused()} exactly between decrementing the
     * demand counter and calling {@code pause()}, so the hooked override opens {@code windowOpen}
     * there and holds the producer until the test counts down {@code windowClose}.
     */
    private static Harness harnessBlockingInDecrementToPauseWindow(
            CountDownLatch windowOpen, CountDownLatch windowClose) {
        var armWindow = new AtomicBoolean();
        return new Harness(emitter ->
                new DuckDbPausableSource(
                        emitThreeItems(emitter, () -> armWindow.set(true)), emitter::outstandingDemand) {
                    @Override
                    public boolean isPaused() {
                        if (armWindow.compareAndSet(true, false)) {
                            windowOpen.countDown();
                            awaitLatch(windowClose);
                        }
                        return super.isPaused();
                    }
                });
    }

    /**
     * Emission task mirroring the join-result reader's loop: emit, await demand, repeat; on the
     * happy path mark the source completed, then complete the emitter.
     */
    private static Consumer<DuckDbPausableSource> emitThreeItems(
            PausableFluxBridge.Emitter<Integer> emitter, Runnable beforeSecondItem) {
        return self -> {
            for (int i = 0; i < ITEM_COUNT; i++) {
                if (self.isCancelled()) {
                    return;
                }
                if (i == 1) {
                    beforeSecondItem.run();
                }
                emitter.next(i);
                self.awaitDemand();
            }
            self.complete();
            emitter.complete();
        };
    }

    private static void awaitLatch(CountDownLatch latch) {
        try {
            if (!latch.await(5, TimeUnit.SECONDS)) {
                throw new IllegalStateException("Timed out waiting for the test to close the interleaving window");
            }
        } catch (InterruptedException interruptedException) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while holding the interleaving window", interruptedException);
        }
    }

    /**
     * Wires the bridge with initial demand 1, a dedicated producer thread (start() runs its
     * emission loop on the subscribing thread), and bounded assertions with unconditional cleanup
     * so a lost wakeup fails fast without leaking a parked thread.
     */
    private static final class Harness {

        private final AtomicReference<DuckDbPausableSource> sourceRef = new AtomicReference<>();

        private final CopyOnWriteArrayList<Integer> received = new CopyOnWriteArrayList<>();

        private final CountDownLatch completed = new CountDownLatch(1);

        private final AtomicReference<Throwable> error = new AtomicReference<>();

        private final BaseSubscriber<Integer> subscriber = new BaseSubscriber<>() {
            @Override
            protected void hookOnSubscribe(@NonNull Subscription subscription) {
                request(1);
            }

            @Override
            protected void hookOnNext(@NonNull Integer value) {
                received.add(value);
            }

            @Override
            protected void hookOnComplete() {
                completed.countDown();
            }

            @Override
            protected void hookOnError(@NonNull Throwable throwable) {
                error.set(throwable);
            }
        };

        private final Flux<Integer> flux;

        private Thread producer;

        Harness(Function<PausableFluxBridge.Emitter<Integer>, DuckDbPausableSource> sourceFactory) {
            this.flux = PausableFluxBridge.<Integer>builder()
                    .sourceFactory(emitter -> {
                        var source = sourceFactory.apply(emitter);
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
        }

        void subscribeOnProducerThread() {
            producer = new Thread(() -> flux.subscribe(subscriber), "interleaving-test-producer");
            producer.start();
        }

        boolean awaitProducerParked() throws InterruptedException {
            var deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (System.nanoTime() < deadline) {
                var source = sourceRef.get();
                if (source != null
                        && producer.getState() == Thread.State.WAITING
                        && LockSupport.getBlocker(producer) == source) {
                    return true;
                }
                TimeUnit.MILLISECONDS.sleep(10);
            }
            return false;
        }

        void assertAllItemsDeliveredAndCompleted() throws InterruptedException {
            var completedInTime = completed.await(5, TimeUnit.SECONDS);
            if (!completedInTime) {
                // Cancel before asserting so a lost wakeup does not leak a parked producer thread.
                subscriber.cancel();
            }
            producer.join(TimeUnit.SECONDS.toMillis(5));
            assertThat(error.get()).as("subscriber received an error").isNull();
            assertThat(completedInTime)
                    .as("stream did not complete — the producer lost the resume signal for its recorded demand")
                    .isTrue();
            assertThat(received).containsExactly(0, 1, 2);
            assertThat(producer.isAlive())
                    .as("producer thread still alive after stream terminated")
                    .isFalse();
        }
    }
}
