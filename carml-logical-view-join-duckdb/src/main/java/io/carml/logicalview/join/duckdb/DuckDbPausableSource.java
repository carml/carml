package io.carml.logicalview.join.duckdb;

import io.carml.logicalsourceresolver.PausableFluxBridge;
import io.carml.logicalsourceresolver.PausableSource;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
import java.util.function.Consumer;
import java.util.function.LongSupplier;

/**
 * A {@link PausableSource} for DuckDB's thread-bound JDBC/Arrow iteration.
 *
 * <p>Unlike JSON/XPath resolvers that break their read loop on pause and re-enter on resume,
 * DuckDB's {@code ResultSet} and Arrow reader are thread-bound — they cannot be accessed from a
 * different thread. This implementation therefore runs its entire emission loop inside
 * {@link #start()} and parks the producer thread via {@link LockSupport#park(Object)} when demand
 * is exhausted ({@link #parksInsideStart()} returns {@code true}).
 *
 * <p>The unpark is delivered by {@link PausableFluxBridge}: because this source parks inside
 * {@code start()}, the bridge calls {@link #resume()} on every downstream request — including
 * while {@code start()} is still on the stack. {@code resume()} is accordingly unpark-only and
 * safe to invoke from any thread at any time.
 *
 * <p>{@link #awaitDemand()} parks on the emitter's outstanding-demand counter, not on the
 * {@code paused} flag: every request updates the counter before the resume is delivered, so the
 * park condition can be re-derived at wake time even when a stale pause decision overwrote the
 * {@code paused} flag after a resume. {@link LockSupport}'s permit semantics cover the remaining
 * window — an unpark delivered between the condition check and the park makes that park return
 * immediately. The park loop also handles spurious wakeups.
 */
class DuckDbPausableSource implements PausableSource {

    private final Consumer<DuckDbPausableSource> task;

    private final LongSupplier outstandingDemand;

    private volatile boolean paused;
    private volatile boolean completed;
    private volatile boolean cancelled;
    private final AtomicReference<Thread> producerThread = new AtomicReference<>();

    /**
     * Creates a new pausable source.
     *
     * @param task the emission task to run; receives {@code this} so the task can call
     *     {@link #awaitDemand()} and {@link #isCancelled()}
     * @param outstandingDemand supplier of the bridge emitter's outstanding-demand counter (see
     *     {@link PausableFluxBridge.Emitter#outstandingDemand()}); the emission loop parks while
     *     it is negative
     */
    DuckDbPausableSource(Consumer<DuckDbPausableSource> task, LongSupplier outstandingDemand) {
        this.task = task;
        this.outstandingDemand = outstandingDemand;
    }

    @Override
    public void start() {
        producerThread.set(Thread.currentThread());
        task.accept(this);
    }

    @Override
    public void pause() {
        paused = true;
    }

    @Override
    public void resume() {
        paused = false;
        var thread = producerThread.get();
        if (thread != null) {
            LockSupport.unpark(thread);
        }
    }

    @Override
    public boolean isPaused() {
        return paused;
    }

    @Override
    public boolean isCompleted() {
        return completed;
    }

    @Override
    public boolean parksInsideStart() {
        return true;
    }

    /**
     * Marks this source as completed. Called by the emission task after all rows have been emitted.
     */
    void complete() {
        completed = true;
    }

    /**
     * Returns {@code true} if the subscription has been canceled. The emission loop should check
     * this to exit early.
     */
    boolean isCancelled() {
        return cancelled;
    }

    /**
     * Cancels the source. Called on subscription disposal to ensure the producer thread exits
     * cleanly.
     */
    void cancel() {
        cancelled = true;
        var thread = producerThread.get();
        if (thread != null) {
            LockSupport.unpark(thread);
        }
    }

    /**
     * Called by the emission loop after each {@code emitter.next()} call. Parks the producer
     * thread while emission has overrun demand (outstanding demand negative) and the source is not
     * canceled. The park condition is re-read from the demand counter on every wakeup, so a
     * request that arrived at any point relative to the pause decision — before the park, or while
     * parked — always lets the loop proceed.
     */
    void awaitDemand() {
        while (outstandingDemand.getAsLong() < 0L && !cancelled) {
            LockSupport.park(this);
        }
    }
}
