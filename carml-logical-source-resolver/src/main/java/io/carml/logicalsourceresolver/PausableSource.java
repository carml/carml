package io.carml.logicalsourceresolver;

/**
 * Abstraction over a push-based data source that can be paused and resumed. Used by
 * {@link PausableFluxBridge} to bridge push-based parsers (SAX/XMLDog, JSurfer) to reactive
 * {@code Flux} streams with proper backpressure support.
 *
 * <p>Implementations wrap parser-specific lifecycle (e.g. StAX reader pause/resume, byte-reading
 * loop park/unpark) behind a uniform interface.
 */
public interface PausableSource {

    /**
     * Starts the source. May block the calling thread (e.g. JSONPath read loop) or return
     * immediately (e.g. XPath sniff).
     *
     * @throws LogicalSourceResolverException if the source fails to start
     */
    void start();

    /** Pauses the source. Called from the emitting thread when demand is exhausted. */
    void pause();

    /**
     * Resumes the source. Called from the {@code onRequest} callback thread when demand recovers.
     * For sources where {@link #parksInsideStart()} is {@code true}, this is called on every
     * downstream request — potentially concurrently with a running {@link #start()} — and must be
     * safe to invoke from any thread at any point in the source's lifecycle.
     *
     * @throws LogicalSourceResolverException if the source fails to resume
     */
    void resume();

    /** Returns {@code true} if the source is currently paused. */
    boolean isPaused();

    /** Returns {@code true} if the source has completed producing items. */
    boolean isCompleted();

    /**
     * Indicates whether this source runs its entire emission loop inside {@link #start()} and parks
     * the producer thread when demand is exhausted, instead of returning from {@code start()} on
     * pause and re-entering on {@link #resume()}.
     *
     * <p>For sources returning {@code true}, {@link PausableFluxBridge} delivers {@link #resume()}
     * on every downstream request — including while {@code start()} is still running — because that
     * request is the only signal that can unpark the producer. Such sources must implement
     * {@code resume()} as unpark-only (safe to call from any thread at any time), and must derive
     * their park condition from state every request updates (e.g. the emitter's outstanding-demand
     * counter, see {@link PausableFluxBridge.Emitter#outstandingDemand()}) rather than from a flag
     * that a racing pause decision can overwrite after the resume was delivered.
     *
     * <p>Such a source blocks the thread that subscribes to the bridge. A
     * {@code subscribeOn(scheduler)} above the bridge sends each request from another thread to
     * that same thread, behind the parked producer, and the pipeline stops. Use
     * {@code subscribeOn(scheduler, false)} there.
     *
     * <p>Sources returning {@code false} (the default) follow the break-and-return model:
     * {@code start()} returns when paused, and {@code resume()} — which re-enters the read loop —
     * is only invoked after {@code start()} has returned.
     */
    default boolean parksInsideStart() {
        return false;
    }
}
