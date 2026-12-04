package io.carml.util;

import java.util.List;
import lombok.experimental.UtilityClass;
import org.reactivestreams.Publisher;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/**
 * Sequential concatenation helpers that always route through {@link Flux#concat(Iterable)}.
 *
 * <p>The varargs {@code Flux.concat(...)} and {@link Flux#concatWith(Publisher)} overloads are
 * backed by {@code FluxConcatArray}, which drops a concurrent {@code request} signal when one of its
 * sources completes without emitting: it skips its demand-deactivation step in that case, so a
 * request racing the source switch is delivered to the previous, already-terminated subscription.
 * The dropped demand means the next source is never asked for anything, and the sequence stalls
 * without ever terminating.
 *
 * <p>Fluxes assembled here are consumed under a concurrent {@code flatMap}, where demand
 * replenishment can arrive on a different thread than the one producing the values, so that race is
 * reachable and deadlocks the mapping pipeline. {@link Flux#concat(Iterable)} uses a different,
 * unaffected arbiter.
 *
 * <p>This class sits in commons so every module can reach it, and all of them concatenate
 * exclusively through it: a source-scanning test enforces that no main source outside this class
 * calls {@code Flux.concat}, {@code concatWith}, {@code thenMany} or {@code startWith}, each of
 * which assembles the affected operator.
 */
@UtilityClass
public class Fluxes {

    /**
     * Concatenates the given sources in order, subscribing to each only after the previous one has
     * completed. Sources are not subscribed to at assembly time, so deferred suppliers stay lazy.
     *
     * @param sources the sources to concatenate, in emission order
     * @param <T> the emitted value type
     * @return a {@link Flux} emitting each source's values in turn
     */
    public static <T> Flux<T> concatSequential(List<? extends Publisher<? extends T>> sources) {
        return Flux.concat(sources);
    }

    /**
     * Concatenates two sources in order, subscribing to {@code second} only after {@code first} has
     * completed. Replaces {@link Flux#concatWith(Publisher)}.
     *
     * @param first the source to emit first
     * @param second the source to emit once {@code first} completes
     * @param <T> the emitted value type
     * @return a {@link Flux} emitting {@code first}'s values followed by {@code second}'s
     */
    public static <T> Flux<T> concatSequential(Publisher<? extends T> first, Publisher<? extends T> second) {
        return concatSequential(List.of(first, second));
    }

    /**
     * Runs {@code leading} to completion, then subscribes to {@code tail} and emits its values.
     * Replaces {@link Mono#thenMany(Publisher)}.
     *
     * <p>{@code thenMany} is assembled as {@code Flux.concat(ignoreElement(), other)} — the two-arg
     * overload, hence {@code FluxConcatArray} — whose leading source is empty <em>by construction</em>
     * rather than only when the data happens to produce nothing. Every subscription therefore crosses
     * the source switch that loses a concurrent request, making it a strictly worse shape than the
     * one described on this class.
     *
     * <p>Rewriting such a call as {@code leading.then(...)} followed by {@code flatMapMany} is
     * <em>not</em> an equivalent escape: a {@link Mono}{@code <Void>} never emits a value, so the
     * mapper never runs and the result completes empty. Use this method, which preserves
     * {@code tail}'s output.
     *
     * @param leading the work to complete before {@code tail} is subscribed to; emits nothing itself
     * @param tail the source supplying the emitted values
     * @param <T> the emitted value type
     * @return a {@link Flux} emitting {@code tail}'s values once {@code leading} has completed
     */
    public static <T> Flux<T> concatAfter(Mono<Void> leading, Publisher<? extends T> tail) {
        // Safe: a Mono<Void> never emits, so no value of the wrong type can reach the subscriber.
        // Reactor's own thenMany performs the identical unchecked cast for the same reason.
        @SuppressWarnings("unchecked")
        Publisher<? extends T> lead = (Publisher<? extends T>) leading.flux();

        return concatSequential(List.of(lead, tail));
    }
}
