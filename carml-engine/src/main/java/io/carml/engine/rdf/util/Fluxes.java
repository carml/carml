package io.carml.engine.rdf.util;

import java.util.List;
import lombok.experimental.UtilityClass;
import org.reactivestreams.Publisher;
import reactor.core.publisher.Flux;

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
 * <p>Engine code concatenates exclusively through this class; a source-scanning test enforces that
 * neither {@code Flux.concat} nor {@code concatWith} is called anywhere else in the engine.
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
        return Flux.concat(List.of(first, second));
    }
}
