package io.carml.util;

import static io.carml.util.Fluxes.concatAfter;
import static io.carml.util.Fluxes.concatSequential;
import static org.assertj.core.api.Assertions.assertThat;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

class FluxesTest {

    /**
     * The operator {@link Flux#concat(Iterable)} assembles. Its varargs sibling,
     * {@link Flux#concatWith(org.reactivestreams.Publisher)} and
     * {@link Mono#thenMany(org.reactivestreams.Publisher)} assemble {@code FluxConcatArray}, whose
     * demand arbiter loses a concurrent request across a source switch when the completing source
     * emitted nothing — the defect these helpers exist to avoid. Asserting the operator identity
     * pins that choice deterministically; {@link FluxesConcurrentDemandTest} exercises the resulting
     * behaviour under concurrent demand, where the race is only probabilistically observable.
     */
    private static final String CONCAT_ITERABLE_OPERATOR = "FluxConcatIterable";

    @Test
    void concatSequential_listOfSources_assemblesConcatIterableOperator() {
        var concatenated = concatSequential(List.of(Flux.just("a"), Flux.just("b")));

        assertThat(concatenated.getClass().getSimpleName()).isEqualTo(CONCAT_ITERABLE_OPERATOR);
    }

    @Test
    void concatSequential_twoSources_assemblesConcatIterableOperator() {
        var concatenated = concatSequential(Flux.just("a"), Flux.just("b"));

        assertThat(concatenated.getClass().getSimpleName()).isEqualTo(CONCAT_ITERABLE_OPERATOR);
    }

    @Test
    void concatSequential_twoNonEmptySources_emitsInOrderAndCompletes() {
        StepVerifier.create(concatSequential(Flux.just("a", "b"), Flux.just("c")))
                .expectNext("a", "b", "c")
                .verifyComplete();
    }

    @Test
    void concatSequential_emptyFirstSource_emitsSecondSourceAndCompletes() {
        StepVerifier.create(concatSequential(Flux.<String>empty(), Flux.just("a", "b")))
                .expectNext("a", "b")
                .verifyComplete();
    }

    @Test
    void concatSequential_listWithInterleavedEmptySources_emitsRemainderInOrderAndCompletes() {
        var sources = List.of(Flux.<String>empty(), Flux.just("a"), Flux.<String>empty(), Flux.just("b"));

        StepVerifier.create(concatSequential(sources)).expectNext("a", "b").verifyComplete();
    }

    @Test
    void concatSequential_emptyList_completesWithoutEmitting() {
        StepVerifier.create(concatSequential(List.<Flux<String>>of())).verifyComplete();
    }

    @Test
    void concatSequential_deferredSecondSource_subscribesOnlyOnceFirstCompletes() {
        var deferrals = new AtomicInteger();
        var deferred = Flux.defer(() -> {
            deferrals.incrementAndGet();
            return Flux.just("b");
        });

        var concatenated = concatSequential(Flux.just("a"), deferred);

        assertThat(deferrals)
                .as("assembling the concatenation must not evaluate the deferred source")
                .hasValue(0);

        StepVerifier.create(concatenated).expectNext("a", "b").verifyComplete();

        assertThat(deferrals).hasValue(1);
    }

    @Test
    void concatAfter_leadingMonoAndTail_assemblesConcatIterableOperator() {
        var concatenated = concatAfter(Mono.empty(), Flux.just("a"));

        assertThat(concatenated.getClass().getSimpleName()).isEqualTo(CONCAT_ITERABLE_OPERATOR);
    }

    /**
     * A leading {@link Mono}{@code <Void>} never emits a value, so routing it through a value-mapping
     * operator such as {@code flatMapMany} silently yields an empty result instead of the tail's
     * values. Asserting the emitted values — not merely that the sequence terminates — is what
     * separates this helper from that mistake.
     */
    @Test
    void concatAfter_completedLeading_emitsEveryTailValue() {
        StepVerifier.create(concatAfter(Mono.empty(), Flux.just("a", "b")))
                .expectNext("a", "b")
                .verifyComplete();
    }

    @Test
    void concatAfter_emptyTail_completesWithoutEmitting() {
        StepVerifier.create(concatAfter(Mono.empty(), Flux.<String>empty())).verifyComplete();
    }

    @Test
    void concatAfter_deferredTail_runsLeadingFirstAndOnlyOnSubscribe() {
        var events = new ArrayList<String>();
        Mono<Void> leading = Mono.fromRunnable(() -> events.add("leading"));
        var tail = Flux.defer(() -> {
            events.add("tail");
            return Flux.just("a");
        });

        var concatenated = concatAfter(leading, tail);

        assertThat(events)
                .as("assembling the concatenation must not run the leading work or evaluate the tail")
                .isEmpty();

        StepVerifier.create(concatenated).expectNext("a").verifyComplete();

        assertThat(events)
                .as("the leading work must complete before the tail is subscribed to")
                .containsExactly("leading", "tail");
    }

    @Test
    void concatAfter_failingLeading_propagatesErrorWithoutSubscribingToTail() {
        var subscriptions = new AtomicInteger();
        var tail = Flux.defer(() -> {
            subscriptions.incrementAndGet();
            return Flux.just("a");
        });

        StepVerifier.create(concatAfter(Mono.error(new IllegalStateException("leading failed")), tail))
                .verifyErrorMessage("leading failed");

        assertThat(subscriptions).hasValue(0);
    }
}
