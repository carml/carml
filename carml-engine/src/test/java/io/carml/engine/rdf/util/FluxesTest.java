package io.carml.engine.rdf.util;

import static io.carml.engine.rdf.util.Fluxes.concatSequential;
import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Flux;
import reactor.test.StepVerifier;

class FluxesTest {

    /**
     * The operator {@link Flux#concat(Iterable)} assembles. Its varargs sibling and
     * {@link Flux#concatWith(org.reactivestreams.Publisher)} assemble {@code FluxConcatArray}, whose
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
}
