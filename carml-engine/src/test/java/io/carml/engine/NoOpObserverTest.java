package io.carml.engine;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatNoException;

import org.junit.jupiter.api.Test;

class NoOpObserverTest {

    @Test
    void getInstance_returnsSameInstance() {
        var first = NoOpObserver.getInstance();
        var second = NoOpObserver.getInstance();

        assertThat(first).isSameAs(second);
    }

    @Test
    void allCallbacks_withNullArgs_doNotThrow() {
        var observer = NoOpObserver.getInstance();

        // All default methods are no-ops; calling them with null should not throw
        assertThatNoException().isThrownBy(() -> {
            observer.onMappingStart(null);
            observer.onMappingComplete(null, null);
            observer.onCheckpoint(null, null);
            observer.onViewEvaluationStart(null, null);
            observer.onViewIteration(null, null);
            observer.onViewEvaluationComplete(null, 0, null);
            observer.onStatementGenerated(null, null, null, java.util.Set.of());
            observer.onIterationDeduplicated(null, null);
            observer.onError(null, null, null);
        });
    }
}
