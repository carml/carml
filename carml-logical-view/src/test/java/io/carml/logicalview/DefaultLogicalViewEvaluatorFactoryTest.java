package io.carml.logicalview;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

import io.carml.model.LogicalView;
import org.junit.jupiter.api.Test;

class DefaultLogicalViewEvaluatorFactoryTest {

    private final DefaultLogicalViewEvaluatorFactory factory = new DefaultLogicalViewEvaluatorFactory();

    @Test
    void match_givenAnyLogicalView_thenAlwaysReturnsMatch() {
        var view = mock(LogicalView.class);

        var result = factory.match(view);

        assertThat(result).isPresent();
    }

    @Test
    void match_givenAnyLogicalView_thenWeakScore() {
        var view = mock(LogicalView.class);

        var result = factory.match(view);

        assertThat(result).isPresent();
        assertThat(result.get().getMatchScore().getScore()).isEqualTo(1);
    }

    @Test
    void match_givenAnyLogicalView_thenReturnsDefaultLogicalViewEvaluator() {
        var view = mock(LogicalView.class);

        var result = factory.match(view);

        assertThat(result).isPresent();
        assertThat(result.get().getLogicalViewEvaluator()).isInstanceOf(DefaultLogicalViewEvaluator.class);
    }
}
