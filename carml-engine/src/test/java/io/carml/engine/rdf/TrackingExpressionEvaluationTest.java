package io.carml.engine.rdf;

import static org.assertj.core.api.Assertions.assertThat;

import io.carml.logicalsourceresolver.ExpressionEvaluation;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import org.junit.jupiter.api.Test;

class TrackingExpressionEvaluationTest {

    @Test
    void givenExpressionThatProducesResult_whenApply_thenTrackExpression() {
        // Given
        ExpressionEvaluation delegate = expression -> Optional.of(List.of("value"));
        Set<String> matchedExpressions = TrackingExpressionEvaluation.createMatchedExpressionsSet();
        var tracking = TrackingExpressionEvaluation.of(delegate, matchedExpressions);

        // When
        var result = tracking.apply("$.name");

        // Then
        assertThat(result).isPresent();
        assertThat(matchedExpressions).containsExactly("$.name");
    }

    @Test
    void givenExpressionThatProducesEmpty_whenApply_thenDoNotTrackExpression() {
        // Given
        ExpressionEvaluation delegate = expression -> Optional.empty();
        Set<String> matchedExpressions = TrackingExpressionEvaluation.createMatchedExpressionsSet();
        var tracking = TrackingExpressionEvaluation.of(delegate, matchedExpressions);

        // When
        var result = tracking.apply("$.nonExistent");

        // Then
        assertThat(result).isNotPresent();
        assertThat(matchedExpressions).isEmpty();
    }

    @Test
    void givenMultipleExpressions_whenApply_thenTrackOnlyMatchedOnes() {
        // Given
        ExpressionEvaluation delegate = expression -> {
            if ("$.name".equals(expression)) {
                return Optional.of(List.of("Venus"));
            }
            return Optional.empty();
        };
        Set<String> matchedExpressions = TrackingExpressionEvaluation.createMatchedExpressionsSet();
        var tracking = TrackingExpressionEvaluation.of(delegate, matchedExpressions);

        // When
        tracking.apply("$.name");
        tracking.apply("$.nonExistent");
        tracking.apply("$.alsoNonExistent");

        // Then
        assertThat(matchedExpressions).hasSize(1);
        assertThat(matchedExpressions).containsExactly("$.name");
    }

    @Test
    void givenExpressionThatProducesEmptyList_whenApply_thenTrackExpression() {
        // Given - Optional.of(emptyList) means the key structurally exists but holds no values
        ExpressionEvaluation delegate = expression -> Optional.of(List.of());
        Set<String> matchedExpressions = TrackingExpressionEvaluation.createMatchedExpressionsSet();
        var tracking = TrackingExpressionEvaluation.of(delegate, matchedExpressions);

        // When
        var result = tracking.apply("$.emptyArray");

        // Then
        assertThat(result).isPresent();
        assertThat(matchedExpressions).containsExactly("$.emptyArray");
    }

    @Test
    void givenSharedMatchedSet_whenMultipleTrackersApply_thenAccumulateMatches() {
        // Given
        Set<String> matchedExpressions = TrackingExpressionEvaluation.createMatchedExpressionsSet();

        ExpressionEvaluation delegate1 = expression -> {
            if ("$.name".equals(expression)) {
                return Optional.of(List.of("Venus"));
            }
            return Optional.empty();
        };

        ExpressionEvaluation delegate2 = expression -> {
            if ("$.age".equals(expression)) {
                return Optional.of(List.of("25"));
            }
            return Optional.empty();
        };

        var tracker1 = TrackingExpressionEvaluation.of(delegate1, matchedExpressions);
        var tracker2 = TrackingExpressionEvaluation.of(delegate2, matchedExpressions);

        // When
        tracker1.apply("$.name");
        tracker2.apply("$.age");

        // Then
        assertThat(matchedExpressions).hasSize(2);
        assertThat(matchedExpressions).contains("$.name");
        assertThat(matchedExpressions).contains("$.age");
    }
}
