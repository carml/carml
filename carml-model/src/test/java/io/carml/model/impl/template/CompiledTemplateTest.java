package io.carml.model.impl.template;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.carml.model.Template;
import io.carml.model.Template.ReferenceExpression;
import io.carml.model.Template.Segment;
import io.carml.model.impl.CarmlTemplate;
import io.carml.model.impl.CarmlTemplate.ExpressionSegment;
import io.carml.model.impl.CarmlTemplate.TextSegment;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.function.UnaryOperator;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

class CompiledTemplateTest {

    static Stream<Arguments> templateSource() {
        return Stream.of(
                // Text only, no expression segments
                Arguments.of("foo-bar", Map.of(), List.of("foo-bar")),
                Arguments.of("", Map.of(), List.of("")),
                // Single expression
                Arguments.of("{foo}", Map.of("foo", List.of("a")), List.of("a")),
                Arguments.of("http://ex.org/{id}", Map.of("id", List.of("1")), List.of("http://ex.org/1")),
                Arguments.of("{foo}-suffix", Map.of("foo", List.of("a")), List.of("a-suffix")),
                Arguments.of("prefix-{foo}", Map.of("foo", List.of("a")), List.of("prefix-a")),
                Arguments.of("pre{foo}post", Map.of("foo", List.of("a")), List.of("preapost")),
                // Single expression, multiple values
                Arguments.of(
                        "http://ex.org/{id}",
                        Map.of("id", List.of("1", "2")),
                        List.of("http://ex.org/1", "http://ex.org/2")),
                // Duplicate values are preserved, not deduplicated
                Arguments.of("{foo}", Map.of("foo", List.of("a", "a")), List.of("a", "a")),
                // Single expression, no values: the whole template yields nothing
                Arguments.of("http://ex.org/{id}", Map.of("id", List.of()), List.of()),
                // Adjacent expressions with no text between them
                Arguments.of("{foo}{bar}", Map.of("foo", List.of("a"), "bar", List.of("b")), List.of("ab")),
                Arguments.of("{foo}{bar}", Map.of("foo", List.of("a", "A"), "bar", List.of("b")), List.of("ab", "Ab")),
                // Leading and trailing text around several expressions
                Arguments.of("x{foo}y{bar}z", Map.of("foo", List.of("a"), "bar", List.of("b")), List.of("xaybz")),
                // Multiple expressions, all single-valued
                Arguments.of(
                        "http://ex.org/{type}/{id}",
                        Map.of("type", List.of("person"), "id", List.of("7")),
                        List.of("http://ex.org/person/7")),
                // Multiple expressions, one multi-valued: cartesian product
                Arguments.of(
                        "{foo}-{bar}",
                        Map.of("foo", List.of("f1"), "bar", List.of("b1", "b2")),
                        List.of("f1-b1", "f1-b2")),
                Arguments.of(
                        "{foo}-{bar}",
                        Map.of("foo", List.of("f1", "f2"), "bar", List.of("b1", "b2")),
                        List.of("f1-b1", "f1-b2", "f2-b1", "f2-b2")),
                // Multiple expressions, one empty: the whole template yields nothing
                Arguments.of("{foo}-{bar}", Map.of("foo", List.of(), "bar", List.of("b1", "b2")), List.of()),
                Arguments.of("{foo}-{bar}", Map.of("foo", List.of("f1"), "bar", List.of()), List.of()),
                // The same reference used twice: each segment resolves independently
                Arguments.of("{id}/{id}", Map.of("id", List.of("1")), List.of("1/1")),
                Arguments.of("{id}/{id}", Map.of("id", List.of("1", "2")), List.of("1/1", "1/2", "2/1", "2/2")),
                Arguments.of("{id}/{id}", Map.of("id", List.of()), List.of()),
                // Three expressions
                Arguments.of(
                        "{a}/{b}/{c}",
                        Map.of("a", List.of("1"), "b", List.of("2"), "c", List.of("3")),
                        List.of("1/2/3")),
                Arguments.of(
                        "{a}/{b}/{c}",
                        Map.of("a", List.of("1"), "b", List.of("2", "3"), "c", List.of("4")),
                        List.of("1/2/4", "1/3/4")),
                // Values longer than the assumed render size, and values needing no encoding here
                Arguments.of(
                        "http://ex.org/{id}",
                        Map.of("id", List.of("a-very-long-identifier-value-well-past-the-assumed-length")),
                        List.of("http://ex.org/a-very-long-identifier-value-well-past-the-assumed-length")),
                Arguments.of("{foo}", Map.of("foo", List.of("ünïcødé ✓")), List.of("ünïcødé ✓")),
                Arguments.of("{foo}", Map.of("foo", List.of("")), List.of("")),
                // Escaped braces are text, not expressions
                Arguments.of("\\{literal\\}-{foo}", Map.of("foo", List.of("a")), List.of("{literal}-a")));
    }

    @ParameterizedTest
    @MethodSource("templateSource")
    void givenTemplateAndValues_whenEvaluate_thenMatchesExpectedAndLegacyEvaluation(
            String templateString, Map<String, List<String>> values, List<String> expected) {
        // Given
        var template = TemplateParser.getInstance().parse(templateString);

        // When
        var compiledResult = CompiledTemplate.of(template)
                .evaluate((expressionIndex, expression) -> values.get(expression.getValue()));

        // Then
        assertThat(compiledResult).isEqualTo(expected);
        assertThat(compiledResult).isEqualTo(legacyEvaluate(template, values));
    }

    /**
     * Evaluates through the pre-existing per-row evaluation path, as the equivalence oracle.
     */
    private static List<String> legacyEvaluate(Template template, Map<String, List<String>> values) {
        var builder = TemplateEvaluation.builder().template(template);
        template.getReferenceExpressions()
                .forEach(expression -> builder.bind(expression, expr -> values.get(expr.getValue())));

        return builder.build().get();
    }

    @Test
    void givenTemplateWithRepeatedReference_whenGetExpressions_thenOnePerExpressionSegmentInOrder() {
        // Given
        var template = TemplateParser.getInstance().parse("{a}-{b}-{a}");

        // When
        var expressions = CompiledTemplate.of(template).getExpressions();

        // Then
        assertThat(expressions).map(ReferenceExpression::getValue).containsExactly("a", "b", "a");
    }

    @Test
    void givenTemplate_whenEvaluate_thenExpressionIndexMatchesExpressionPosition() {
        // Given
        var template = TemplateParser.getInstance().parse("{a}-{b}-{a}");
        var compiled = CompiledTemplate.of(template);
        var expressions = compiled.getExpressions();

        // When — resolve each segment to its own index, proving the index addresses the caller's
        // per-expression state positionally
        var result = compiled.evaluate((expressionIndex, expression) -> {
            assertThat(expression).isSameAs(expressions.get(expressionIndex));
            return List.of(String.valueOf(expressionIndex));
        });

        // Then
        assertThat(result).containsExactly("0-1-2");
    }

    @Test
    void givenTemplateWithoutExpressions_whenEvaluate_thenResolverIsNotCalled() {
        // Given
        var compiled = CompiledTemplate.of(TemplateParser.getInstance().parse("no-expressions-here"));

        // When
        var result = compiled.evaluate((expressionIndex, expression) -> {
            throw new AssertionError("resolver must not be called for a template without expressions");
        });

        // Then
        assertThat(result).containsExactly("no-expressions-here");
    }

    @Test
    void givenCarmlTemplate_whenOfCalledRepeatedly_thenCompiledFormIsMemoized() {
        // Given
        var template = TemplateParser.getInstance().parse("http://ex.org/{id}");

        // When
        var first = CompiledTemplate.of(template);
        var second = CompiledTemplate.of(template);

        // Then
        assertThat(first).isSameAs(second);
    }

    @Test
    void givenAdaptedTemplate_whenCompiled_thenIndependentOfTheTemplateItWasAdaptedFrom() {
        // Given — a template whose compiled form is already memoized
        var template = TemplateParser.getInstance().parse("http://ex.org/{id}");
        var compiled = CompiledTemplate.of(template);

        // When — expressions are renamed, as join prefixing does
        var adapted = template.adaptExpressions(reference -> "parent_" + reference);
        var adaptedCompiled = CompiledTemplate.of(adapted);

        // Then — the adapted template compiles to its own form, resolving the renamed references
        assertThat(adaptedCompiled).isNotSameAs(compiled);
        assertThat(adaptedCompiled.getExpressions())
                .map(ReferenceExpression::getValue)
                .containsExactly("parent_id");

        var values = Map.of("id", List.of("1"), "parent_id", List.of("2"));
        assertThat(adaptedCompiled.evaluate((expressionIndex, expression) -> values.get(expression.getValue())))
                .containsExactly("http://ex.org/2");
        assertThat(compiled.evaluate((expressionIndex, expression) -> values.get(expression.getValue())))
                .containsExactly("http://ex.org/1");
    }

    @Test
    void givenTemplatesWithEqualStructure_whenCompared_thenMemoizedFormDoesNotAffectEquality() {
        // Given
        var template = TemplateParser.getInstance().parse("http://ex.org/{id}");
        var equalTemplate = TemplateParser.getInstance().parse("http://ex.org/{id}");

        // When — compiling only one of them must not change how the two compare
        var unused = CompiledTemplate.of(template);

        // Then
        assertThat(unused).isNotNull();
        assertThat(template).isEqualTo(equalTemplate).hasSameHashCodeAs(equalTemplate);
        assertThat(template.toString()).isEqualTo(equalTemplate.toString());
    }

    @Test
    void givenTemplateWithUnresolvableSegment_whenCompile_thenThrowsTemplateException() {
        // Given — a template whose expression segment has no corresponding reference expression
        var orphanSegment = new ExpressionSegment(0, "orphan");
        Template template = new Template() {

            @Override
            public List<Segment> getSegments() {
                return List.of(new TextSegment("pre-"), orphanSegment);
            }

            @Override
            public Set<ReferenceExpression> getReferenceExpressions() {
                return Set.of();
            }

            @Override
            public Map<ExpressionSegment, ReferenceExpression> getExpressionSegmentMap() {
                return Map.of();
            }

            @Override
            public String toTemplateString() {
                return "pre-{orphan}";
            }

            @Override
            public Template adaptExpressions(UnaryOperator<String> referenceExpressionAdapter) {
                return this;
            }
        };

        // When / Then — a template that is not a CarmlTemplate compiles without memoization, and the
        // unresolvable segment is rejected at compile time rather than per row
        assertThatThrownBy(() -> CompiledTemplate.of(template))
                .isInstanceOf(TemplateException.class)
                .hasMessageContaining("no reference expression instance present");
    }

    @Test
    void givenOneCompiledTemplate_whenEvaluatedConcurrently_thenEachRenderIsIntact() throws Exception {
        // Given — one compiled template shared by many threads, as the statement pipeline shares an
        // evaluation across concurrently mapped rows
        var compiled = CompiledTemplate.of(TemplateParser.getInstance().parse("http://ex.org/{type}/{id}"));
        var threads = 8;
        var rendersPerThread = 2_000;
        var executor = Executors.newFixedThreadPool(threads);

        try {
            var ready = new CountDownLatch(threads);
            var start = new CountDownLatch(1);

            var futures = IntStream.range(0, threads)
                    .mapToObj(thread -> executor.submit(() -> {
                        ready.countDown();
                        start.await();
                        var mismatches = new ArrayList<String>();
                        for (var i = 0; i < rendersPerThread; i++) {
                            // A value long enough that a shared render buffer would interleave visibly
                            var id = "%d-%s".formatted(i, "x".repeat(64));
                            var rendered = compiled.evaluate((expressionIndex, expression) ->
                                    List.of(expressionIndex == 0 ? "t%d".formatted(thread) : id));
                            var expected = "http://ex.org/t%d/%s".formatted(thread, id);
                            if (!List.of(expected).equals(rendered)) {
                                mismatches.add("expected %s but rendered %s".formatted(expected, rendered));
                            }
                        }
                        return mismatches;
                    }))
                    .toList();

            // When
            ready.await();
            start.countDown();

            // Then
            for (var future : futures) {
                assertThat(future.get(60, TimeUnit.SECONDS)).isEmpty();
            }
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    void givenCarmlTemplateBuiltDirectly_whenEvaluate_thenRendersSegments() {
        // Given — bypassing the parser, as adaptExpressions does
        var template = CarmlTemplate.of(List.of(new TextSegment("a/"), new ExpressionSegment(0, "x")));
        var expressionValues = Map.of("x", List.of("1", "2"));

        // When
        var result = CompiledTemplate.of(template)
                .evaluate((expressionIndex, expression) -> expressionValues.get(expression.getValue()));

        // Then
        assertThat(result).containsExactly("a/1", "a/2");
        assertThat(result).isEqualTo(legacyEvaluate(template, expressionValues));
    }
}
