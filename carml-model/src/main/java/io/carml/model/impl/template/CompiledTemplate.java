package io.carml.model.impl.template;

import static io.carml.util.CartesianProduct.listCartesianProduct;

import io.carml.model.Template;
import io.carml.model.Template.ReferenceExpression;
import io.carml.model.impl.CarmlTemplate;
import io.carml.model.impl.CarmlTemplate.ExpressionSegment;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/**
 * Precompiled, reusable form of a {@link Template}, for evaluating the same template against many
 * rows.
 *
 * <p>A {@code CompiledTemplate} resolves everything that is fixed by the template once — the ordered
 * segments, each expression segment's {@link ReferenceExpression}, the expression count, and the
 * constant result of a template without expressions — leaving only value resolution and rendering
 * per row.
 *
 * <h2>Value resolution</h2>
 *
 * <p>Values are supplied by the caller through a {@link ValueResolver}, so this class stays agnostic
 * of how they are produced (raw string extraction, canonical lexical form, IRI-safe
 * percent-encoding, …). Each expression segment is resolved independently and identified by its
 * <em>expression index</em>: its 0-based ordinal among the template's expression segments, in
 * template order. Callers that hold per-expression state (a value transform, a field name, a
 * precomputed validation flag) can therefore keep it in a plain array indexed by that ordinal, built
 * once from {@link #getExpressions()}, and avoid a per-row lookup.
 *
 * <p>Each expression segment is resolved separately even when two segments reference the same
 * expression, so a template such as {@code {id}/{id}} resolves its reference twice.
 *
 * <h2>Rendering and RML semantics</h2>
 *
 * <ul>
 *   <li>When every expression resolves to exactly one value, the result is rendered directly into a
 *       single {@link StringBuilder} — no intermediate per-segment collections, no cartesian
 *       product.
 *   <li>When any expression resolves to more than one value, the result is the cartesian product
 *       across all segments, in the same order as a nested iteration over the segments.
 *   <li>When any expression resolves to no value at all, the whole template yields no result, which
 *       is how a missing field suppresses the terms derived from it.
 * </ul>
 *
 * <p>A compiled template holds no per-row state and is safe to share across threads and rows.
 * Instances are obtained with {@link #of(Template)}, which reuses the compiled form memoized on
 * {@link CarmlTemplate}.
 */
public final class CompiledTemplate {

    /**
     * Resolves the values of one expression segment for the current row.
     */
    @FunctionalInterface
    public interface ValueResolver {

        /**
         * @param expressionIndex the 0-based ordinal of the expression segment in template order
         * @param expression the reference expression the segment resolved to at compile time
         * @return the values for this segment: empty to suppress the template, a single value for
         *     the common case, or several values to expand
         */
        List<String> resolve(int expressionIndex, ReferenceExpression expression);
    }

    /**
     * One resolved segment: either literal text ({@code expressionIndex < 0}) or an expression
     * segment carrying its ordinal and resolved reference expression.
     */
    private record CompiledSegment(String text, int expressionIndex, ReferenceExpression expression) {

        static CompiledSegment text(String text) {
            return new CompiledSegment(text, -1, null);
        }

        static CompiledSegment expression(int expressionIndex, ReferenceExpression expression) {
            return new CompiledSegment(null, expressionIndex, expression);
        }

        boolean isExpression() {
            return expressionIndex >= 0;
        }
    }

    // Assumed rendered length of one expression value, used only to size the render buffer so the
    // common case does not have to grow it.
    private static final int ASSUMED_EXPRESSION_LENGTH = 16;

    private final CompiledSegment[] segments;

    private final List<ReferenceExpression> expressions;

    // Precomputed result of a template without expression segments; null otherwise.
    private final List<String> constantResult;

    private final int assumedLength;

    private CompiledTemplate(
            CompiledSegment[] segments,
            List<ReferenceExpression> expressions,
            List<String> constantResult,
            int assumedLength) {
        this.segments = segments;
        this.expressions = expressions;
        this.constantResult = constantResult;
        this.assumedLength = assumedLength;
    }

    /**
     * Returns the compiled form of the given template, reusing the form memoized on
     * {@link CarmlTemplate} where possible. Prefer this over {@link #compile(Template)} for
     * templates that are compiled repeatedly.
     */
    public static CompiledTemplate of(Template template) {
        return template instanceof CarmlTemplate carmlTemplate
                ? carmlTemplate.getCompiledTemplate()
                : compile(template);
    }

    /**
     * Compiles the given template, always building a fresh instance. {@link CarmlTemplate} calls
     * this to populate its memoized compiled form; other callers should use {@link #of(Template)}.
     */
    public static CompiledTemplate compile(Template template) {
        var templateSegments = template.getSegments();
        var expressionSegmentMap = template.getExpressionSegmentMap();

        var compiledSegments = new CompiledSegment[templateSegments.size()];
        var resolvedExpressions = new ArrayList<ReferenceExpression>();
        var assumedLength = 0;

        for (var i = 0; i < compiledSegments.length; i++) {
            var segment = templateSegments.get(i);
            if (segment instanceof ExpressionSegment expressionSegment) {
                var expression = expressionSegmentMap.get(expressionSegment);
                if (expression == null) { // Should never occur; resolved here rather than per row.
                    throw new TemplateException(
                            "no reference expression instance present corresponding to segment %s".formatted(segment));
                }
                compiledSegments[i] = CompiledSegment.expression(resolvedExpressions.size(), expression);
                resolvedExpressions.add(expression);
                assumedLength += ASSUMED_EXPRESSION_LENGTH;
            } else {
                var text = segment.getValue();
                compiledSegments[i] = CompiledSegment.text(text);
                assumedLength += text.length();
            }
        }

        var constantResult = resolvedExpressions.isEmpty() ? List.of(renderText(compiledSegments)) : null;

        return new CompiledTemplate(compiledSegments, List.copyOf(resolvedExpressions), constantResult, assumedLength);
    }

    private static String renderText(CompiledSegment[] segments) {
        var builder = new StringBuilder();
        for (var segment : segments) {
            builder.append(segment.text());
        }
        return builder.toString();
    }

    /**
     * Returns the reference expressions of this template's expression segments, in template order —
     * one entry per expression <em>segment</em>, not per distinct referenced field. The position of
     * an expression in this list is the {@code expressionIndex} its segment is resolved with, so
     * callers can precompute per-expression state into an array of the same size. Two segments
     * referencing the same field contribute two entries, whose
     * {@link ReferenceExpression#getValue() values} are equal while the expressions themselves are
     * distinct.
     */
    public List<ReferenceExpression> getExpressions() {
        return expressions;
    }

    /**
     * Evaluates this template for one row.
     *
     * @param valueResolver resolves each expression segment's values
     * @return the rendered values, or an empty list if any expression resolved to no value
     */
    public List<String> evaluate(ValueResolver valueResolver) {
        return switch (expressions.size()) {
            case 0 -> constantResult;
            case 1 -> evaluateSingleExpression(valueResolver);
            default -> evaluateMultipleExpressions(valueResolver);
        };
    }

    private List<String> evaluateSingleExpression(ValueResolver valueResolver) {
        var values = valueResolver.resolve(0, expressions.getFirst());

        if (values.isEmpty()) {
            return List.of();
        }

        // The only multi-valued slot is the expression itself, so each of its values renders once
        // and there is no product to take.
        return values.size() == 1
                ? List.of(render(values.getFirst()))
                : values.stream().map(this::render).toList();
    }

    /** Renders the one-expression case, where every expression segment takes the same value. */
    private String render(String expressionValue) {
        var builder = new StringBuilder(assumedLength);
        for (var segment : segments) {
            builder.append(segment.isExpression() ? expressionValue : segment.text());
        }
        return builder.toString();
    }

    private List<String> evaluateMultipleExpressions(ValueResolver valueResolver) {
        var resolvedValues = new ArrayList<List<String>>(expressions.size());
        var anyEmpty = false;
        var allSingleValued = true;

        // Every expression is resolved, even once one is known to be empty, so that resolution stays
        // observationally identical to evaluating each expression segment up front.
        for (var index = 0; index < expressions.size(); index++) {
            var values = valueResolver.resolve(index, expressions.get(index));
            resolvedValues.add(values);
            if (values.isEmpty()) {
                anyEmpty = true;
            } else if (values.size() > 1) {
                allSingleValued = false;
            }
        }

        if (anyEmpty) {
            return List.of();
        }

        return allSingleValued ? List.of(renderSingleValued(resolvedValues)) : expandCartesian(resolvedValues);
    }

    private String renderSingleValued(List<List<String>> resolvedValues) {
        // A fresh builder per call: evaluations are shared across rows that the statement pipeline
        // maps concurrently, so a builder held on the compiled template or its caller would be
        // written by several threads at once.
        var builder = new StringBuilder(assumedLength);
        for (var segment : segments) {
            builder.append(
                    segment.isExpression()
                            ? resolvedValues.get(segment.expressionIndex()).getFirst()
                            : segment.text());
        }
        return builder.toString();
    }

    private List<String> expandCartesian(List<List<String>> resolvedValues) {
        var segmentValues = Arrays.stream(segments)
                .map(segment -> segment.isExpression()
                        ? resolvedValues.get(segment.expressionIndex())
                        : List.of(segment.text()))
                .toList();

        return listCartesianProduct(segmentValues).stream()
                .map(values -> String.join("", values))
                .toList();
    }
}
