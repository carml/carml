package io.carml.engine.rdf.benchmark;

import static io.carml.util.CartesianProduct.listCartesianProduct;
import static java.util.stream.Collectors.joining;
import static org.assertj.core.api.Assertions.assertThat;

import com.sun.management.ThreadMXBean;
import io.carml.engine.rdf.CanonicalRdfLexicalForm;
import io.carml.engine.rdf.RdfExpressionMapEvaluation;
import io.carml.functions.FunctionRegistry;
import io.carml.logicalsourceresolver.DatatypeMapper;
import io.carml.logicalsourceresolver.ExpressionEvaluation;
import io.carml.model.Template;
import io.carml.model.Template.ReferenceExpression;
import io.carml.model.Template.Segment;
import io.carml.model.impl.CarmlSubjectMap;
import io.carml.model.impl.CarmlTemplate.ExpressionSegment;
import io.carml.model.impl.CarmlTemplate.TextSegment;
import io.carml.model.impl.template.CompiledTemplate;
import io.carml.model.impl.template.TemplateParser;
import io.carml.util.IriSafeMaker;
import java.lang.management.ManagementFactory;
import java.text.Normalizer;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.function.UnaryOperator;
import java.util.stream.IntStream;
import lombok.extern.slf4j.Slf4j;
import org.eclipse.rdf4j.model.IRI;
import org.eclipse.rdf4j.model.vocabulary.XSD;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

/**
 * Mechanism-proof benchmark for compiling a template once per term map instead of rebuilding the
 * template evaluation per row.
 *
 * <p>Both arms produce the same template strings from the same row values; they differ only in how
 * the template is evaluated:
 *
 * <ul>
 *   <li><b>per-row</b> — the previous shape, reproduced in this file: a binding map built per row,
 *       one capturing binding lambda per reference expression, a binding-set check, then a segment
 *       map and a cartesian product.
 *   <li><b>compiled</b> — the template's structure and per-expression transforms resolved once, then
 *       a single-value render per row.
 * </ul>
 *
 * <p>Each scenario is measured twice:
 *
 * <ul>
 *   <li><b>template machinery</b> — a trivial value resolver on both sides, so the delta is the
 *       evaluation structure alone.
 *   <li><b>engine row path</b> — {@link RdfExpressionMapEvaluation} against a replica of its
 *       predecessor, so both sides also pay the per-value work a real subject template pays
 *       (source lookup, canonical lexical form, IRI-safe percent-encoding), which dilutes the delta
 *       to what a mapping actually saves.
 * </ul>
 *
 * <p>Allocation is measured with {@link ThreadMXBean#getThreadAllocatedBytes(long)} on the running
 * thread, which is a precise running counter unaffected by GC timing.
 *
 * <p>Excluded from normal test runs (in the {@code benchmark} package); run with:
 *
 * <pre>{@code
 * mvn test -pl carml-engine -Dcheckstyle.skip=true -Pbenchmark
 * }</pre>
 */
@Slf4j
@Tag("benchmark")
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class TemplateEvaluationAllocationBenchmarkTest {

    private static final int ROWS = 1_000_000;

    private static final int WARM_UP_ROWS = 200_000;

    private static final UnaryOperator<String> MAKE_IRI_SAFE = IriSafeMaker.create(Normalizer.Form.NFC, false);

    @Test
    void compiledTemplateAllocatesFarLessPerRowThanPerRowEvaluation() {
        var scenarios = List.of(
                new Scenario("1 expression", "http://example.org/person/{id}"),
                new Scenario("2 expressions", "http://example.org/{type}/{id}"),
                new Scenario("3 expressions", "http://example.org/{type}/{id}/{version}"));

        LOG.info("");
        LOG.info("=== Template evaluation allocation benchmark ({} rows) ===", ROWS);
        LOG.info(
                "{}",
                "%-16s | %-24s | %-9s | %14s | %12s | %13s"
                        .formatted("template", "measures", "mode", "alloc (MB)", "bytes/row", "time (ms)"));

        for (var scenario : scenarios) {
            var template = TemplateParser.getInstance().parse(scenario.template());

            // Template machinery only: both arms resolve values through the same trivial resolver, so
            // the delta is the evaluation structure itself with nothing else mixed in.
            compare(
                    scenario,
                    "template machinery",
                    rows -> measure(rows, row -> rawPerRowEvaluate(template, row)),
                    rows -> measure(rows, row -> rawCompiledEvaluate(template, row)),
                    // The per-row binding map, one binding lambda per expression, the binding-set
                    // check, the segment map and the cartesian product are all gone; what remains is
                    // the render buffer and the result string. Measured 7-14x less allocated per row
                    // (2216 -> 160 bytes for one expression); asserted with generous headroom.
                    0.5);

            // Engine row path: adds the work both arms share (source lookup, canonical lexical form,
            // IRI-safe percent-encoding), which is what a real subject template pays per row.
            compare(
                    scenario,
                    "engine row path",
                    rows -> measure(rows, row -> enginePerRowEvaluate(template, row)),
                    engineCompiledRunner(template),
                    // Diluted by the shared per-value work; measured 37-57% less allocated per row;
                    // asserted with generous headroom.
                    0.8);
        }
    }

    private void compare(
            Scenario scenario,
            String measures,
            RunnerFunction perRowRunner,
            RunnerFunction compiledRunner,
            double maxRatio) {
        // Warm up both arms (JIT, template memoization) before measuring.
        perRowRunner.run(WARM_UP_ROWS);
        compiledRunner.run(WARM_UP_ROWS);

        var perRow = perRowRunner.run(ROWS);
        var compiled = compiledRunner.run(ROWS);

        LOG.info("{}", format(scenario.name(), measures, "per-row", perRow));
        LOG.info("{}", format(scenario.name(), measures, "compiled", compiled));

        // Correctness: identical rendering, so the allocation delta is not paid for in output.
        assertThat(compiled.lastResult())
                .as("%s / %s: compiled and per-row evaluation must render identically", scenario.name(), measures)
                .isEqualTo(perRow.lastResult());

        assertThat(compiled.allocatedBytes())
                .as("%s / %s: compiled evaluation must allocate substantially less per row", scenario.name(), measures)
                .isLessThan((long) (perRow.allocatedBytes() * maxRatio));
    }

    /**
     * The template evaluation shape that preceded compilation, reproduced here so this benchmark
     * carries its own baseline: per row, bind every reference expression, then evaluate.
     */
    private static List<?> rawPerRowEvaluate(Template template, int row) {
        var expressionEvaluation = rowEvaluation(row);
        var bindings = new LinkedHashMap<ReferenceExpression, Function<ReferenceExpression, List<String>>>();
        template.getReferenceExpressions()
                .forEach(expression -> bindings.put(
                        expression,
                        expr -> expressionEvaluation
                                .apply(expr.getValue())
                                .map(ExpressionEvaluation::extractStringValues)
                                .orElse(List.of())));

        return perRowEvaluate(template, bindings);
    }

    /**
     * The pre-compilation evaluation, mirroring what the engine used to run per row: validate the
     * binding set, resolve every expression segment into a map, apply the empty-value rule, then
     * take the cartesian product across all segments. Kept structurally faithful — including the
     * allocations it made — because those are what this benchmark's baseline measures.
     */
    private static List<String> perRowEvaluate(
            Template template, Map<ReferenceExpression, Function<ReferenceExpression, List<String>>> bindings) {
        if (!new LinkedHashSet<>(bindings.keySet()).equals(template.getReferenceExpressions())) {
            throw new IllegalStateException("bindings do not match the template's reference expressions");
        }

        var indexedExprValues = new HashMap<Segment, List<String>>();
        var expressionSegments = template.getSegments().stream()
                .filter(ExpressionSegment.class::isInstance)
                .map(ExpressionSegment.class::cast)
                .toList();

        if (expressionSegments.isEmpty()) {
            return List.of(
                    template.getSegments().stream().map(Segment::getValue).collect(joining()));
        }

        for (var expressionSegment : expressionSegments) {
            var expression = template.getExpressionSegmentMap().get(expressionSegment);
            indexedExprValues.put(expressionSegment, bindings.get(expression).apply(expression));
        }

        // A plain loop, not a stream: the original checked emptiness this way, and a stream over the
        // map's values would add an allocation per row that the baseline never paid.
        for (var values : indexedExprValues.values()) {
            if (values.isEmpty()) {
                return List.of();
            }
        }

        var processedSegments = template.getSegments().stream()
                .map(segment -> segment instanceof TextSegment
                        ? List.of(segment.getValue())
                        : List.copyOf(indexedExprValues.get(segment)))
                .toList();

        return listCartesianProduct(processedSegments).stream()
                .map(segmentValues -> String.join("", segmentValues))
                .toList();
    }

    /** The same evaluation through the compiled template. */
    private static List<?> rawCompiledEvaluate(Template template, int row) {
        var expressionEvaluation = rowEvaluation(row);

        return CompiledTemplate.of(template)
                .evaluate((expressionIndex, expression) -> expressionEvaluation
                        .apply(expression.getValue())
                        .map(ExpressionEvaluation::extractStringValues)
                        .orElse(List.of()));
    }

    /** The engine's previous per-row path, including its per-value lexical form and transform. */
    private static List<?> enginePerRowEvaluate(Template template, int row) {
        var expressionEvaluation = rowEvaluation(row);
        var lexicalForm = CanonicalRdfLexicalForm.get();
        var bindings = new LinkedHashMap<ReferenceExpression, Function<ReferenceExpression, List<String>>>();

        template.getReferenceExpressions().forEach(expression -> {
            var datatype = XSD.STRING;
            var effectiveTransform = MAKE_IRI_SAFE;
            bindings.put(
                    expression,
                    expr -> expressionEvaluation
                            .apply(expr.getValue())
                            .map(result -> prepareValues(result, datatype, effectiveTransform, lexicalForm))
                            .orElse(List.of()));
        });

        return perRowEvaluate(template, bindings);
    }

    /** The current shape: the term map's evaluation built once, applied per row. */
    private static RunnerFunction engineCompiledRunner(Template template) {
        var subjectMap = CarmlSubjectMap.builder().template(template).build();
        var evaluation = RdfExpressionMapEvaluation.builder()
                .expressionMap(subjectMap)
                .functionRegistry(FunctionRegistry.create())
                .normalizationForm(Normalizer.Form.NFC)
                .templateReferenceValueTransformingFunction(MAKE_IRI_SAFE)
                .build();

        DatatypeMapper noDatatype = reference -> Optional.empty();

        return rows -> measure(rows, row -> evaluation.evaluate(rowEvaluation(row), noDatatype, Object.class));
    }

    private static Result measure(int rows, RowEvaluator rowEvaluator) {
        var threadBean = (ThreadMXBean) ManagementFactory.getThreadMXBean();
        // getId() rather than the JDK-19 threadId(), which is not visible under --release 17.
        var threadId = Thread.currentThread().getId();

        System.gc();
        var allocatedBefore = threadBean.getThreadAllocatedBytes(threadId);
        var startNanos = System.nanoTime();

        List<?> lastResult = null;
        for (var row = 0; row < rows; row++) {
            lastResult = rowEvaluator.evaluate(row);
        }

        var elapsedNanos = System.nanoTime() - startNanos;
        var allocated = threadBean.getThreadAllocatedBytes(threadId) - allocatedBefore;

        return new Result(allocated, elapsedNanos / 1_000_000, rows, stringify(lastResult));
    }

    // Row values are precomputed so the measurement is not swamped by generating them; the source
    // values a real row carries are already materialized by the resolver before term generation.
    private static final int DISTINCT_ROWS = 1024;

    private static final List<String> IDS =
            IntStream.range(0, DISTINCT_ROWS).mapToObj(Integer::toString).toList();

    private static final List<String> VERSIONS =
            IntStream.range(0, 8).mapToObj("v%d"::formatted).toList();

    /**
     * A row whose fields are all present and single-valued — the shape the fast path targets, and
     * the shape of the flat CSV/SQL sources that dominate mapping workloads. A fresh evaluation
     * function per row matches the pipeline, which binds one to each record.
     */
    private static ExpressionEvaluation rowEvaluation(int row) {
        var id = IDS.get(row % DISTINCT_ROWS);
        var version = VERSIONS.get(row % VERSIONS.size());
        return reference -> switch (reference) {
            case "id" -> Optional.of(id);
            case "type" -> Optional.of("person");
            case "version" -> Optional.of(version);
            default -> Optional.empty();
        };
    }

    /** Mirrors the engine's per-value preparation, so both arms do the same per-value work. */
    private static List<String> prepareValues(
            Object result, IRI datatype, UnaryOperator<String> transform, BiFunction<Object, IRI, String> lexicalForm) {
        if (result instanceof Collection<?> collection) {
            return collection.stream()
                    .filter(Objects::nonNull)
                    .map(value -> lexicalForm.andThen(transform).apply(value, datatype))
                    .toList();
        }
        return List.of(lexicalForm.andThen(transform).apply(result, datatype));
    }

    private static List<String> stringify(List<?> values) {
        return values == null ? List.of() : values.stream().map(String::valueOf).toList();
    }

    private static String format(String name, String measures, String mode, Result result) {
        return "%-16s | %-24s | %-9s | %14.1f | %12.1f | %13d"
                .formatted(
                        name,
                        measures,
                        mode,
                        result.allocatedBytes() / (1024.0 * 1024.0),
                        result.allocatedBytes() / (double) result.rows(),
                        result.elapsedMillis());
    }

    @FunctionalInterface
    private interface RowEvaluator {
        List<?> evaluate(int row);
    }

    @FunctionalInterface
    private interface RunnerFunction {
        Result run(int rows);
    }

    private record Scenario(String name, String template) {}

    private record Result(long allocatedBytes, long elapsedMillis, int rows, List<String> lastResult) {}
}
