package io.carml.logicalview.benchmark;

import static java.util.stream.Collectors.toCollection;
import static org.assertj.core.api.Assertions.assertThat;

import com.sun.management.ThreadMXBean;
import io.carml.functions.FunctionRegistry;
import io.carml.logicalsourceresolver.DatatypeMapper;
import io.carml.logicalsourceresolver.ExpressionEvaluation;
import io.carml.logicalsourceresolver.LogicalSourceRecord;
import io.carml.logicalsourceresolver.LogicalSourceResolver;
import io.carml.logicalsourceresolver.MatchedLogicalSourceResolverFactory;
import io.carml.logicalsourceresolver.MatchedLogicalSourceResolverFactory.MatchScore;
import io.carml.logicalsourceresolver.MatchingLogicalSourceResolverFactory;
import io.carml.logicalsourceresolver.ResolvedSource;
import io.carml.logicalview.DefaultExpressionMapEvaluator;
import io.carml.logicalview.DefaultLogicalViewEvaluator;
import io.carml.logicalview.EvaluatedValues;
import io.carml.logicalview.EvaluationContext;
import io.carml.logicalview.ExpressionMapEvaluator;
import io.carml.logicalview.ViewIteration;
import io.carml.model.ExpressionField;
import io.carml.model.Field;
import io.carml.model.LogicalSource;
import io.carml.model.LogicalView;
import io.carml.model.ReferenceFormulation;
import io.carml.model.Source;
import io.carml.model.impl.CarmlExpressionField;
import io.carml.model.impl.CarmlFileSource;
import io.carml.model.impl.CarmlLogicalSource;
import io.carml.model.impl.CarmlLogicalView;
import io.carml.model.impl.CarmlReferenceFormulation;
import io.carml.util.CartesianProduct;
import io.carml.util.TypeRef;
import io.carml.vocab.Rdf;
import java.lang.management.ManagementFactory;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import java.util.stream.IntStream;
import lombok.extern.slf4j.Slf4j;
import org.eclipse.rdf4j.model.IRI;
import org.eclipse.rdf4j.model.vocabulary.XSD;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import reactor.core.publisher.Flux;

/**
 * Mechanism-proof benchmark for the per-record map churn of the reactive LogicalView evaluator.
 *
 * <p>Both arms run the same reactive pipeline over the same source records with the same expression
 * evaluation, and produce the same {@link ViewIteration}s. They differ only in how each row's three
 * maps (values, reference formulations, natural datatypes) are assembled:
 *
 * <ul>
 *   <li><b>before</b> — the previous shape, reproduced in this file: a {@code LinkedHashMap} per
 *       field for natural datatypes, a Cartesian product even when there is a single combination,
 *       three default-capacity {@code LinkedHashMap}s for the merge, a two-map copy to stamp the
 *       row index, and a three-map copy in the iteration constructor.
 *   <li><b>after</b> — the current evaluator, driven through its public
 *       {@link DefaultLogicalViewEvaluator#evaluate} entry point.
 * </ul>
 *
 * <p><b>The isolating metric is allocated bytes per source record.</b> Everything outside row
 * assembly — record production, the {@code Flux} operator chain, expression-map evaluation through
 * the shared {@link DefaultExpressionMapEvaluator} — is the same work in both arms, so the delta
 * between the arms is the map churn this change removes. Note that the reported per-record figure
 * is the whole pipeline's cost, not row assembly's alone; only the <em>difference</em> is
 * attributable to this change. Wall time is reported too but is the noisier signal: the maps are
 * short-lived and die in the young generation, so a large allocation reduction shows up mostly as
 * reduced GC pressure under load rather than as arithmetic in the measured loop.
 *
 * <p><b>Two asymmetries, both biasing against the "after" arm</b>, so the reported reduction is
 * conservative rather than flattering. The "after" arm constructs its evaluator — including the
 * {@code ServiceLoader} scan behind {@code FunctionRegistry.create()} — <em>inside</em> the measured
 * region, while the "before" arm reuses a field; that is negligible per record against a million
 * rows but it does inflate the after arm's time column. And the after arm's polymorphic call sites
 * inline and scalar-replace less well than the before arm's static private methods. The dedup and
 * join plumbing the after arm carries is genuinely free: {@code DedupStrategy.none()} returns its
 * source flux unchanged, and with no joins declared the join pass returns its input untouched.
 *
 * <p>Allocation is read from {@link ThreadMXBean#getThreadAllocatedBytes(long)} on the running
 * thread — a precise running counter unaffected by GC timing. The pipeline is fully synchronous
 * (no scheduler hop), so all of it is charged to that thread.
 *
 * <p>The shape mirrors the S1 benchmark mapping: a flat source, five single-valued expression
 * fields, and a resolver that reports no natural datatypes.
 *
 * <p>The "before" arm is a self-contained replica, not a call into the code being replaced, and was
 * checked line by line against {@code DefaultLogicalViewEvaluator} and {@code DefaultViewIteration}
 * at the commit preceding this change. Its iteration construction goes through the public
 * {@link ViewIteration#of} factory, which performs exactly the copying the old package-private
 * constructor did ({@code new LinkedHashMap<>(values)} plus two {@code Map.copyOf} calls) and which
 * this change deliberately left intact.
 *
 * <p>Excluded from normal test runs (in the {@code benchmark} package); run with:
 *
 * <pre>{@code
 * mvn test -pl carml-commons,carml-model,carml-logical-view -Dcheckstyle.skip=true -Pbenchmark \
 *     -Dtest=ViewRecordChurnAllocationBenchmarkTest -Dsurefire.failIfNoSpecifiedTests=false
 * }</pre>
 *
 * <p>The three-module list is required — building {@code carml-logical-view} alone leaves upstream
 * modules stale. Without the {@code -Dtest} filter the same command also runs carml-commons' own
 * benchmarks, which are unrelated and slower.
 */
@Slf4j
@Tag("benchmark")
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class ViewRecordChurnAllocationBenchmarkTest {

    private static final int ROWS = 1_000_000;

    private static final int WARM_UP_ROWS = 200_000;

    /** Five single-valued expression fields — the S1 benchmark mapping's shape. */
    private static final List<String> FIELD_NAMES = List.of("id", "name", "city", "country", "code");

    private static final String INDEX_KEY = EvaluatedValues.INDEX_KEY;

    private static final String INDEX_KEY_SUFFIX = EvaluatedValues.INDEX_KEY_SUFFIX;

    /** No source-reported natural datatypes, as for a CSV source. */
    private static final DatatypeMapper NO_NATURAL_DATATYPES = reference -> Optional.empty();

    /**
     * A single flat record whose fields are all present and single-valued. Shared across records so
     * the measurement is not swamped by producing row values — a real resolver has already
     * materialized them before the view is evaluated.
     */
    private static final ExpressionEvaluation ROW_EVALUATION = reference -> switch (reference) {
        case "id" -> Optional.of("42");
        case "name" -> Optional.of("alice");
        case "city" -> Optional.of("amsterdam");
        case "country" -> Optional.of("nl");
        case "code" -> Optional.of("1011");
        default -> Optional.empty();
    };

    private final ExpressionMapEvaluator expressionMapEvaluator =
            new DefaultExpressionMapEvaluator(FunctionRegistry.create());

    private final ReferenceFormulation referenceFormulation =
            CarmlReferenceFormulation.builder().id(Rdf.Ql.Csv.stringValue()).build();

    private final Source source = CarmlFileSource.builder().url("benchmark").build();

    private final LogicalSource logicalSource = CarmlLogicalSource.builder()
            .source(source)
            .referenceFormulation(referenceFormulation)
            .build();

    private final LogicalView logicalView = CarmlLogicalView.builder()
            .viewOn(logicalSource)
            .fields(FIELD_NAMES.stream()
                    .map(name -> (Field) CarmlExpressionField.builder()
                            .fieldName(name)
                            .reference(name)
                            .build())
                    .collect(toCollection(LinkedHashSet::new)))
            .build();

    @Test
    void currentRowAssemblyAllocatesFarLessPerRecordThanThePreviousShape() {
        var before = new Runner("before", this::runBefore);
        var after = new Runner("after", this::runAfter);

        before.run(WARM_UP_ROWS);
        after.run(WARM_UP_ROWS);

        var beforeResult = before.run(ROWS);
        var afterResult = after.run(ROWS);

        LOG.info("");
        LOG.info(
                "=== LogicalView row assembly allocation benchmark ({} records, {} fields) ===",
                ROWS,
                FIELD_NAMES.size());
        LOG.info("{}", "%-8s | %14s | %14s | %13s".formatted("arm", "alloc (MB)", "bytes/record", "time (ms)"));
        LOG.info("{}", format(beforeResult));
        LOG.info("{}", format(afterResult));
        LOG.info(
                "{}",
                "reduction: %.1f%% fewer bytes per record"
                        .formatted(100.0
                                * (beforeResult.allocatedBytes() - afterResult.allocatedBytes())
                                / beforeResult.allocatedBytes()));

        // Correctness: the rows are identical, so the allocation delta is not paid for in output.
        assertThat(afterResult.lastKeys()).isEqualTo(beforeResult.lastKeys());
        assertThat(afterResult.lastValues()).isEqualTo(beforeResult.lastValues());
        assertThat(afterResult.lastDatatypes()).isEqualTo(beforeResult.lastDatatypes());
        assertThat(afterResult.lastRefForms()).isEqualTo(beforeResult.lastRefForms());
        // Deliberately no row-count comparison: both arms expose only the last row, whose index is
        // stamped per source record, so any count derived from it is the same derivation twice over
        // and would agree even if one arm emitted a different number of rows. The row-level
        // equivalence guarantee lives in EvaluatorRowAssemblyGuardTest, where it belongs.

        // Measured 10080 -> 6192 bytes per record on this shape (38.6% less); asserted with
        // headroom so machine and JDK variation cannot make this flaky.
        assertThat(afterResult.allocatedBytes())
                .as("current row assembly must allocate substantially less per record")
                .isLessThan((long) (beforeResult.allocatedBytes() * 0.85));
    }

    // --- After arm: the real evaluator ---

    private ViewIteration runAfter(int rows) {
        var evaluator = new DefaultLogicalViewEvaluator(Set.of(matchingResolverFactory(rows)));
        Function<Source, ResolvedSource<?>> sourceResolver = s -> ResolvedSource.of("benchmark", new TypeRef<>() {});
        return evaluator
                .evaluate(logicalView, sourceResolver, EvaluationContext.defaults())
                .last()
                .block();
    }

    // --- Before arm: the previous row assembly, reproduced ---

    /**
     * Mirrors {@code evaluate} / {@code evaluateFieldsAndIndex} as they were before this change: one
     * expression-evaluation pair per source record, a {@code #} assigned from an
     * {@link AtomicInteger}, a field-evaluation context per record, a per-row copy to stamp the
     * index, and a copying iteration constructor.
     */
    private ViewIteration runBefore(int rows) {
        var fields = logicalView.getFields();
        var sourceIndex = new AtomicInteger(0);

        return sourceRecords(rows)
                .map(record -> new BaselineExprEvalPair(ROW_EVALUATION, NO_NATURAL_DATATYPES))
                .flatMapIterable(pair -> {
                    var idx = sourceIndex.getAndIncrement();
                    var fieldCtx = new BaselineFieldContext(
                            referenceFormulation, pair.datatypeMapper(), null, null, expressionMapEvaluator);
                    return baselineEvaluateFields(fields, pair.exprEval(), "", fieldCtx).stream()
                            .map(ev -> baselineWithIndex(ev, INDEX_KEY, idx))
                            .toList();
                })
                .map(ev -> ViewIteration.of(
                        (Integer) ev.values().get(INDEX_KEY),
                        ev.values(),
                        ev.referenceFormulations(),
                        ev.naturalDatatypes()))
                .last()
                .block();
    }

    /**
     * The pre-change {@code evaluateFields} reduced to the branches an expression-field-only view
     * reaches: fields re-sorted per record, one contribution list per field, then an unconditional
     * cartesian product merged into rows. Kept structurally faithful — including the per-record sort
     * and every allocation it made — because those are what this baseline measures.
     */
    private static List<EvaluatedValues> baselineEvaluateFields(
            Set<Field> fields, ExpressionEvaluation exprEval, String prefix, BaselineFieldContext fieldCtx) {
        var fieldContributions = fields.stream()
                .sorted(Comparator.comparing(Field::getFieldName))
                .map(field -> {
                    var ef = (ExpressionField) field;
                    var values =
                            fieldCtx.expressionMapValueEvaluator().evaluate(ef, exprEval, fieldCtx.datatypeMapper());
                    var absoluteName = prefix + ef.getFieldName();
                    var indexKey = absoluteName + INDEX_KEY_SUFFIX;
                    var refFormMap = fieldCtx.currentRefForm() != null
                            ? Map.of(absoluteName, fieldCtx.currentRefForm())
                            : Map.<String, ReferenceFormulation>of();
                    var naturalDatatypeMap =
                            baselineResolveNaturalDatatypes(ef, absoluteName, indexKey, fieldCtx.datatypeMapper());

                    var childFields = ef.getFields();
                    if (childFields != null && !childFields.isEmpty()) {
                        throw new IllegalStateException("benchmark shape has no child fields");
                    }

                    return IntStream.range(0, values.size())
                            .mapToObj(i -> new EvaluatedValues(
                                    Map.of(absoluteName, values.get(i), indexKey, i), refFormMap, naturalDatatypeMap))
                            .toList();
                })
                .toList();

        return CartesianProduct.listCartesianProduct(fieldContributions).stream()
                .map(ViewRecordChurnAllocationBenchmarkTest::baselineMergeEvaluatedValues)
                .toList();
    }

    /** Mirrors the pre-change {@code ExprEvalWithDatatypeMapper}, allocated once per source record. */
    private record BaselineExprEvalPair(ExpressionEvaluation exprEval, DatatypeMapper datatypeMapper) {}

    /**
     * Mirrors the pre-change {@code FieldEvaluationContext}, allocated once per source record. The
     * two unused components are kept so the record's footprint matches the original's.
     */
    private record BaselineFieldContext(
            ReferenceFormulation currentRefForm,
            DatatypeMapper datatypeMapper,
            Object factoryResolver,
            Object inlineRecordParserResolver,
            ExpressionMapEvaluator expressionMapValueEvaluator) {}

    /** The pre-change {@code mergeEvaluatedValues}: three default-capacity maps, no pre-sizing. */
    private static EvaluatedValues baselineMergeEvaluatedValues(List<EvaluatedValues> parts) {
        var mergedValues = new LinkedHashMap<String, Object>();
        var mergedRefForms = new LinkedHashMap<String, ReferenceFormulation>();
        var mergedNaturalDatatypes = new LinkedHashMap<String, IRI>();
        ExpressionEvaluation sourceEval = null;
        for (var ev : parts) {
            mergedValues.putAll(ev.values());
            mergedRefForms.putAll(ev.referenceFormulations());
            mergedNaturalDatatypes.putAll(ev.naturalDatatypes());
            if (sourceEval == null && ev.sourceEvaluation() != null) {
                sourceEval = ev.sourceEvaluation();
            }
        }
        return new EvaluatedValues(mergedValues, mergedRefForms, mergedNaturalDatatypes, sourceEval);
    }

    /** The pre-change {@code resolveNaturalDatatypes}: always a {@code LinkedHashMap}. */
    private static Map<String, IRI> baselineResolveNaturalDatatypes(
            ExpressionField ef, String absoluteName, String indexKey, DatatypeMapper datatypeMapper) {
        var naturalDatatypes = new LinkedHashMap<String, IRI>();
        naturalDatatypes.put(indexKey, XSD.INTEGER);
        if (ef.getReference() != null) {
            datatypeMapper.apply(ef.getReference()).ifPresent(iri -> naturalDatatypes.put(absoluteName, iri));
        }
        return naturalDatatypes;
    }

    /** The pre-change {@code withIndex}: two whole-map copies to add one entry to each. */
    private static EvaluatedValues baselineWithIndex(EvaluatedValues ev, String indexKey, int index) {
        var values = new LinkedHashMap<>(ev.values());
        values.put(indexKey, index);
        var datatypes = new LinkedHashMap<>(ev.naturalDatatypes());
        datatypes.put(indexKey, XSD.INTEGER);
        return new EvaluatedValues(values, ev.referenceFormulations(), datatypes, ev.sourceEvaluation());
    }

    // --- Shared plumbing ---

    private Flux<LogicalSourceRecord<Object>> sourceRecords(int rows) {
        var record = LogicalSourceRecord.of(logicalSource, (Object) "row");
        return Flux.range(0, rows).map(i -> record);
    }

    /**
     * A hand-written resolver factory rather than a mock: mocks allocate per stubbed invocation,
     * which would land inside the measured region.
     */
    private MatchingLogicalSourceResolverFactory matchingResolverFactory(int rows) {
        LogicalSourceResolver<Object> resolver = new LogicalSourceResolver<>() {
            @Override
            public Function<ResolvedSource<?>, Flux<LogicalSourceRecord<Object>>> getLogicalSourceRecords(
                    Set<LogicalSource> logicalSources) {
                return resolved -> sourceRecords(rows);
            }

            @Override
            public LogicalSourceResolver.ExpressionEvaluationFactory<Object> getExpressionEvaluationFactory() {
                return record -> ROW_EVALUATION;
            }

            @Override
            public Optional<LogicalSourceResolver.DatatypeMapperFactory<Object>> getDatatypeMapperFactory() {
                return Optional.empty();
            }
        };

        LogicalSourceResolver.LogicalSourceResolverFactory<Object> resolverFactory = ignored -> resolver;
        var matched = MatchedLogicalSourceResolverFactory.of(
                MatchScore.builder().strongMatch().build(), resolverFactory);

        return new MatchingLogicalSourceResolverFactory() {
            @Override
            public Optional<MatchedLogicalSourceResolverFactory> apply(LogicalSource ignored) {
                return Optional.of(matched);
            }

            @Override
            public String getResolverName() {
                return "benchmark";
            }
        };
    }

    // --- Measurement ---

    private static Result measure(String arm, int rows, Function<Integer, ViewIteration> run) {
        var threadBean = (ThreadMXBean) ManagementFactory.getThreadMXBean();
        // getId() rather than the JDK-19 threadId(), which is not visible under --release 17.
        var threadId = Thread.currentThread().getId();

        System.gc();
        var allocatedBefore = threadBean.getThreadAllocatedBytes(threadId);
        var startNanos = System.nanoTime();

        var lastRow = run.apply(rows);

        var elapsedNanos = System.nanoTime() - startNanos;
        var allocated = threadBean.getThreadAllocatedBytes(threadId) - allocatedBefore;

        var lastValues = new LinkedHashMap<String, Object>();
        var lastDatatypes = new LinkedHashMap<String, IRI>();
        // Reference formulations are captured too: this is the only place in this change set where
        // that map is non-empty, so without it a row assembly that dropped it entirely would pass
        // every assertion here.
        var lastRefForms = new LinkedHashMap<String, String>();
        lastRow.getKeys().forEach(key -> {
            lastValues.put(key, lastRow.getValue(key).orElse(null));
            lastRow.getNaturalDatatype(key).ifPresent(datatype -> lastDatatypes.put(key, datatype));
            lastRow.getFieldReferenceFormulation(key)
                    .ifPresent(refForm -> lastRefForms.put(key, String.valueOf(refForm)));
        });

        return new Result(
                arm,
                allocated,
                elapsedNanos / 1_000_000,
                rows,
                List.copyOf(lastRow.getKeys()),
                lastValues,
                lastDatatypes,
                lastRefForms);
    }

    private static String format(Result result) {
        return "%-8s | %14.1f | %14.1f | %13d"
                .formatted(
                        result.arm(),
                        result.allocatedBytes() / (1024.0 * 1024.0),
                        result.allocatedBytes() / (double) result.rows(),
                        result.elapsedMillis());
    }

    private record Runner(String arm, Function<Integer, ViewIteration> run) {
        Result run(int rows) {
            return measure(arm, rows, run);
        }
    }

    private record Result(
            String arm,
            long allocatedBytes,
            long elapsedMillis,
            int rows,
            List<String> lastKeys,
            Map<String, Object> lastValues,
            Map<String, IRI> lastDatatypes,
            Map<String, String> lastRefForms) {}
}
