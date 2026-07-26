package io.carml.engine.rdf.benchmark;

import static io.carml.engine.rdf.util.MappedStatements.streamCartesianProductMappedStatements;
import static java.util.stream.Collectors.toUnmodifiableSet;
import static org.assertj.core.api.Assertions.assertThat;
import static org.eclipse.rdf4j.model.util.Values.iri;

import com.sun.management.ThreadMXBean;
import io.carml.engine.MappedValue;
import io.carml.engine.MappingResult;
import io.carml.engine.StreamingTermGenerator;
import io.carml.engine.TermGenerator;
import io.carml.engine.rdf.RdfMappedValue;
import io.carml.engine.rdf.RdfMapperConfig;
import io.carml.engine.rdf.RdfPredicateObjectMapper;
import io.carml.engine.rdf.RdfTermGeneratorConfig;
import io.carml.engine.rdf.RdfTermGeneratorFactory;
import io.carml.engine.rdf.cc.MergeableRdfContainer;
import io.carml.engine.rdf.cc.MergeableRdfList;
import io.carml.engine.rdf.cc.RdfContainer;
import io.carml.engine.rdf.cc.RdfList;
import io.carml.logicalsourceresolver.DatatypeMapper;
import io.carml.logicalsourceresolver.ExpressionEvaluation;
import io.carml.model.PredicateObjectMap;
import io.carml.model.impl.CarmlObjectMap;
import io.carml.model.impl.CarmlPredicateMap;
import io.carml.model.impl.CarmlPredicateObjectMap;
import io.carml.model.impl.CarmlTriplesMap;
import io.carml.vocab.Rdf.Rml;
import io.carml.vocab.Rdf.Rr;
import java.lang.management.ManagementFactory;
import java.text.Normalizer;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.UnaryOperator;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import lombok.extern.slf4j.Slf4j;
import org.eclipse.rdf4j.model.IRI;
import org.eclipse.rdf4j.model.Resource;
import org.eclipse.rdf4j.model.Statement;
import org.eclipse.rdf4j.model.Value;
import org.eclipse.rdf4j.model.ValueFactory;
import org.eclipse.rdf4j.model.impl.SimpleValueFactory;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import reactor.core.publisher.Flux;

/**
 * Mechanism-proof benchmark for hoisting the per-mapping shape out of the per-record POM evaluation
 * and short-circuiting the empty cases.
 *
 * <p>Both arms evaluate the same predicate-object maps against the same rows and produce the same
 * statements; they differ only in how much collection machinery each record rebuilds:
 *
 * <ul>
 *   <li><b>per-record</b> — the previous shape, reproduced in this file: the streaming/eager
 *       generator partition rebuilt per row, the subject-graph map rebuilt entry for entry even
 *       with no POM graphs, the mergeable/regular split filtered per row, a {@code HashSet} of
 *       freshly created fluxes, and an unconditional collection-results stream merged into it.
 *   <li><b>hoisted</b> — the mapper as it now stands, which computes the partition once at
 *       construction and passes the caller's subject-graph map through untouched when the POM
 *       declares no graph maps.
 * </ul>
 *
 * <p>The shape is the KROWN-like flat mapping benchmark scenario S1 runs: one TriplesMap, five
 * predicate-object maps, constant predicates, one reference object each, no graph maps.
 *
 * <p>Each scenario is measured twice:
 *
 * <ul>
 *   <li><b>evaluate + assemble</b> — build the record's flux and discard it. This is the isolating
 *       metric: it is exactly the per-record collection churn this task removes, without the
 *       cartesian-product statement production that both arms pay identically and that would
 *       otherwise swamp the delta (end-to-end allocation is roughly 11 KB per triple).
 *   <li><b>+ drain</b> — additionally subscribe and consume every statement, so the figure is the
 *       proportion of a whole record the change actually saves.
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
class PomRecordChurnAllocationBenchmarkTest {

    private static final int ROWS = 1_000_000;

    private static final int WARM_UP_ROWS = 200_000;

    /** Predicate-object maps per record, matching the flat 5-POM benchmark mapping. */
    private static final int POM_COUNT = 5;

    private static final ValueFactory VALUE_FACTORY = SimpleValueFactory.getInstance();

    private static final DatatypeMapper NO_DATATYPE = reference -> Optional.empty();

    private static final RdfTermGeneratorConfig TERM_GENERATOR_CONFIG = RdfTermGeneratorConfig.builder()
            .baseIri(iri("http://example.org/"))
            .valueFactory(VALUE_FACTORY)
            .normalizationForm(Normalizer.Form.NFC)
            .iriUpperCasePercentEncoding(true)
            .build();

    private static final RdfTermGeneratorFactory TERM_GENERATOR_FACTORY =
            RdfTermGeneratorFactory.of(TERM_GENERATOR_CONFIG);

    private static final RdfMapperConfig MAPPER_CONFIG = RdfMapperConfig.builder()
            .rdfTermGeneratorConfig(TERM_GENERATOR_CONFIG)
            .termGeneratorFactory(TERM_GENERATOR_FACTORY)
            .valueFactorySupplier(() -> VALUE_FACTORY)
            .build();

    /** Mirrors {@code RdfTriplesMapper.defaultGraphModifier}, which is not visible from here. */
    private static final UnaryOperator<Resource> DEFAULT_GRAPH_MODIFIER =
            graph -> graph.equals(Rr.defaultGraph) || graph.equals(Rml.defaultGraph) ? null : graph;

    /** Mirrors {@code RdfTriplesMapper.logAddStatements}, including its varargs consumer slot. */
    private static final java.util.function.Consumer<Statement> LOG_ADD_STATEMENTS = statement -> {
        if (LOG.isTraceEnabled()) {
            LOG.trace(
                    "Adding statement {} {} {} {} to result set",
                    statement.getSubject(),
                    statement.getPredicate(),
                    statement.getObject(),
                    statement.getContext());
        }
    };

    /** One subject per record, no subject graphs — the flat-mapping shape. */
    private static final Set<MappedValue<Resource>> SUBJECT_GRAPHS = Set.of();

    private static final List<String> FIELDS = List.of("name", "age", "city", "email", "phone");

    private final List<PredicateObjectMap> predicateObjectMaps = IntStream.range(0, POM_COUNT)
            .mapToObj(index -> (PredicateObjectMap) CarmlPredicateObjectMap.builder()
                    .predicateMap(CarmlPredicateMap.builder()
                            .constant(iri("http://example.org/" + FIELDS.get(index)))
                            .build())
                    .objectMap(CarmlObjectMap.builder()
                            .reference(FIELDS.get(index))
                            .build())
                    .build())
            .toList();

    private final List<RdfPredicateObjectMapper> hoistedMappers = predicateObjectMaps.stream()
            .map(pom ->
                    RdfPredicateObjectMapper.of(pom, CarmlTriplesMap.builder().build(), MAPPER_CONFIG))
            .toList();

    private final List<PerRecordMapper> perRecordMappers =
            predicateObjectMaps.stream().map(PerRecordMapper::of).toList();

    @Test
    void hoistedPomEvaluationAllocatesLessPerRecordThanPerRecordEvaluation() {
        LOG.info("");
        LOG.info("=== POM record churn allocation benchmark ({} rows x {} POMs) ===", ROWS, POM_COUNT);
        LOG.info(
                "{}",
                "%-22s | %-12s | %14s | %14s | %13s"
                        .formatted("measures", "mode", "alloc (MB)", "bytes/record", "time (ms)"));

        // Evaluate + assemble: the per-record collection churn on its own.
        compare(
                "evaluate + assemble",
                rows -> measure(rows, record -> assemblePerRecord(record, false)),
                rows -> measure(rows, record -> assembleHoisted(record, false)),
                // The rebuilt graphs map, the rebuilt generator partition, the HashSet of fluxes and
                // the unconditional collection-results stream are all gone. Asserted with generous
                // headroom against the measured ratio.
                0.75,
                false);

        // Plus the statement production both arms pay identically, which dilutes the delta to what a
        // whole record saves.
        compare(
                "+ drain",
                rows -> measure(rows, record -> assemblePerRecord(record, true)),
                rows -> measure(rows, record -> assembleHoisted(record, true)),
                0.95,
                true);
    }

    private void compare(
            String measures,
            RunnerFunction perRecordRunner,
            RunnerFunction hoistedRunner,
            double ratio,
            boolean drained) {
        // Warm up both arms (JIT, term-generator caches) before measuring.
        perRecordRunner.run(WARM_UP_ROWS);
        hoistedRunner.run(WARM_UP_ROWS);

        var perRecord = perRecordRunner.run(ROWS);
        var hoisted = hoistedRunner.run(ROWS);

        LOG.info("{}", format(measures, "per-record", perRecord));
        LOG.info("{}", format(measures, "hoisted", hoisted));

        // Only meaningful in the draining arm: without draining, consume() returns one per POM
        // regardless of what the flux holds, so this would hold whatever the arms produced. The
        // equivalence guard for this benchmark's two shapes lives in the "+ drain" comparison (and,
        // properly, in MapperShapeEquivalenceTest).
        if (drained) {
            assertThat(hoisted.statements())
                    .as("%s: both arms must produce the same statements", measures)
                    .isEqualTo(perRecord.statements());
        }

        assertThat(hoisted.allocatedBytes())
                .as("%s: the hoisted evaluation must allocate less per record", measures)
                .isLessThan((long) (perRecord.allocatedBytes() * ratio));
    }

    private long assembleHoisted(int record, boolean drain) {
        var subjectsAndSubjectGraphs = subjectsAndSubjectGraphs(record);
        var row = rowEvaluation(record);
        var statements = 0L;

        for (var mapper : hoistedMappers) {
            statements += consume(mapper.map(row, NO_DATATYPE, subjectsAndSubjectGraphs), drain);
        }

        return statements;
    }

    private long assemblePerRecord(int record, boolean drain) {
        var subjectsAndSubjectGraphs = subjectsAndSubjectGraphs(record);
        var row = rowEvaluation(record);
        var statements = 0L;

        for (var mapper : perRecordMappers) {
            statements += consume(mapper.map(row, NO_DATATYPE, subjectsAndSubjectGraphs), drain);
        }

        return statements;
    }

    private static long consume(Flux<MappingResult<Statement>> results, boolean drain) {
        if (!drain) {
            // Assembly only: evaluatePom has already run — the flux is what the record path builds.
            return results == null ? 0L : 1L;
        }

        // Every source here is synchronous, so subscribing drains inline on this thread.
        var counted = new AtomicLong();
        results.subscribe(result -> Flux.from(result.getResults()).subscribe(statement -> counted.incrementAndGet()));
        return counted.get();
    }

    /**
     * The POM evaluation shape that preceded the hoisting, reproduced here so this benchmark carries
     * its own baseline: the generator partition and the graphs map rebuilt per record, the flux
     * sources collected into a {@code HashSet}, and the collection-results stream added
     * unconditionally.
     *
     * <p>Kept structurally faithful — including the allocations it made — because those are what
     * this benchmark's baseline measures. Verified line by line against
     * {@code git show d7d6d9ef:carml/carml-engine/src/main/java/io/carml/engine/rdf/RdfPredicateObjectMapper.java}.
     */
    private static final class PerRecordMapper {

        private final Set<TermGenerator<Resource>> graphGenerators;

        private final Set<TermGenerator<IRI>> predicateGenerators;

        private final Set<TermGenerator<? extends Value>> objectGenerators;

        private PerRecordMapper(
                Set<TermGenerator<Resource>> graphGenerators,
                Set<TermGenerator<IRI>> predicateGenerators,
                Set<TermGenerator<? extends Value>> objectGenerators) {
            this.graphGenerators = graphGenerators;
            this.predicateGenerators = predicateGenerators;
            this.objectGenerators = objectGenerators;
        }

        static PerRecordMapper of(PredicateObjectMap pom) {
            return new PerRecordMapper(
                    pom.getGraphMaps().stream()
                            .map(TERM_GENERATOR_FACTORY::getGraphGenerator)
                            .collect(toUnmodifiableSet()),
                    pom.getPredicateMaps().stream()
                            .map(TERM_GENERATOR_FACTORY::getPredicateGenerator)
                            .collect(toUnmodifiableSet()),
                    pom.getObjectMaps().stream()
                            .filter(io.carml.model.ObjectMap.class::isInstance)
                            .map(objectMap -> (TermGenerator<? extends Value>)
                                    TERM_GENERATOR_FACTORY.getObjectGenerator((io.carml.model.ObjectMap) objectMap))
                            .collect(toUnmodifiableSet()));
        }

        Flux<MappingResult<Statement>> map(
                ExpressionEvaluation expressionEvaluation,
                DatatypeMapper datatypeMapper,
                Map<Set<MappedValue<Resource>>, Set<MappedValue<Resource>>> subjectsAndSubjectGraphs) {
            var pom = evaluatePom(expressionEvaluation, datatypeMapper, subjectsAndSubjectGraphs);
            if (pom == null) {
                return Flux.empty();
            }

            Set<Flux<MappingResult<Statement>>> statementsPerGraphSet = new HashSet<>();

            if (!pom.regularObjects().isEmpty()) {
                pom.subjectsAndAllGraphs().entrySet().stream()
                        .map(entry -> Flux.fromStream(streamCartesianProductMappedStatements(
                                entry.getKey(),
                                pom.predicates(),
                                pom.regularObjects(),
                                entry.getValue(),
                                DEFAULT_GRAPH_MODIFIER,
                                VALUE_FACTORY,
                                LOG_ADD_STATEMENTS)))
                        .forEach(statementsPerGraphSet::add);
            }

            if (!pom.mergeableObjects().isEmpty()) {
                throw new IllegalStateException("mergeable collections are not part of this benchmark's shape");
            }

            var collectionResults = Flux.fromStream(Stream.<Collection<? extends MappedValue<? extends Value>>>of(
                            pom.predicates(), pom.regularObjects(), pom.pomGraphs())
                    .flatMap(Collection::stream)
                    .map(mappedValue -> getCollectionResults(mappedValue, pom.pomGraphs()))
                    .filter(Objects::nonNull));

            statementsPerGraphSet.add(collectionResults);

            // An enhanced-for, exactly as the baseline had it — not an isEmpty() check. The list is
            // a Stream.toList() result (UnmodifiableRandomAccessList), which has no shared
            // empty-iterator fast path, so iterating allocates even when it is empty. Replacing this
            // with isEmpty() understated the baseline by ~56 B per POM per record.
            for (var streamingGen : pom.streamingGenerators()) {
                throw new IllegalStateException(
                        "streaming generators are not part of this benchmark's shape: " + streamingGen);
            }

            return Flux.merge(statementsPerGraphSet);
        }

        private EvaluatedPom evaluatePom(
                ExpressionEvaluation expressionEvaluation,
                DatatypeMapper datatypeMapper,
                Map<Set<MappedValue<Resource>>, Set<MappedValue<Resource>>> subjectsAndSubjectGraphs) {
            Set<MappedValue<IRI>> predicates = predicateGenerators.stream()
                    .map(g -> g.apply(expressionEvaluation, datatypeMapper))
                    .flatMap(List::stream)
                    .collect(toUnmodifiableSet());

            if (predicates.isEmpty()) {
                return null;
            }

            List<StreamingTermGenerator<? extends Value>> streamingGenerators = objectGenerators.stream()
                    .filter(StreamingTermGenerator.class::isInstance)
                    .<StreamingTermGenerator<? extends Value>>map(g -> (StreamingTermGenerator<? extends Value>) g)
                    .toList();

            var eagerObjects = objectGenerators.stream()
                    .filter(g -> !(g instanceof StreamingTermGenerator))
                    .map(g -> g.apply(expressionEvaluation, datatypeMapper))
                    .<MappedValue<? extends Value>>flatMap(List::stream)
                    .toList();

            if (eagerObjects.isEmpty() && streamingGenerators.isEmpty()) {
                return null;
            }

            Set<MappedValue<Resource>> pomGraphs = graphGenerators.stream()
                    .flatMap(graphGenerator -> graphGenerator.apply(expressionEvaluation, datatypeMapper).stream())
                    .collect(toUnmodifiableSet());

            var subjectsAndAllGraphs = addPomGraphsToSubjectsAndSubjectGraphs(subjectsAndSubjectGraphs, pomGraphs);

            var mergeableObjects = eagerObjects.stream()
                    .filter(obj -> isMergeableCollection(obj) && !pomGraphs.isEmpty())
                    .toList();

            var regularObjects = eagerObjects.stream()
                    .filter(obj -> !mergeableObjects.contains(obj))
                    .toList();

            return new EvaluatedPom(
                    predicates, streamingGenerators, regularObjects, mergeableObjects, pomGraphs, subjectsAndAllGraphs);
        }

        private static Map<Set<MappedValue<Resource>>, Set<MappedValue<Resource>>>
                addPomGraphsToSubjectsAndSubjectGraphs(
                        Map<Set<MappedValue<Resource>>, Set<MappedValue<Resource>>> subjectsAndSubjectGraphs,
                        Set<MappedValue<Resource>> pomGraphs) {
            return subjectsAndSubjectGraphs.entrySet().stream()
                    .collect(Collectors.toUnmodifiableMap(
                            Map.Entry::getKey,
                            subjectsAndSubjectGraphsEntry -> Stream.concat(
                                            subjectsAndSubjectGraphsEntry.getValue().stream(), pomGraphs.stream())
                                    .collect(toUnmodifiableSet())));
        }

        private static boolean isMergeableCollection(MappedValue<? extends Value> mappedValue) {
            return mappedValue instanceof MergeableRdfList || mappedValue instanceof MergeableRdfContainer;
        }

        private static MappingResult<Statement> getCollectionResults(
                MappedValue<? extends Value> mappedValue, Set<MappedValue<Resource>> graphs) {
            if (mappedValue instanceof RdfList<? extends Value> rdfList) {
                return graphs.isEmpty() ? rdfList : rdfList.withGraphs(graphs);
            } else if (mappedValue instanceof RdfContainer<? extends Value> rdfContainer) {
                return graphs.isEmpty() ? rdfContainer : rdfContainer.withGraphs(graphs);
            } else {
                return null;
            }
        }

        private record EvaluatedPom(
                Set<MappedValue<IRI>> predicates,
                List<StreamingTermGenerator<? extends Value>> streamingGenerators,
                List<MappedValue<? extends Value>> regularObjects,
                List<MappedValue<? extends Value>> mergeableObjects,
                Set<MappedValue<Resource>> pomGraphs,
                Map<Set<MappedValue<Resource>>, Set<MappedValue<Resource>>> subjectsAndAllGraphs) {}
    }

    private static Map<Set<MappedValue<Resource>>, Set<MappedValue<Resource>>> subjectsAndSubjectGraphs(int record) {
        return SUBJECTS_AND_SUBJECT_GRAPHS.get(record % DISTINCT_ROWS);
    }

    // Row values and subjects are precomputed so the measurement is not swamped by generating them;
    // the values a real row carries are already materialized by the resolver before term generation.
    private static final int DISTINCT_ROWS = 1024;

    private static final List<MappedValue<Resource>> SUBJECTS = IntStream.range(0, DISTINCT_ROWS)
            .mapToObj(index -> RdfMappedValue.<Resource>of(iri("http://example.org/person/" + index)))
            .toList();

    private static final List<Map<String, String>> ROW_VALUES = IntStream.range(0, DISTINCT_ROWS)
            .mapToObj(index ->
                    FIELDS.stream().collect(Collectors.toUnmodifiableMap(field -> field, field -> field + "-" + index)))
            .toList();

    private static ExpressionEvaluation rowEvaluation(int record) {
        return ROW_EVALUATIONS.get(record % DISTINCT_ROWS);
    }

    // Precomputed rather than built inside the measured loop. Both arms paid this equally, so it
    // never invalidated the comparison, but it added a constant to both sides and diluted the
    // isolating metric.
    private static final List<Map<Set<MappedValue<Resource>>, Set<MappedValue<Resource>>>> SUBJECTS_AND_SUBJECT_GRAPHS =
            IntStream.range(0, DISTINCT_ROWS)
                    // The triples mapper hands the POMs one entry per subject map; this shape has one.
                    .mapToObj(index -> Map.of(Set.of(SUBJECTS.get(index)), SUBJECT_GRAPHS))
                    .toList();

    private static final List<ExpressionEvaluation> ROW_EVALUATIONS = IntStream.range(0, DISTINCT_ROWS)
            .mapToObj(index -> {
                var values = ROW_VALUES.get(index);
                return (ExpressionEvaluation) reference -> Optional.ofNullable(values.get(reference));
            })
            .toList();

    private static Result measure(int rows, RecordEvaluator recordEvaluator) {
        var threadBean = (ThreadMXBean) ManagementFactory.getThreadMXBean();
        // getId() rather than the JDK-19 threadId(), which is not visible under --release 17.
        var threadId = Thread.currentThread().getId();

        System.gc();
        var allocatedBefore = threadBean.getThreadAllocatedBytes(threadId);
        var startNanos = System.nanoTime();

        var statements = 0L;
        for (var record = 0; record < rows; record++) {
            statements += recordEvaluator.evaluate(record);
        }

        var elapsedNanos = System.nanoTime() - startNanos;
        var allocated = threadBean.getThreadAllocatedBytes(threadId) - allocatedBefore;

        return new Result(allocated, elapsedNanos / 1_000_000, rows, statements);
    }

    private static String format(String measures, String mode, Result result) {
        return "%-22s | %-12s | %14.1f | %14.1f | %13d"
                .formatted(
                        measures,
                        mode,
                        result.allocatedBytes() / (1024.0 * 1024.0),
                        result.allocatedBytes() / (double) result.rows(),
                        result.elapsedMillis());
    }

    @FunctionalInterface
    private interface RecordEvaluator {
        long evaluate(int record);
    }

    @FunctionalInterface
    private interface RunnerFunction {
        Result run(int rows);
    }

    private record Result(long allocatedBytes, long elapsedMillis, int rows, long statements) {}
}
