package io.carml.engine.rdf;

import static io.carml.engine.rdf.util.CollectionResults.appendScopedCollectionResults;
import static io.carml.engine.rdf.util.CollectionResults.scopedCollectionResult;
import static io.carml.engine.rdf.util.MappedStatements.streamCartesianProductBytes;
import static io.carml.engine.rdf.util.MappedStatements.streamCartesianProductMappedStatements;
import static io.carml.util.Fluxes.concatSequential;
import static io.carml.util.LogUtil.exception;
import static io.carml.util.LogUtil.log;
import static java.util.stream.Collectors.toUnmodifiableSet;

import io.carml.engine.*;
import io.carml.engine.rdf.cc.MergeableRdfContainer;
import io.carml.engine.rdf.cc.MergeableRdfList;
import io.carml.engine.rdf.cc.RdfContainer;
import io.carml.engine.rdf.cc.RdfList;
import io.carml.logicalsourceresolver.DatatypeMapper;
import io.carml.logicalsourceresolver.ExpressionEvaluation;
import io.carml.model.*;
import io.carml.output.NTriplesTermEncoder;
import java.util.*;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import lombok.NonNull;
import lombok.extern.slf4j.Slf4j;
import org.eclipse.rdf4j.model.*;
import org.eclipse.rdf4j.model.Resource;
import reactor.core.publisher.Flux;

@Slf4j
public class RdfPredicateObjectMapper {

    private final Set<TermGenerator<Resource>> graphGenerators;

    /**
     * The predicate generators in a list, for indexed access on the single-generator fast path.
     */
    private final List<TermGenerator<IRI>> predicateGeneratorList;

    /**
     * The streaming subset of the object generators. Whether a generator is streaming is fixed at
     * construction, so the partition the record path used to rebuild per row lives here instead.
     */
    private final List<StreamingTermGenerator<? extends Value>> streamingGenerators;

    /** The complement of {@link #streamingGenerators} — the generators evaluated eagerly per row. */
    private final List<TermGenerator<? extends Value>> eagerObjectGenerators;

    /** Whether this POM declares any graph maps; fixed per mapping, checked per record. */
    private final boolean hasGraphGenerators;

    @NonNull
    private final ValueFactory valueFactory;

    private RdfPredicateObjectMapper(
            Set<TermGenerator<Resource>> graphGenerators,
            Set<TermGenerator<IRI>> predicateGenerators,
            Set<TermGenerator<? extends Value>> objectGenerators,
            @NonNull ValueFactory valueFactory) {
        this.graphGenerators = graphGenerators;
        this.valueFactory = valueFactory;
        this.predicateGeneratorList = List.copyOf(predicateGenerators);
        this.hasGraphGenerators = !graphGenerators.isEmpty();

        // Streaming generators emit values lazily on subscription so the per-row cartesian-product
        // cardinality is bounded by the working-set size, not the full product. Eager generators
        // materialize their results once per row. Which bucket a generator belongs to is a pure
        // type property of the generator, so the partition is computed once here.
        this.streamingGenerators = objectGenerators.stream()
                .filter(StreamingTermGenerator.class::isInstance)
                .<StreamingTermGenerator<? extends Value>>map(g -> (StreamingTermGenerator<? extends Value>) g)
                .toList();
        this.eagerObjectGenerators = objectGenerators.stream()
                .filter(g -> !(g instanceof StreamingTermGenerator))
                .toList();
    }

    /**
     * Whether this POM declares graph maps. Used by {@link RdfTriplesMapper} to decide whether a
     * mergeable accumulator can ever receive anything: {@link #evaluatePom} only populates
     * {@code mergeableObjects} when the evaluated POM graphs are non-empty, which requires at least
     * one graph generator.
     *
     * @return {@code true} if this POM has at least one graph generator
     */
    boolean hasGraphGenerators() {
        return hasGraphGenerators;
    }

    public static RdfPredicateObjectMapper of(
            @NonNull PredicateObjectMap pom, @NonNull TriplesMap triplesMap, @NonNull RdfMapperConfig rdfMapperConfig) {
        var rdfTermGeneratorFactory = (RdfTermGeneratorFactory) rdfMapperConfig.getTermGeneratorFactory();
        var graphGenerators = RdfTriplesMapper.createGraphGenerators(pom.getGraphMaps(), rdfTermGeneratorFactory);
        var predicateGenerators = createPredicateGenerators(pom, triplesMap, rdfTermGeneratorFactory);
        var objectMaps = pom.getObjectMaps();
        var objectGenerators = createObjectGenerators(objectMaps, triplesMap, rdfTermGeneratorFactory);

        return new RdfPredicateObjectMapper(
                graphGenerators,
                predicateGenerators,
                objectGenerators,
                rdfMapperConfig.getValueFactorySupplier().get());
    }

    /**
     * Creates an {@link RdfPredicateObjectMapper} for the unified view path. Joinless RefObjectMaps
     * are handled inline (same as the LS path), while joined RefObjectMaps use the expression prefix
     * from the view left joins.
     *
     * @param pom the predicate-object map
     * @param triplesMap the TriplesMap containing the POM
     * @param rdfMapperConfig the mapper configuration
     * @param rdfTermGeneratorFactory the term generator factory (may include refObjectMapPrefixes)
     * @param refObjectMapPrefixes mapping from each handled RefObjectMap to its expression prefix
     * @return a new {@link RdfPredicateObjectMapper} for the view path
     */
    public static RdfPredicateObjectMapper forView(
            PredicateObjectMap pom,
            TriplesMap triplesMap,
            RdfMapperConfig rdfMapperConfig,
            RdfTermGeneratorFactory rdfTermGeneratorFactory,
            Map<RefObjectMap, String> refObjectMapPrefixes) {

        var graphGenerators = RdfTriplesMapper.createGraphGenerators(pom.getGraphMaps(), rdfTermGeneratorFactory);
        var predicateGenerators = createPredicateGenerators(pom, triplesMap, rdfTermGeneratorFactory);
        var objectMaps = pom.getObjectMaps();

        Set<TermGenerator<? extends Value>> objectGenerators = Stream.concat(
                        Stream.concat(
                                createObjectMapGenerators(objectMaps, triplesMap, rdfTermGeneratorFactory),
                                createJoinlessRefObjectMapGeneratorsForView(
                                        objectMaps, triplesMap, rdfTermGeneratorFactory)),
                        createJoinedRefObjectMapGenerators(
                                objectMaps, triplesMap, rdfTermGeneratorFactory, refObjectMapPrefixes))
                .collect(toUnmodifiableSet());

        return new RdfPredicateObjectMapper(
                graphGenerators,
                predicateGenerators,
                objectGenerators,
                rdfMapperConfig.getValueFactorySupplier().get());
    }

    /**
     * Creates term generators for joinless RefObjectMaps in the view path. Works when the TriplesMap
     * logicalSource is still a LogicalSource (pre-wrapping).
     */
    private static Stream<TermGenerator<? extends Value>> createJoinlessRefObjectMapGeneratorsForView(
            Set<BaseObjectMap> objectMaps, TriplesMap triplesMap, RdfTermGeneratorFactory termGeneratorFactory) {
        var logicalSource = triplesMap.getLogicalSource();
        if (!(logicalSource instanceof LogicalSource ls)) {
            return Stream.empty();
        }
        return objectMaps.stream()
                .filter(RefObjectMap.class::isInstance)
                .map(RefObjectMap.class::cast)
                .filter(rom -> rom.getJoinConditions().isEmpty() || rom.isSelfJoining(triplesMap))
                .map(rom -> checkLogicalSource(rom, ls, triplesMap))
                .flatMap(rom -> createRefObjectJoinlessMapper(rom, triplesMap, termGeneratorFactory, null));
    }

    /**
     * Creates term generators for joined RefObjectMaps using the expression prefix from view left
     * joins.
     */
    private static Stream<TermGenerator<? extends Value>> createJoinedRefObjectMapGenerators(
            Set<BaseObjectMap> objectMaps,
            TriplesMap triplesMap,
            RdfTermGeneratorFactory termGeneratorFactory,
            Map<RefObjectMap, String> refObjectMapPrefixes) {
        return objectMaps.stream()
                .filter(RefObjectMap.class::isInstance)
                .map(RefObjectMap.class::cast)
                .filter(rom -> !rom.getJoinConditions().isEmpty() && !rom.isSelfJoining(triplesMap))
                .filter(refObjectMapPrefixes::containsKey)
                .flatMap(rom -> createRefObjectJoinlessMapper(
                        rom, triplesMap, termGeneratorFactory, refObjectMapPrefixes.get(rom)));
    }

    static Set<TermGenerator<IRI>> createPredicateGenerators(
            PredicateObjectMap pom, TriplesMap triplesMap, RdfTermGeneratorFactory termGeneratorFactory) {
        return pom.getPredicateMaps().stream()
                .map(predicateMap -> {
                    try {
                        return termGeneratorFactory.getPredicateGenerator(predicateMap);
                    } catch (RuntimeException ex) {
                        throw new TriplesMapperException(
                                String.format(
                                        "Exception occurred while creating predicate generator for %s",
                                        exception(triplesMap, predicateMap)),
                                ex);
                    }
                })
                .collect(toUnmodifiableSet());
    }

    private static Set<TermGenerator<? extends Value>> createObjectGenerators(
            Set<BaseObjectMap> objectMaps, TriplesMap triplesMap, RdfTermGeneratorFactory termGeneratorFactory) {
        return Stream.concat(
                        // object maps -> object generators
                        createObjectMapGenerators(objectMaps, triplesMap, termGeneratorFactory),
                        // ref object maps without joins -> object generators.
                        createJoinlessRefObjectMapGenerators(objectMaps, triplesMap, termGeneratorFactory))
                .collect(toUnmodifiableSet());
    }

    @SuppressWarnings("java:S3864")
    static Stream<TermGenerator<Value>> createObjectMapGenerators(
            Set<BaseObjectMap> objectMaps, TriplesMap triplesMap, RdfTermGeneratorFactory termGeneratorFactory) {
        return objectMaps.stream()
                .filter(ObjectMap.class::isInstance)
                .peek(objectMap -> LOG.debug("Creating term generator for ObjectMap {}", log(triplesMap, objectMap)))
                .map(objectMap -> {
                    try {
                        return termGeneratorFactory.getObjectGenerator((ObjectMap) objectMap);
                    } catch (RuntimeException ex) {
                        throw new TriplesMapperException(
                                String.format(
                                        "Exception occurred while creating object generator for %s",
                                        exception(triplesMap, objectMap)),
                                ex);
                    }
                });
    }

    private static RefObjectMap checkLogicalSource(
            RefObjectMap refObjectMap, LogicalSource logicalSource, TriplesMap triplesMap) {
        if (LOG.isDebugEnabled()) {
            LOG.debug(
                    "Checking if logicalSource for parent triples map {} is equal",
                    log(refObjectMap.getParentTriplesMap()));
        }

        var parentLogicalSource =
                (LogicalSource) refObjectMap.getParentTriplesMap().getLogicalSource();

        if (parentLogicalSource == null) {
            throw new TriplesMapperException(String.format(
                    "Could not determine logical source of parent TriplesMap on RefObjectMap %s%nPossibly the parent "
                            + "triples map does not exist, or the reference to it is misspelled?",
                    exception(triplesMap, refObjectMap)));
        }

        if (!logicalSource.equals(parentLogicalSource)) {
            throw new TriplesMapperException(String.format(
                    "Logical sources are not equal.%n%nParent logical source: %s%n%nChild logical source: %s%n%nNot "
                            + "equal in RefObjectMap %s",
                    log(refObjectMap.getParentTriplesMap(), parentLogicalSource),
                    log(triplesMap, logicalSource),
                    exception(triplesMap, refObjectMap)));
        }

        return refObjectMap;
    }

    @SuppressWarnings("java:S3864")
    private static Stream<TermGenerator<? extends Value>> createJoinlessRefObjectMapGenerators(
            Set<BaseObjectMap> objectMaps, TriplesMap triplesMap, RdfTermGeneratorFactory termGeneratorFactory) {

        // LogicalView-based TMs do not support joinless RefObjectMaps — joins are handled by the
        // LogicalView evaluator. Skip the cast and return an empty stream.
        if (!(triplesMap.getLogicalSource() instanceof LogicalSource logicalSource)) {
            return Stream.empty();
        }

        return objectMaps.stream()
                .filter(RefObjectMap.class::isInstance)
                .peek(objectMap -> LOG.debug("Creating mapper for RefObjectMap {}", log(triplesMap, objectMap)))
                .map(RefObjectMap.class::cast)
                .filter(refObjMap -> refObjMap.getJoinConditions().isEmpty() || refObjMap.isSelfJoining(triplesMap))
                // ref object maps without joins MUST have an identical logical source.
                .map(refObjMap -> checkLogicalSource(refObjMap, logicalSource, triplesMap))
                .flatMap(refObjMap -> createRefObjectJoinlessMapper(refObjMap, triplesMap, termGeneratorFactory, null));
    }

    private static Stream<TermGenerator<? extends Value>> createRefObjectJoinlessMapper(
            RefObjectMap refObjectMap,
            TriplesMap triplesMap,
            RdfTermGeneratorFactory termGeneratorFactory,
            String expressionPrefix) {
        try {
            return refObjectMap.getParentTriplesMap().getSubjectMaps().stream()
                    .map(parentSubjectMap -> expressionPrefix != null
                            ? parentSubjectMap.applyExpressionAdapter(
                                    refExpression -> String.format("%s%s", expressionPrefix, refExpression))
                            : parentSubjectMap)
                    .map(termGeneratorFactory::getSubjectGenerator);
        } catch (RuntimeException ex) {
            throw new TriplesMapperException(
                    String.format("Exception occurred for %s", exception(triplesMap, refObjectMap)), ex);
        }
    }

    /**
     * Maps one iteration's predicate-object results to {@link Statement}s.
     *
     * @param expressionEvaluation the expression evaluation for the current iteration
     * @param datatypeMapper the datatype mapper for the current iteration
     * @param subjectsAndSubjectGraphs subjects mapped to their associated graphs. Must be effectively
     *     immutable for the lifetime of the returned {@link Flux}, not merely for the duration of
     *     this call: when this POM declares no graph maps the map is passed through <em>by
     *     reference</em> rather than rebuilt, and the streaming-generator sources capture it until
     *     they terminate.
     * @return a {@link Flux} of mapped statements
     */
    public Flux<MappingResult<Statement>> map(
            ExpressionEvaluation expressionEvaluation,
            DatatypeMapper datatypeMapper,
            Map<Set<MappedValue<Resource>>, Set<MappedValue<Resource>>> subjectsAndSubjectGraphs) {
        var pom = evaluatePom(expressionEvaluation, datatypeMapper, subjectsAndSubjectGraphs);
        if (pom == null) {
            return Flux.empty();
        }

        // A list, not a set: every element is a freshly created Flux, so the set this replaces was
        // hashing by identity and its set semantics were vacuous. The list also makes emission order
        // deterministic, where the set made it vary between runs.
        var statementFluxes = new ArrayList<Flux<MappingResult<Statement>>>();

        if (!pom.regularObjects().isEmpty()) {
            pom.subjectsAndAllGraphs().entrySet().stream()
                    .map(entry -> Flux.fromStream(streamCartesianProductMappedStatements(
                            entry.getKey(),
                            pom.predicates(),
                            pom.regularObjects(),
                            entry.getValue(),
                            RdfTriplesMapper.defaultGraphModifier,
                            valueFactory,
                            RdfTriplesMapper.logAddStatements)))
                    .forEach(statementFluxes::add);
        }

        // For mergeable collection objects with graphs, create graph-scoped instances
        // that carry linking triple info (subjects, predicates) and will generate per-graph
        // structures with fresh blank nodes after merging.
        if (!pom.mergeableObjects().isEmpty()) {
            var mergeableCollectionResults = Flux.fromStream(pom.mergeableObjects().stream()
                    .flatMap(obj -> scopeMergeableForGraphs(obj, pom.subjectsAndAllGraphs(), pom.predicates())));

            statementFluxes.add(mergeableCollectionResults);
        }

        // Scanned with plain loops rather than a stream pipeline: this runs per record and per POM,
        // and in the overwhelmingly common case none of these values is a collection, so the stream
        // (and the merge source it fed) produced nothing. The project prefers streams for data
        // transformation, but stream plumbing is a measurable share of this pipeline's profile.
        var collectionResults = appendScopedCollectionResults(null, pom.predicates(), pom.pomGraphs());
        collectionResults = appendScopedCollectionResults(collectionResults, pom.regularObjects(), pom.pomGraphs());
        collectionResults = appendScopedCollectionResults(collectionResults, pom.pomGraphs(), pom.pomGraphs());
        if (collectionResults != null) {
            statementFluxes.add(Flux.fromIterable(collectionResults));
        }

        // Streaming generators: build a per-generator flux that emits link triples + per-object
        // collection results lazily. Subscribing only allocates a working-set window of one rdf:List /
        // rdf:Container at a time, regardless of total cartesian-product cardinality.
        for (var streamingGen : pom.streamingGenerators()) {
            var streamingFlux = streamingObjectsFlux(
                    streamingGen,
                    expressionEvaluation,
                    datatypeMapper,
                    pom.subjectsAndAllGraphs(),
                    pom.predicates(),
                    pom.pomGraphs());
            statementFluxes.add(streamingFlux);
        }

        if (statementFluxes.isEmpty()) {
            // Defensive. Not reachable via RdfTriplesMapper, which never passes an empty
            // subjectsAndSubjectGraphs: it returns early when no subject map produced subjects.
            // An external caller passing an empty map, with no mergeables, no collection results and
            // no streaming generators, would land here — as it did before, via an empty Flux.merge.
            return Flux.empty();
        }

        return statementFluxes.size() == 1 ? statementFluxes.get(0) : Flux.merge(statementFluxes);
    }

    /**
     * Evaluates the per-iteration generators and partitions object generators into the eager and
     * streaming buckets shared by {@link #map} and {@link #mapToBytes}. Returns {@code null} when
     * the POM produces no output for this iteration (no predicates, or no objects from either
     * bucket) — callers translate that into {@code Flux.empty()}.
     *
     * <p>Visibility: package-private so the per-record short-circuits below can be asserted directly
     * by white-box unit tests. Not part of the public engine API.
     */
    EvaluatedPom evaluatePom(
            ExpressionEvaluation expressionEvaluation,
            DatatypeMapper datatypeMapper,
            Map<Set<MappedValue<Resource>>, Set<MappedValue<Resource>>> subjectsAndSubjectGraphs) {
        var predicates = evaluatePredicates(expressionEvaluation, datatypeMapper);

        if (predicates.isEmpty()) {
            return null;
        }

        var eagerObjects = evaluateEagerObjects(expressionEvaluation, datatypeMapper);

        if (eagerObjects.isEmpty() && streamingGenerators.isEmpty()) {
            return null;
        }

        Set<MappedValue<Resource>> pomGraphs = hasGraphGenerators
                ? graphGenerators.stream()
                        .flatMap(graphGenerator -> graphGenerator.apply(expressionEvaluation, datatypeMapper).stream())
                        .collect(toUnmodifiableSet())
                : Set.of();

        Map<Set<MappedValue<Resource>>, Set<MappedValue<Resource>>> subjectsAndAllGraphs;
        List<MappedValue<? extends Value>> mergeableObjects;
        List<MappedValue<? extends Value>> regularObjects;

        if (pomGraphs.isEmpty()) {
            // With no POM graphs the rebuilt map is entry-for-entry content-identical to its input,
            // so the input reference is passed straight through. Safe because the caller fully
            // populates that map before evaluating any POM and never mutates it afterwards.
            subjectsAndAllGraphs = subjectsAndSubjectGraphs;
            // Mergeables only ever route through the accumulator path when the POM has graphs, so
            // with none there is nothing to separate out and the eager objects pass through as-is.
            mergeableObjects = List.of();
            regularObjects = eagerObjects;
        } else {
            subjectsAndAllGraphs = addPomGraphsToSubjectsAndSubjectGraphs(subjectsAndSubjectGraphs, pomGraphs);

            // Mergeables-with-graphs go through the cross-iteration accumulator path. Everything else
            // (including non-mergeable RdfList/RdfContainer instances) flows through the
            // cartesian-product step so the linking triple <subject, predicate, head> is emitted
            // alongside the structural triples emitted from the collection-results stream.
            mergeableObjects = eagerObjects.stream()
                    .filter(RdfPredicateObjectMapper::isMergeableCollection)
                    .toList();

            // The O(n*m) contains scan only ever runs here, in the graphs case. It is kept (rather
            // than negating isMergeableCollection) so the filter stays equality-based, exactly as
            // before.
            regularObjects = mergeableObjects.isEmpty()
                    ? eagerObjects
                    : eagerObjects.stream()
                            .filter(obj -> !mergeableObjects.contains(obj))
                            .toList();
        }

        return new EvaluatedPom(
                predicates, streamingGenerators, regularObjects, mergeableObjects, pomGraphs, subjectsAndAllGraphs);
    }

    private Set<MappedValue<IRI>> evaluatePredicates(
            ExpressionEvaluation expressionEvaluation, DatatypeMapper datatypeMapper) {
        if (predicateGeneratorList.size() == 1) {
            var predicateValues = predicateGeneratorList.get(0).apply(expressionEvaluation, datatypeMapper);
            return switch (predicateValues.size()) {
                case 0 -> Set.of();
                case 1 -> Set.of(predicateValues.get(0));
                // Set.copyOf de-duplicates and rejects nulls exactly like toUnmodifiableSet.
                default -> Set.copyOf(predicateValues);
            };
        }

        return predicateGeneratorList.stream()
                .map(g -> g.apply(expressionEvaluation, datatypeMapper))
                .flatMap(List::stream)
                .collect(toUnmodifiableSet());
    }

    private List<MappedValue<? extends Value>> evaluateEagerObjects(
            ExpressionEvaluation expressionEvaluation, DatatypeMapper datatypeMapper) {
        if (eagerObjectGenerators.size() == 1) {
            // List.copyOf, not the generator's list directly: the result is aliased into
            // regularObjects, so it has to be immutable. It returns its argument unchanged only for
            // List12/ListN — constant and blank-node generators hit that; the generators that route
            // through Stream.toList() return an UnmodifiableRandomAccessList and are copied. Either
            // way this replaces a stream pipeline plus its own copy, so it is never worse.
            return List.copyOf(eagerObjectGenerators.get(0).apply(expressionEvaluation, datatypeMapper));
        }

        return eagerObjectGenerators.stream()
                .map(g -> g.apply(expressionEvaluation, datatypeMapper))
                .<MappedValue<? extends Value>>flatMap(List::stream)
                .toList();
    }

    /**
     * Per-iteration POM evaluation snapshot shared by the statement and byte emission paths.
     * {@code regularObjects} are the eager objects that flow through the cartesian-product step;
     * {@code mergeableObjects} are eager mergeable collections with graphs that need cross-iteration
     * accumulation; {@code streamingGenerators} hold their per-row output until subscription.
     *
     * <p>Visibility: package-private alongside {@link #evaluatePom}, for white-box unit tests.
     */
    record EvaluatedPom(
            Set<MappedValue<IRI>> predicates,
            List<StreamingTermGenerator<? extends Value>> streamingGenerators,
            List<MappedValue<? extends Value>> regularObjects,
            List<MappedValue<? extends Value>> mergeableObjects,
            Set<MappedValue<Resource>> pomGraphs,
            Map<Set<MappedValue<Resource>>, Set<MappedValue<Resource>>> subjectsAndAllGraphs) {}

    /**
     * Builds a backpressure-aware {@link Flux} for a single streaming object generator. Each emitted
     * object is fanned out into its own link-triple stream (subject × predicate × object × graph) and
     * the collection-results stream for the object's structural triples; the generator stream is
     * consumed lazily so peak working-set is one collection at a time.
     */
    private Flux<MappingResult<Statement>> streamingObjectsFlux(
            StreamingTermGenerator<? extends Value> streamingGen,
            ExpressionEvaluation expressionEvaluation,
            DatatypeMapper datatypeMapper,
            Map<Set<MappedValue<Resource>>, Set<MappedValue<Resource>>> subjectsAndAllGraphs,
            Set<MappedValue<IRI>> predicates,
            Set<MappedValue<Resource>> pomGraphs) {
        return Flux.<MappedValue<? extends Value>>fromStream(
                        () -> streamingGen.applyAsStream(expressionEvaluation, datatypeMapper))
                .concatMap(obj -> {
                    if (isMergeableCollection(obj) && !pomGraphs.isEmpty()) {
                        // Mergeable streaming objects are not produced by the cartesian-product gather
                        // strategy in scope here. If a future generator violates this assumption, the
                        // streaming path would be unsafe (mergeables require cross-iteration accumulation
                        // and graph-scoped instance creation, neither of which is wired up here).
                        return Flux.error(new IllegalStateException(
                                "Streaming term generator emitted a mergeable collection object with graphs. "
                                        + "Mergeable collections must be handled via the eager accumulator path."));
                    }
                    var perObjectFluxes = subjectsAndAllGraphs.entrySet().stream()
                            .map(entry -> Flux.fromStream(() -> streamCartesianProductMappedStatements(
                                    entry.getKey(),
                                    predicates,
                                    List.of(obj),
                                    entry.getValue(),
                                    RdfTriplesMapper.defaultGraphModifier,
                                    valueFactory,
                                    RdfTriplesMapper.logAddStatements)))
                            .toList();

                    var linkTriples = concatSequential(perObjectFluxes);

                    var collResult = scopedCollectionResult(obj, pomGraphs);
                    if (collResult == null) {
                        return linkTriples;
                    }
                    return concatSequential(linkTriples, Flux.just(collResult));
                });
    }

    /**
     * Encodes predicate-object mapping results directly to N-Triples/N-Quads bytes, bypassing
     * {@link Statement} creation. Regular objects are encoded via the cartesian product byte path.
     * Collection objects ({@link RdfList}, {@link RdfContainer}) and mergeable collections have their
     * internal Statements encoded to bytes via the encoder.
     *
     * <p>Mergeable collection objects are returned separately via the provided accumulator list so
     * the caller can handle cross-iteration merging.
     *
     * <p>Returns a {@link Flux} of byte arrays. Streaming object generators (e.g. cartesian-product
     * gather maps) emit their outputs lazily — the caller subscribes once and the per-object link
     * triples and structural triples flow through without materializing the full cartesian product.
     *
     * @param expressionEvaluation the expression evaluation for the current iteration
     * @param datatypeMapper the datatype mapper for the current iteration
     * @param subjectsAndSubjectGraphs subjects mapped to their associated graphs
     * @param encoder the encoder to use for byte serialization
     * @param mergeableAccumulator accumulator for mergeable results that must be handled by the caller
     * @param includeGraph whether to include the graph field in encoded output (true for N-Quads,
     *     false for N-Triples)
     * @return a {@link Flux} of encoded byte arrays
     */
    Flux<byte[]> mapToBytes(
            ExpressionEvaluation expressionEvaluation,
            DatatypeMapper datatypeMapper,
            Map<Set<MappedValue<Resource>>, Set<MappedValue<Resource>>> subjectsAndSubjectGraphs,
            NTriplesTermEncoder encoder,
            List<MappingResult<Statement>> mergeableAccumulator,
            boolean includeGraph) {
        var pom = evaluatePom(expressionEvaluation, datatypeMapper, subjectsAndSubjectGraphs);
        if (pom == null) {
            return Flux.empty();
        }

        var fluxes = new ArrayList<Flux<byte[]>>();

        if (!pom.regularObjects().isEmpty()) {
            // Encode regular objects via cartesian product bytes. This is also where non-mergeable
            // RdfList/RdfContainer linking triples are emitted: their getValue() returns the head/
            // container BNode, so the cartesian product yields <s, p, head> naturally.
            for (var entry : pom.subjectsAndAllGraphs().entrySet()) {
                var subjects = entry.getKey();
                var graphs = entry.getValue();
                fluxes.add(Flux.fromStream(() -> streamCartesianProductBytes(
                        subjects,
                        pom.predicates(),
                        pom.regularObjects(),
                        graphs,
                        RdfTriplesMapper.defaultGraphModifier,
                        encoder,
                        includeGraph)));
            }
        }

        // Encode collection results discovered in any of (predicates, regularObjects, pomGraphs).
        // For RdfList/RdfContainer objects in regularObjects this yields the structural triples
        // (rdf:type + rdf:_<n> members for containers, or the rdf:first/rdf:rest cons cells for
        // lists). Flux.from(coll.getResults()) is safe: getResults() builds statements lazily via a
        // synchronous Stream (no scheduler-crossing), and each added flux stays unsubscribed until
        // its turn in the sequential concat, which is what keeps the shared encoder buffer in order.
        //
        // Scanned with plain loops rather than a stream pipeline: this runs per record and per POM,
        // and usually finds nothing. The project prefers streams for data transformation, but stream
        // plumbing is a measurable share of this pipeline's profile.
        appendCollectionByteFluxes(fluxes, pom.predicates(), pom.pomGraphs(), encoder, includeGraph);
        appendCollectionByteFluxes(fluxes, pom.regularObjects(), pom.pomGraphs(), encoder, includeGraph);
        appendCollectionByteFluxes(fluxes, pom.pomGraphs(), pom.pomGraphs(), encoder, includeGraph);

        // Handle mergeable objects -- collect them for cross-iteration merging by the caller.
        // Mergeables resolve to byte output later when the merged tail is emitted; the caller writes
        // them into mergeableAccumulator synchronously before subscribing to the returned flux so the
        // accumulator is populated by the time downstream observers inspect it.
        if (!pom.mergeableObjects().isEmpty()) {
            pom.mergeableObjects().stream()
                    .flatMap(obj -> scopeMergeableForGraphs(obj, pom.subjectsAndAllGraphs(), pom.predicates()))
                    .forEach(mergeableAccumulator::add);
        }

        // Streaming generators: build a per-generator flux that emits link triples + per-object
        // structural triples directly as bytes, with no intermediate List<byte[]>.
        for (var streamingGen : pom.streamingGenerators()) {
            fluxes.add(streamingObjectsBytesFlux(
                    streamingGen,
                    expressionEvaluation,
                    datatypeMapper,
                    pom.subjectsAndAllGraphs(),
                    pom.predicates(),
                    pom.pomGraphs(),
                    encoder,
                    includeGraph));
        }

        if (fluxes.isEmpty()) {
            return Flux.empty();
        }

        if (fluxes.size() == 1) {
            return fluxes.get(0);
        }

        // Sequential by design: the byte encoder is single-threaded per mapping (see RmlMapper's
        // per-mapping NTriplesTermEncoder). Do NOT switch to Flux.merge — the statement path does,
        // but the byte path's shared-per-mapping encoder would then be accessed concurrently.
        return concatSequential(fluxes);
    }

    /**
     * Appends one lazy byte flux per collection result ({@link RdfList} / {@link RdfContainer})
     * found among {@code values}. The fluxes are not subscribed to here, so appends into the shared
     * encoder buffer still happen in subscription order.
     */
    private void appendCollectionByteFluxes(
            List<Flux<byte[]>> fluxes,
            Collection<? extends MappedValue<? extends Value>> values,
            Set<MappedValue<Resource>> graphs,
            NTriplesTermEncoder encoder,
            boolean includeGraph) {
        for (var value : values) {
            var collectionResult = scopedCollectionResult(value, graphs);
            if (collectionResult != null) {
                fluxes.add(Flux.from(collectionResult.getResults())
                        .mapNotNull(stmt -> appendStatementChunk(stmt, encoder, includeGraph)));
            }
        }
    }

    /**
     * Builds a {@link Flux} of encoded bytes for one streaming object generator. Per-object link
     * triples and structural triples are emitted lazily via {@code concatMap} so peak working-set
     * stays bounded in the per-record cartesian-product cardinality.
     */
    private Flux<byte[]> streamingObjectsBytesFlux(
            StreamingTermGenerator<? extends Value> streamingGen,
            ExpressionEvaluation expressionEvaluation,
            DatatypeMapper datatypeMapper,
            Map<Set<MappedValue<Resource>>, Set<MappedValue<Resource>>> subjectsAndAllGraphs,
            Set<MappedValue<IRI>> predicates,
            Set<MappedValue<Resource>> pomGraphs,
            NTriplesTermEncoder encoder,
            boolean includeGraph) {
        return Flux.<MappedValue<? extends Value>>fromStream(
                        () -> streamingGen.applyAsStream(expressionEvaluation, datatypeMapper))
                .concatMap(obj -> {
                    if (isMergeableCollection(obj) && !pomGraphs.isEmpty()) {
                        return Flux.error(new IllegalStateException(
                                "Streaming term generator emitted a mergeable collection object with graphs. "
                                        + "Mergeable collections must be handled via the eager accumulator path."));
                    }
                    var perObjectByteFluxes = subjectsAndAllGraphs.entrySet().stream()
                            .map(entry -> Flux.fromStream(() -> streamCartesianProductBytes(
                                    entry.getKey(),
                                    predicates,
                                    List.of(obj),
                                    entry.getValue(),
                                    RdfTriplesMapper.defaultGraphModifier,
                                    encoder,
                                    includeGraph)))
                            .toList();

                    var linkBytes = concatSequential(perObjectByteFluxes);

                    var collResult = scopedCollectionResult(obj, pomGraphs);
                    if (collResult == null) {
                        return linkBytes;
                    }
                    var collBytes = Flux.from(collResult.getResults())
                            .mapNotNull(stmt -> appendStatementChunk(stmt, encoder, includeGraph));
                    return concatSequential(linkBytes, collBytes);
                });
    }

    private static byte[] appendStatementChunk(Statement stmt, NTriplesTermEncoder encoder, boolean includeGraph) {
        if (includeGraph) {
            encoder.appendNQuad(stmt.getSubject(), stmt.getPredicate(), stmt.getObject(), stmt.getContext());
        } else {
            encoder.appendNTriple(stmt.getSubject(), stmt.getPredicate(), stmt.getObject());
        }
        return encoder.takeChunkIfFull();
    }

    private static boolean isMergeableCollection(MappedValue<? extends Value> mappedValue) {
        return mappedValue instanceof MergeableRdfList || mappedValue instanceof MergeableRdfContainer;
    }

    /**
     * Creates graph-scoped mergeable collection instances that carry linking triple info.
     * The linking triples (subject-predicate-head-graph) will be generated by the mergeable
     * after merging, when {@code getResults()} is called.
     */
    @SuppressWarnings("unchecked")
    private Stream<MappingResult<Statement>> scopeMergeableForGraphs(
            MappedValue<? extends Value> mergeableObj,
            Map<Set<MappedValue<Resource>>, Set<MappedValue<Resource>>> subjectsAndAllGraphs,
            Set<MappedValue<IRI>> predicates) {
        var predicateIris = predicates.stream().map(MappedValue::getValue).collect(toUnmodifiableSet());

        return subjectsAndAllGraphs.entrySet().stream().flatMap(entry -> {
            var subjectResources =
                    entry.getKey().stream().map(MappedValue::getValue).collect(toUnmodifiableSet());

            var graphResources = entry.getValue().stream()
                    .map(mv -> RdfTriplesMapper.defaultGraphModifier.apply(mv.getValue()))
                    .filter(Objects::nonNull)
                    .collect(toUnmodifiableSet());

            if (graphResources.isEmpty()) {
                // No effective graphs; fall back to default graph behavior
                return Stream.of((MappingResult<Statement>) mergeableObj);
            }

            if (mergeableObj instanceof MergeableRdfList<?> mergeableList) {
                return Stream.of((MappingResult<Statement>)
                        mergeableList.withGraphScope(graphResources, subjectResources, predicateIris));
            } else if (mergeableObj instanceof MergeableRdfContainer<?> mergeableContainer) {
                return Stream.of((MappingResult<Statement>)
                        mergeableContainer.withGraphScope(graphResources, subjectResources, predicateIris));
            }

            return Stream.empty();
        });
    }

    private Map<Set<MappedValue<Resource>>, Set<MappedValue<Resource>>> addPomGraphsToSubjectsAndSubjectGraphs(
            Map<Set<MappedValue<Resource>>, Set<MappedValue<Resource>>> subjectsAndSubjectGraphs,
            Set<MappedValue<Resource>> pomGraphs) {
        return subjectsAndSubjectGraphs.entrySet().stream()
                .collect(Collectors.toUnmodifiableMap(
                        Map.Entry::getKey,
                        subjectsAndSubjectGraphsEntry -> Stream.concat(
                                        subjectsAndSubjectGraphsEntry.getValue().stream(), pomGraphs.stream())
                                .collect(toUnmodifiableSet())));
    }
}
