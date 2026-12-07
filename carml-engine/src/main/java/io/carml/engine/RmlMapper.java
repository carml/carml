package io.carml.engine;

import static io.carml.util.Fluxes.concatSequential;
import static io.carml.util.LogUtil.exception;
import static java.util.stream.Collectors.groupingBy;
import static java.util.stream.Collectors.toSet;

import io.carml.logicalsourceresolver.LogicalSourceRecord;
import io.carml.logicalsourceresolver.LogicalSourceResolver;
import io.carml.logicalsourceresolver.ResolvedSource;
import io.carml.logicalsourceresolver.sourceresolver.SourceResolver;
import io.carml.logicalview.LogicalViewEvaluator;
import io.carml.logicalview.SourceRecordCache;
import io.carml.logicalview.ViewIteration;
import io.carml.model.*;
import io.carml.output.NTriplesTermEncoder;
import io.carml.util.Mappings;
import io.carml.util.TypeRef;
import java.io.InputStream;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import lombok.*;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

@Slf4j
public abstract class RmlMapper<T, K> {
    public static final String DEFAULT_STREAM_NAME = "DEFAULT";

    @Getter
    private final Set<TriplesMap> triplesMaps;

    private final Set<SourceResolver<?>> sourceResolvers;

    private final MappingPipeline<T> mappingPipeline;

    private final Map<K, Set<MergeableMappingResult<K, T>>> mergeables;

    /**
     * Resolved mappings for the mappable subset of triples maps. Each entry pairs an original
     * TriplesMap with its effective LogicalView (explicit or synthetic). Computed eagerly at build
     * time via {@link MappingResolver#resolve(Set)}.
     */
    @Getter
    private final List<ResolvedMapping> resolvedMappings;

    /**
     * LV-based triples mappers, keyed by ResolvedMapping. Empty when no TriplesMap uses an explicit
     * LogicalView. When decomposition is active, a single TriplesMap may have multiple entries (one
     * per decomposition group). Must be identity-keyed: decomposition groups of one TriplesMap are
     * {@code equals} to each other, so an equality-keyed map collapses them into one entry and hands
     * the same mapper to every group.
     */
    private final Map<ResolvedMapping, TriplesMapper<T>> lvTriplesMappers;

    /**
     * Evaluator for LogicalView-based TriplesMap instances. Null when no LV TMs exist.
     */
    private final LogicalViewEvaluator logicalViewEvaluator;

    /**
     * Observer for mapping execution events. Receives callbacks at key points in the pipeline:
     * view evaluation start/complete, iteration processing, statement generation, and mapping
     * completion. Defaults to {@link NoOpObserver} when no observer is configured.
     */
    @Getter(AccessLevel.PROTECTED)
    private final MappingExecutionObserver observer;

    protected RmlMapper(
            @NonNull Set<TriplesMap> triplesMaps,
            @NonNull MappingPipeline<T> mappingPipeline,
            @NonNull Set<SourceResolver<?>> sourceResolvers,
            @NonNull List<ResolvedMapping> resolvedMappings,
            @NonNull Map<ResolvedMapping, TriplesMapper<T>> lvTriplesMappers,
            LogicalViewEvaluator logicalViewEvaluator,
            @NonNull MappingExecutionObserver observer) {
        this.triplesMaps = triplesMaps;
        this.sourceResolvers = sourceResolvers;
        this.mappingPipeline = mappingPipeline;
        this.mergeables = new HashMap<>();
        this.resolvedMappings = resolvedMappings;
        this.lvTriplesMappers = lvTriplesMappers;
        this.logicalViewEvaluator = logicalViewEvaluator;
        this.observer = observer;
    }

    public <R> Flux<T> mapRecord(R providedRecord, Class<R> providedRecordClass) {
        return mapRecord(providedRecord, providedRecordClass, Set.of());
    }

    public <R> Flux<T> mapRecord(R providedRecord, Class<R> providedRecordClass, Set<TriplesMap> triplesMapFilter) {
        var typeRef = TypeRef.forClass(providedRecordClass);
        return assembleOutput(map(null, providedRecord, typeRef, triplesMapFilter));
    }

    public <R> Flux<T> mapRecord(R providedRecord, TypeRef<R> providedRecordTypeRef) {
        return mapRecord(providedRecord, providedRecordTypeRef, Set.of());
    }

    public <R> Flux<T> mapRecord(R providedRecord, TypeRef<R> providedRecordTypeRef, Set<TriplesMap> triplesMapFilter) {
        return assembleOutput(map(null, providedRecord, providedRecordTypeRef, triplesMapFilter));
    }

    public Flux<T> map() {
        return map(Map.of());
    }

    public Flux<T> map(Set<TriplesMap> triplesMapFilter) {
        return map(Map.of(), triplesMapFilter);
    }

    public Flux<T> map(@NonNull InputStream inputStream) {
        return map(Map.of(DEFAULT_STREAM_NAME, inputStream));
    }

    public Flux<T> map(@NonNull InputStream inputStream, Set<TriplesMap> triplesMapFilter) {
        return map(Map.of(DEFAULT_STREAM_NAME, inputStream), triplesMapFilter);
    }

    public Flux<T> map(Map<String, InputStream> namedInputStreams) {
        return map(namedInputStreams, Set.of());
    }

    public Flux<T> map(Map<String, InputStream> namedInputStreams, Set<TriplesMap> triplesMapFilter) {
        return assembleOutput(map(namedInputStreams, null, null, triplesMapFilter));
    }

    /**
     * Hook for assembling the final {@link Flux} of mapping outputs from the upstream
     * {@link MappingResult} flux. The default implementation flattens via
     * {@link MappingResult#getResults()}; subclasses override this to wrap the assembly with
     * statement-level transformations such as deduplication.
     *
     * <p>Both the {@code map(...)} and {@code mapRecord(...)} entry points route through this hook,
     * so a single override covers all output paths. Per-iteration and post-merge observer
     * instrumentation runs upstream of this method via the existing
     * {@link #wrapMergedForObserver(MappingResult)} hook and per-iteration wrappers.
     */
    protected Flux<T> assembleOutput(Flux<MappingResult<T>> mappingResults) {
        return mappingResults.flatMap(MappingResult::getResults);
    }

    private <V> Flux<MappingResult<T>> map(
            Map<String, InputStream> namedInputStreams,
            V providedRecord,
            TypeRef<V> providedRecordTypeRef,
            Set<TriplesMap> triplesMapFilter) {

        if (providedRecord != null) {
            // mapRecord() path — uses LS pipeline
            var mappingContext = MappingContext.<T>builder()
                    .triplesMapFilter(triplesMapFilter)
                    .mappingPipeline(mappingPipeline)
                    .build();
            var recordResults = Flux.fromIterable(
                            getSources(mappingContext, namedInputStreams, providedRecord, providedRecordTypeRef))
                    .flatMap(resolvedSourceEntry ->
                            mapSource(resolvedSourceEntry.getLeft(), mappingContext, resolvedSourceEntry.getRight()))
                    .mapNotNull(this::handleCompletable);

            return concatSequential(
                    List.of(recordResults, mergeMergeables(), checkStrictModeExpressions(mappingContext)));
        }

        // Normal map() path — uses view pipeline exclusively
        var viewResults = mapLogicalViews(namedInputStreams, triplesMapFilter).mapNotNull(this::handleCompletable);

        return concatSequential(viewResults, mergeMergeables());
    }

    @SuppressWarnings("unchecked")
    private synchronized MappingResult<T> handleCompletable(MappingResult<T> mappingResult) {
        if (mappingResult instanceof MergeableMappingResult<?, ?> completable) {
            var completableToMerge = (MergeableMappingResult<K, T>) completable;
            var completableSet = new LinkedHashSet<MergeableMappingResult<K, T>>();
            completableSet.add(completableToMerge);
            mergeables.merge(completableToMerge.getKey(), completableSet, (c1, c2) -> {
                c1.addAll(c2);
                return c1;
            });
            return null;
        }

        return mappingResult;
    }

    private <V> Set<Pair<Source, ResolvedSource<?>>> getSources(
            MappingContext<T> mappingContext,
            Map<String, InputStream> namedInputStreams,
            V providedRecord,
            TypeRef<V> providedRecordTypeRef) {

        var logicalSourcesPerSource = mappingContext.getLogicalSourcesPerSource();

        if (providedRecord != null) {
            if (logicalSourcesPerSource.size() > 1) {
                throw new RmlMapperException(String.format(
                        "Multiple sources found when mapping provided record. This is not supported:%n%s",
                        exception(logicalSourcesPerSource.values().stream()
                                .flatMap(Set::stream)
                                .collect(toSet()))));
            }

            return Set.of(Pair.of(
                    logicalSourcesPerSource.keySet().iterator().next(),
                    ResolvedSource.of(providedRecord, providedRecordTypeRef)));
        }

        return logicalSourcesPerSource.entrySet().stream()
                .map(sourceEntry -> resolveSource(sourceEntry.getKey(), sourceEntry.getValue(), namedInputStreams))
                .collect(Collectors.toUnmodifiableSet());
    }

    private Pair<Source, ResolvedSource<?>> resolveSource(
            Source source, Set<LogicalSource> inCaseOfException, Map<String, InputStream> namedInputStreams) {
        if (source instanceof NameableStream stream) {
            String unresolvedName = stream.getStreamName();
            String name = StringUtils.isBlank(unresolvedName) ? DEFAULT_STREAM_NAME : unresolvedName;

            if (!namedInputStreams.containsKey(name)) {
                throw new RmlMapperException(String.format(
                        "Could not resolve input stream with name %s for logical source: %s",
                        name, exception(inCaseOfException.iterator().next())));
            }

            return Pair.of(source, ResolvedSource.of(Mono.just(namedInputStreams.get(name)), new TypeRef<>() {}));
        }

        var resolvedSource = sourceResolvers.stream()
                .filter(resolver -> resolver.supportsSource(source))
                .findFirst()
                .map(resolver -> resolver.apply(source)
                        .orElseThrow(() -> new RmlMapperException(String.format(
                                "Could not resolve source: %s",
                                exception(inCaseOfException.iterator().next())))))
                .orElseThrow(() -> new RmlMapperException(String.format(
                        "No source resolver found for source: %s",
                        exception(inCaseOfException.iterator().next()))));

        return Pair.of(source, resolvedSource);
    }

    @SuppressWarnings("unchecked")
    private Flux<MappingResult<T>> mapSource(
            Source source, MappingContext<T> mappingContext, ResolvedSource<?> resolvedSource) {
        return Flux.just(mappingPipeline.getSourceToLogicalSourceResolver().get(source))
                .flatMap(resolver -> ((LogicalSourceResolver<Object>) resolver)
                        .getLogicalSourceRecords(
                                mappingContext.logicalSourcesPerSource.get(source),
                                mappingPipeline.getExpressionsPerLogicalSource())
                        .apply(resolvedSource))
                .flatMap(logicalSourceRecord -> mapTriples(mappingContext, logicalSourceRecord));
    }

    private Flux<MappingResult<T>> mapTriples(
            MappingContext<T> mappingContext, LogicalSourceRecord<?> logicalSourceRecord) {
        return Flux.fromIterable(
                        mappingContext.getTriplesMappersForLogicalSource(logicalSourceRecord.getLogicalSource()))
                .flatMap(triplesMapper -> triplesMapper.map(logicalSourceRecord));
    }

    private Flux<MappingResult<T>> mapLogicalViews(
            Map<String, InputStream> namedInputStreams, Set<TriplesMap> triplesMapFilter) {
        var prepared = prepareLogicalViewPipeline(namedInputStreams, triplesMapFilter);
        if (prepared == null) {
            return Flux.empty();
        }

        Flux<MappingResult<T>> mapped = Flux.fromIterable(prepared.mappings()).flatMap(rm -> {
            var mapper = lvTriplesMappers.get(rm);
            var counters = PipelineCounters.create();

            var mappedView = evaluateWithObservation(rm, prepared, counters)
                    .limitRate(256)
                    .flatMap(mapper::map)
                    .doOnNext(result -> counters.statementCount.incrementAndGet());

            return withCompletionCallbacks(mappedView, rm, counters);
        });
        return withViewStrictModeCheck(mapped, prepared.mappings());
    }

    /**
     * Maps logical views to N-Triples/N-Quads bytes using the statement-less byte pipeline. Regular
     * triples are encoded directly to bytes without creating Statement objects. Mergeable results
     * (from {@code rml:gather} with collections) are collected across iterations and encoded to bytes
     * after merging.
     *
     * @param namedInputStreams named input streams for resolving sources
     * @param triplesMapFilter filter for specific TriplesMap instances; empty for all
     * @param encoderFactory supplies a fresh {@link NTriplesTermEncoder} per concurrent subscription;
     *     encoders (and their LRU term caches) are not thread-safe, so one is created per mapping
     *     rather than shared across the concurrent outer {@code flatMap}
     * @param includeGraph whether to include the graph field in encoded output (true for N-Quads,
     *     false for N-Triples)
     * @return a Flux of encoded byte arrays
     */
    protected Flux<byte[]> mapLogicalViewsToBytes(
            Map<String, InputStream> namedInputStreams,
            Set<TriplesMap> triplesMapFilter,
            Supplier<NTriplesTermEncoder> encoderFactory,
            boolean includeGraph) {
        var prepared = prepareLogicalViewPipeline(namedInputStreams, triplesMapFilter);
        if (prepared == null) {
            return Flux.empty();
        }

        Flux<byte[]> mappedBytes = Flux.fromIterable(prepared.mappings()).flatMap(rm -> {
            var mapper = lvTriplesMappers.get(rm);
            var counters = PipelineCounters.create();
            // One encoder per mapping: this outer flatMap runs mappings concurrently, and the
            // encoder's LRU term cache is not thread-safe (a shared instance would be mutated
            // from multiple threads and corrupt). Within a mapping, concatMap serializes access
            // to this instance, so no synchronization is needed.
            var encoder = encoderFactory.get();

            var perIterationBytes = evaluateWithObservation(rm, prepared, counters)
                    .concatMap(iteration -> {
                        var result = mapper.mapToBytes(iteration, encoder, includeGraph);
                        for (var mergeable : result.mergeables()) {
                            handleCompletable(mergeable);
                        }
                        return result.bytes();
                    });

            // Flush the final partial chunk once this mapping has finished appending; in line mode the
            // encoder drains after every line, so takeRemainder returns null here. Use
            // concatSequential (not Flux#concatWith) to avoid the FluxConcatArray demand-loss defect.
            // On error the remainder defer is never subscribed (concat only chains after completion),
            // so chunk mode drops the buffered tail (< chunkSize, always line-aligned) that line mode
            // would already have emitted. This is intentional: the mapping aborted and the consumer
            // sees onError, so the output is incomplete regardless — no partial line is ever written.
            Flux<byte[]> mapped = concatSequential(perIterationBytes, Flux.defer(() -> {
                        var remainder = encoder.takeRemainder();
                        return remainder != null ? Flux.just(remainder) : Flux.empty();
                    }))
                    // Report the statement count from the encoder's line counter rather than counting
                    // emitted arrays (a chunk carries many lines). Set on terminate so it is in place
                    // before withCompletionCallbacks fires onMappingComplete. On success this equals the
                    // emitted line count exactly; on error it reflects lines generated (encoded), which
                    // may exceed those flushed — statementsGenerated counts generation, not output.
                    .doOnTerminate(() -> counters.statementCount.set(encoder.lineCount()));

            return withCompletionCallbacks(mapped, rm, counters);
        });

        var bytes = concatSequential(
                withViewStrictModeCheck(mappedBytes, prepared.mappings()),
                encodeMergeables(encoderFactory, includeGraph));
        return assembleBytes(bytes);
    }

    /**
     * Hook for the byte-streaming output pipeline, mirroring {@link #assembleOutput}. The default
     * implementation returns the flux unchanged; subclasses override to apply statement-level
     * transformations such as byte-level deduplication for {@code --dedup full}.
     */
    protected Flux<byte[]> assembleBytes(Flux<byte[]> bytes) {
        return bytes;
    }

    /**
     * Prepares the shared pipeline components for logical view mapping: filters the resolved
     * mappings, pre-collects LogicalSource information across all views, and creates a source record
     * cache. Returns {@code null} when no mappable views exist (caller should return
     * {@code Flux.empty()}).
     */
    private PreparedPipeline prepareLogicalViewPipeline(
            Map<String, InputStream> namedInputStreams, Set<TriplesMap> triplesMapFilter) {
        if (logicalViewEvaluator == null || lvTriplesMappers.isEmpty()) {
            return null;
        }

        var filteredMappings = resolvedMappings.stream()
                .filter(rm -> triplesMapFilter.isEmpty() || triplesMapFilter.contains(rm.getOriginalTriplesMap()))
                .filter(lvTriplesMappers::containsKey)
                .toList();

        if (filteredMappings.isEmpty()) {
            return null;
        }

        // Pre-collect LogicalSource information across all views (including join parents
        // recursively). This allows the resolver to be called once per Source with the
        // full set of LogicalSources, and the resulting records are cached and filtered
        // per view.
        var logicalSourcesPerSource = new LinkedHashMap<Source, Set<LogicalSource>>();
        var expressionsPerLogicalSource = new LinkedHashMap<LogicalSource, Set<String>>();
        var allViews = filteredMappings.stream()
                .map(ResolvedMapping::getEffectiveView)
                .collect(Collectors.toCollection(LinkedHashSet::new));
        SourceRecordCache.collectLogicalSourceInfo(allViews, logicalSourcesPerSource, expressionsPerLogicalSource);

        // Use noop cache for a single view without joins to preserve lazy streaming.
        // Otherwise, use a real cache to avoid re-parsing shared sources.
        // A mapping without a source reads no records, so it does not count.
        var sourcedMappings = filteredMappings.stream()
                .filter(rm -> rm.getEffectiveView().getViewOn() != null)
                .count();
        var needsCaching =
                sourcedMappings > 1 || filteredMappings.stream().anyMatch(rm -> hasJoins(rm.getEffectiveView()));
        var recordCache = needsCaching ? SourceRecordCache.create() : SourceRecordCache.noop();

        // Resolve sources eagerly — each Source is resolved once and shared via the cache.
        var resolvedSourceCache = new HashMap<Source, ResolvedSource<?>>();
        Function<Source, ResolvedSource<?>> cachingSourceResolver =
                source -> resolvedSourceCache.computeIfAbsent(source, s -> resolveSourceForView(s, namedInputStreams));

        return new PreparedPipeline(
                filteredMappings,
                cachingSourceResolver,
                recordCache,
                logicalSourcesPerSource,
                expressionsPerLogicalSource);
    }

    private record PreparedPipeline(
            List<ResolvedMapping> mappings,
            Function<Source, ResolvedSource<?>> sourceResolver,
            SourceRecordCache recordCache,
            Map<Source, Set<LogicalSource>> logicalSourcesPerSource,
            Map<LogicalSource, Set<String>> expressionsPerLogicalSource) {}

    /**
     * Encodes merged mergeable results to bytes. Called after all iterations have been processed
     * to handle cross-iteration collection merging (rml:gather).
     *
     * @param encoderFactory supplies a fresh {@link NTriplesTermEncoder} per merged group; this
     *     flatMap also runs groups concurrently, so each group must own its (non-thread-safe) encoder
     * @param includeGraph whether to include the graph field in encoded output (true for N-Quads,
     *     false for N-Triples)
     */
    private Flux<byte[]> encodeMergeables(Supplier<NTriplesTermEncoder> encoderFactory, boolean includeGraph) {
        return Flux.fromIterable(mergeables.values())
                .flatMap(values -> values.stream()
                        .reduce(MergeableMappingResult::merge)
                        .map(merged -> {
                            // Allocate the encoder only for a non-empty merged group; an empty gather group
                            // reduces to an empty Optional and must not allocate a throwaway encoder.
                            var encoder = encoderFactory.get();
                            return Flux.from(merged.getResults()).map(result -> {
                                var stmt = (org.eclipse.rdf4j.model.Statement) result;
                                if (includeGraph) {
                                    return encoder.encodeNQuad(
                                            stmt.getSubject(),
                                            stmt.getPredicate(),
                                            stmt.getObject(),
                                            stmt.getContext());
                                }
                                return encoder.encodeNTriple(stmt.getSubject(), stmt.getPredicate(), stmt.getObject());
                            });
                        })
                        .orElse(Flux.empty()));
    }

    private ResolvedSource<?> resolveSourceForView(Source source, Map<String, InputStream> namedInputStreams) {
        if (source instanceof NameableStream stream) {
            var name = StringUtils.isBlank(stream.getStreamName()) ? DEFAULT_STREAM_NAME : stream.getStreamName();
            if (namedInputStreams != null && namedInputStreams.containsKey(name)) {
                return ResolvedSource.of(Mono.just(namedInputStreams.get(name)), new TypeRef<>() {});
            }
            throw new RmlMapperException(
                    "Could not resolve input stream with name %s for logical view source".formatted(name));
        }

        return sourceResolvers.stream()
                .filter(resolver -> resolver.supportsSource(source))
                .findFirst()
                .flatMap(resolver -> resolver.apply(source))
                .orElseThrow(() -> new RmlMapperException("No source resolver found for logical view source"));
    }

    private static boolean hasJoins(LogicalView view) {
        return (view.getLeftJoins() != null && !view.getLeftJoins().isEmpty())
                || (view.getInnerJoins() != null && !view.getInnerJoins().isEmpty());
    }

    /** Runs strict-mode expression checks on the TriplesMappers of the {@code mapRecord()} path. */
    private Flux<MappingResult<T>> checkStrictModeExpressions(MappingContext<T> mappingContext) {
        Flux<TriplesMapper<T>> mappers = Flux.fromIterable(
                        mappingContext.getTriplesMapperPerLogicalSource().values())
                .flatMapIterable(triplesMappers -> triplesMappers);
        return mappers.concatMap(
                triplesMapper -> triplesMapper.checkStrictModeExpressions().then(Mono.empty()));
    }

    /**
     * Runs the strict-mode check on this run's LV mappers once {@code mapped} completes. Their state is
     * reset when the run is subscribed, so an earlier run on the same mapper does not count.
     */
    private <R> Flux<R> withViewStrictModeCheck(Flux<R> mapped, List<ResolvedMapping> mappings) {
        var mappers = mappings.stream().map(lvTriplesMappers::get).toList();
        var check = Flux.defer(() -> Flux.fromIterable(mappers)
                .concatMap(mapper -> mapper.checkStrictModeExpressions().then(Mono.<R>empty())));
        return Flux.defer(() -> {
            mappers.forEach(TriplesMapper::resetStrictModeState);
            return concatSequential(mapped, check);
        });
    }

    private Flux<MappingResult<T>> mergeMergeables() {
        return Flux.fromIterable(mergeables.values())
                .flatMap(values -> values.stream()
                        .reduce(MergeableMappingResult::merge)
                        .map(this::wrapMergedForObserver)
                        .map(Flux::just)
                        .orElse(Flux.empty()));
    }

    /**
     * Hook for observer instrumentation of merged mergeable results. Called once per merge key
     * after {@link MergeableMappingResult#merge} has been reduced over all captured pieces. The
     * default implementation returns the merged result unchanged; subclasses that produce
     * {@link org.eclipse.rdf4j.model.Statement} output override this to wrap the result with an
     * observer-firing decorator.
     *
     * <p>Per-iteration mergeable results are intentionally left unwrapped at their production site
     * (see {@code RdfTriplesMapper.instrumentWithObserver}) so that
     * {@link #handleCompletable}'s {@code instanceof MergeableMappingResult} check still queues
     * them for merging. Wrapping happens here, on the merged tail, where the
     * {@code instanceof} check has already done its job.
     *
     * @param merged the merged {@link MappingResult} (always a {@link MergeableMappingResult} by
     *     construction); downstream callers only consume {@link MappingResult#getResults()} so any
     *     wrapper is safe to return
     * @return the merged result, possibly wrapped for observer instrumentation
     */
    protected MappingResult<T> wrapMergedForObserver(MappingResult<T> merged) {
        return merged;
    }

    /**
     * Holds per-mapping pipeline counters for observer callbacks. Created once per mapping
     * evaluation and shared between the view evaluation and statement generation phases.
     */
    private record PipelineCounters(
            AtomicLong iterationCount, AtomicLong statementCount, AtomicLong errorCount, AtomicLong startNanos) {

        static PipelineCounters create() {
            return new PipelineCounters(new AtomicLong(0), new AtomicLong(0), new AtomicLong(0), new AtomicLong(0));
        }
    }

    /**
     * Evaluates a logical view with observer instrumentation: fires onViewEvaluationStart on
     * subscribe, onViewIteration per iteration, and onViewEvaluationComplete when the evaluate flux
     * completes.
     */
    private Flux<ViewIteration> evaluateWithObservation(
            ResolvedMapping rm, PreparedPipeline prepared, PipelineCounters counters) {
        // A view without a source belongs to a triples map without a logical source. No evaluator
        // can match it, and it has exactly one iteration.
        var iterations = rm.getEffectiveView().getViewOn() == null
                ? Flux.just(ViewIteration.of(0, Map.of(), Map.of(), Map.of()))
                : logicalViewEvaluator.evaluate(
                        rm.getEffectiveView(),
                        prepared.sourceResolver(),
                        rm.getEvaluationContext(),
                        prepared.recordCache(),
                        prepared.logicalSourcesPerSource(),
                        prepared.expressionsPerLogicalSource());

        return iterations
                .doOnSubscribe(sub -> {
                    counters.startNanos.set(System.nanoTime());
                    observer.onViewEvaluationStart(rm, logicalViewEvaluator);
                })
                .doOnNext(iteration -> {
                    counters.iterationCount.incrementAndGet();
                    observer.onViewIteration(rm, iteration);
                })
                .doOnComplete(() -> observer.onViewEvaluationComplete(
                        rm,
                        counters.iterationCount.get(),
                        Duration.ofNanos(System.nanoTime() - counters.startNanos.get())));
    }

    /**
     * Wires completion and error callbacks onto a downstream flux, firing onMappingComplete with
     * accumulated pipeline counters.
     */
    private <R> Flux<R> withCompletionCallbacks(Flux<R> downstream, ResolvedMapping rm, PipelineCounters counters) {
        return downstream
                .doOnError(ex -> counters.errorCount.incrementAndGet())
                .doOnComplete(() -> fireMappingComplete(rm, counters, CompletionReason.END_OF_SOURCE))
                .doOnError(ex -> fireMappingComplete(rm, counters, CompletionReason.ERROR));
    }

    private void fireMappingComplete(ResolvedMapping rm, PipelineCounters counters, CompletionReason reason) {
        var duration = Duration.ofNanos(System.nanoTime() - counters.startNanos.get());
        // iterationsDeduplicated is 0: deduplication happens inside the evaluator (DISTINCT in SQL)
        // before iterations reach the mapper, so it is not observable at this level.
        var executionResult = new MappingExecutionResult(
                counters.statementCount.get(),
                counters.iterationCount.get(),
                0L,
                counters.errorCount.get(),
                duration,
                reason);
        observer.onMappingComplete(rm, executionResult);
    }

    @AllArgsConstructor(access = AccessLevel.PRIVATE)
    @Getter
    static class MappingContext<T> {
        private Set<TriplesMap> triplesMapFilter;

        private Map<LogicalSource, Set<TriplesMapper<T>>> triplesMapperPerLogicalSource;

        private Map<Source, Set<LogicalSource>> logicalSourcesPerSource;

        public Set<TriplesMapper<T>> getTriplesMappersForLogicalSource(LogicalSource logicalSource) {
            return triplesMapperPerLogicalSource.get(logicalSource);
        }

        static <T> MappingContext.Builder<T> builder() {
            return new MappingContext.Builder<>();
        }

        @NoArgsConstructor(access = AccessLevel.PRIVATE)
        static class Builder<U> {
            private Set<TriplesMap> triplesMapFilter;

            private MappingPipeline<U> mappingPipeline;

            public MappingContext.Builder<U> triplesMapFilter(Set<TriplesMap> triplesMapFilter) {
                this.triplesMapFilter = triplesMapFilter;
                return this;
            }

            public MappingContext.Builder<U> mappingPipeline(MappingPipeline<U> mappingPipeline) {
                this.mappingPipeline = mappingPipeline;
                return this;
            }

            public MappingContext<U> build() {
                if (mappingPipeline == null) {
                    throw new RmlMapperException("Required mapping pipeline not provided.");
                }

                var triplesMappers = mappingPipeline.getTriplesMappers();

                var actionableTriplesMaps = Mappings.filterMappable(triplesMappers.stream()
                        .map(TriplesMapper::getTriplesMap)
                        .filter(triplesMap -> triplesMapFilter.isEmpty() || triplesMapFilter.contains(triplesMap))
                        .collect(toSet()));

                var filteredTriplesMappersPerLogicalSource = triplesMappers.stream()
                        .filter(triplesMapper -> actionableTriplesMaps.contains(triplesMapper.getTriplesMap()))
                        .collect(groupingBy(TriplesMapper::getLogicalSource, toSet()));

                var filteredLogicalSourcesPerSource = filteredTriplesMappersPerLogicalSource.keySet().stream()
                        .collect(groupingBy(LogicalSource::getSource, toSet()));

                return new MappingContext<>(
                        actionableTriplesMaps, filteredTriplesMappersPerLogicalSource, filteredLogicalSourcesPerSource);
            }
        }
    }
}
