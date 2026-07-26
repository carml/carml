package io.carml.engine.rdf;

import io.carml.engine.MappedValue;
import io.carml.engine.MappingResult;
import io.carml.engine.TermGenerator;
import io.carml.engine.TriplesMapperException;
import io.carml.logicalsourceresolver.DatatypeMapper;
import io.carml.logicalsourceresolver.ExpressionEvaluation;
import io.carml.model.SubjectMap;
import io.carml.model.TriplesMap;
import io.carml.output.NTriplesTermEncoder;
import lombok.AccessLevel;
import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.NonNull;
import lombok.extern.slf4j.Slf4j;
import org.eclipse.rdf4j.model.Resource;
import org.eclipse.rdf4j.model.Statement;
import org.eclipse.rdf4j.model.Value;
import org.eclipse.rdf4j.model.ValueFactory;
import org.eclipse.rdf4j.model.vocabulary.RDF;
import reactor.core.publisher.Flux;

import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static io.carml.engine.rdf.util.CollectionResults.appendScopedCollectionResults;
import static io.carml.engine.rdf.util.MappedStatements.streamCartesianProductBytes;
import static io.carml.engine.rdf.util.MappedStatements.streamCartesianProductMappedStatements;
import static io.carml.util.LogUtil.exception;
import static io.carml.util.LogUtil.log;

@Slf4j
@AllArgsConstructor(access = AccessLevel.PRIVATE)
public class RdfSubjectMapper {

    @NonNull
    private final TermGenerator<Resource> subjectGenerator;

    private final Set<TermGenerator<Resource>> graphGenerators;

    private final Set<MappedValue<? extends Value>> classes;

    @NonNull
    private final ValueFactory valueFactory;

    public static RdfSubjectMapper of(
            @NonNull SubjectMap subjectMap, @NonNull TriplesMap triplesMap, @NonNull RdfMapperConfig rdfMapperConfig) {
        if (LOG.isDebugEnabled()) {
            LOG.debug("Creating mapper for SubjectMap {}", log(triplesMap, subjectMap));
        }

        RdfTermGeneratorFactory rdfTermGeneratorFactory =
                (RdfTermGeneratorFactory) rdfMapperConfig.getTermGeneratorFactory();

        TermGenerator<Resource> subjectGenerator;
        try {
            subjectGenerator = rdfTermGeneratorFactory.getSubjectGenerator(subjectMap);
        } catch (RuntimeException ex) {
            throw new TriplesMapperException(
                    String.format(
                            "Exception occurred while creating subject generator for %s",
                            exception(triplesMap, subjectMap)),
                    ex);
        }

        Set<MappedValue<? extends Value>> classes = subjectMap //
                .getClasses()
                .stream()
                .map(RdfMappedValue::of)
                .collect(Collectors.toUnmodifiableSet());

        return new RdfSubjectMapper(
                subjectGenerator,
                RdfTriplesMapper.createGraphGenerators(subjectMap.getGraphMaps(), rdfTermGeneratorFactory),
                classes,
                rdfMapperConfig.getValueFactorySupplier().get());
    }

    /**
     * Creates a subject mapper that does not emit rdf:type class triples. Used for decomposition
     * groups that are not the narrowest determinant, to avoid duplicate class triples.
     *
     * @param subjectMap the subject map definition
     * @param triplesMap the parent TriplesMap
     * @param rdfMapperConfig the mapper configuration
     * @return a subject mapper with an empty class set
     */
    public static RdfSubjectMapper ofWithoutClasses(
            @NonNull SubjectMap subjectMap, @NonNull TriplesMap triplesMap, @NonNull RdfMapperConfig rdfMapperConfig) {
        if (LOG.isDebugEnabled()) {
            LOG.debug("Creating class-less mapper for SubjectMap {}", log(triplesMap, subjectMap));
        }

        RdfTermGeneratorFactory rdfTermGeneratorFactory =
                (RdfTermGeneratorFactory) rdfMapperConfig.getTermGeneratorFactory();

        TermGenerator<Resource> subjectGenerator;
        try {
            subjectGenerator = rdfTermGeneratorFactory.getSubjectGenerator(subjectMap);
        } catch (RuntimeException ex) {
            throw new TriplesMapperException(
                    "Exception occurred while creating subject generator for %s"
                            .formatted(exception(triplesMap, subjectMap)),
                    ex);
        }

        return new RdfSubjectMapper(
                subjectGenerator,
                RdfTriplesMapper.createGraphGenerators(subjectMap.getGraphMaps(), rdfTermGeneratorFactory),
                Set.of(),
                rdfMapperConfig.getValueFactorySupplier().get());
    }

    /**
     * Evaluates this subject map's per-iteration terms — the subjects and the graphs the predicate
     * object mappers generate statements in — without building any flux. The byte path needs only
     * the terms; the statement path adds the type-statement and collection-result fluxes on top in
     * {@link #map}.
     *
     * <p>Visibility: package-private, for {@link RdfTriplesMapper} and white-box unit tests. Not
     * part of the public engine API.
     *
     * @param expressionEvaluation the expression evaluation for the current iteration
     * @param datatypeMapper the datatype mapper for the current iteration
     * @return the evaluated subjects and graphs
     */
    SubjectTerms evaluateTerms(ExpressionEvaluation expressionEvaluation, DatatypeMapper datatypeMapper) {
        // graphs to be used when generating statements in predicate object mapper
        Set<MappedValue<Resource>> graphs = graphGenerators.isEmpty()
                ? Set.of()
                : graphGenerators.stream()
                        .flatMap(graph -> graph.apply(expressionEvaluation, datatypeMapper).stream())
                        .collect(Collectors.toUnmodifiableSet());

        var subjectValues = subjectGenerator.apply(expressionEvaluation, datatypeMapper);
        Set<MappedValue<Resource>> subjects =
                switch (subjectValues.size()) {
                    case 0 -> Set.of();
                    // The dominant case: one subject per iteration, wrapped without the
                    // intermediate array Set.copyOf builds.
                    case 1 -> Set.of(subjectValues.get(0));
                    default -> Set.copyOf(subjectValues);
                };

        if (LOG.isTraceEnabled()) {
            LOG.trace(
                    "Determined subjects: {}",
                    subjects.stream().map(MappedValue::getValue).toList());
        }

        return new SubjectTerms(subjects, graphs);
    }

    public Result map(ExpressionEvaluation expressionEvaluation, DatatypeMapper datatypeMapper) {
        var terms = evaluateTerms(expressionEvaluation, datatypeMapper);
        var subjects = terms.subjects();
        var graphs = terms.graphs();

        if (subjects.isEmpty()) {
            return resultOf(subjects, Set.of(), Flux.empty());
        }

        // Scanned with a plain loop rather than a stream pipeline: this runs per iteration and
        // usually finds nothing, so the stream (and the merge source it fed) produced nothing.
        var collectionResults = appendScopedCollectionResults(null, subjects, graphs);
        // Scanning the graph terms themselves is unreachable by construction — GraphMap extends
        // TermMap, not GatherMap, so RdfTermGeneratorFactory.createTermGenerator never routes a
        // graph map to RdfListOrContainerGenerator. Kept as scoped defence-in-depth: it costs one
        // pass over a set that is empty in the common case, and degrades gracefully if GraphMap
        // ever gains gather support. The byte path omits it deliberately, for the same reason.
        collectionResults = appendScopedCollectionResults(collectionResults, graphs, graphs);

        Flux<MappingResult<Statement>> results;
        if (classes.isEmpty()) {
            results = collectionResults == null ? Flux.empty() : Flux.fromIterable(collectionResults);
        } else if (collectionResults == null) {
            results = mapTypeStatements(subjects, graphs);
        } else {
            results = Flux.merge(mapTypeStatements(subjects, graphs), Flux.fromIterable(collectionResults));
        }

        return resultOf(subjects, graphs, results);
    }

    /**
     * Whether this subject map declares any classes, and therefore emits rdf:type statements.
     *
     * @return {@code true} if at least one class is declared
     */
    boolean hasClasses() {
        return !classes.isEmpty();
    }

    /**
     * The per-iteration terms of one subject map: the generated subjects and the graphs they are
     * generated in.
     *
     * @param subjects the generated subject terms
     * @param graphs the generated graph terms
     */
    record SubjectTerms(Set<MappedValue<Resource>> subjects, Set<MappedValue<Resource>> graphs) {}

    private Flux<MappingResult<Statement>> mapTypeStatements(
            Set<MappedValue<Resource>> subjects, Set<MappedValue<Resource>> graphs) {
        if (LOG.isTraceEnabled()) {
            LOG.trace(
                    "Generating triples for subjects: {}",
                    subjects.stream().map(MappedValue::getValue).toList());
        }

        Stream<MappingResult<Statement>> typeStatementStream = streamCartesianProductMappedStatements(
                subjects,
                Set.of(RdfMappedValue.of(RDF.TYPE)),
                List.copyOf(classes),
                graphs,
                RdfTriplesMapper.defaultGraphModifier,
                valueFactory,
                RdfTriplesMapper.logAddStatements);

        return Flux.fromStream(typeStatementStream);
    }

    /**
     * Appends rdf:type statements directly to the encoder buffer, bypassing Statement object
     * creation, and streams whatever chunks the encoder makes ready (one line per type statement in
     * line mode). Returns an empty stream if no classes are defined on this subject map.
     *
     * <p>The stream is lazy — appends happen as it is consumed. Callers sharing one encoder buffer
     * across several byte sources must subscribe in emission order to preserve byte-identity, so
     * this must not be eagerly collected ahead of the collection/POM byte sources.
     *
     * @param subjects the evaluated subject terms
     * @param graphs the evaluated graph terms
     * @param encoder the encoder to append to
     * @param includeGraph whether to include the graph field in encoded output
     * @return a lazy stream of encoded byte arrays (lines in line mode, chunks in chunk mode)
     */
    Stream<byte[]> streamTypeStatementChunks(
            Set<MappedValue<Resource>> subjects,
            Set<MappedValue<Resource>> graphs,
            NTriplesTermEncoder encoder,
            boolean includeGraph) {
        if (classes.isEmpty() || subjects.isEmpty()) {
            return Stream.empty();
        }

        return streamCartesianProductBytes(
                subjects,
                Set.of(RdfMappedValue.of(RDF.TYPE)),
                List.copyOf(classes),
                graphs,
                RdfTriplesMapper.defaultGraphModifier,
                encoder,
                includeGraph);
    }

    private static Result resultOf(
            Set<MappedValue<Resource>> subjects,
            Set<MappedValue<Resource>> graphs,
            Flux<MappingResult<Statement>> typeStatements) {
        return new Result(subjects, graphs, typeStatements);
    }

    @Getter
    @AllArgsConstructor(access = AccessLevel.PRIVATE)
    public static class Result {
        private Set<MappedValue<Resource>> subjects;

        private Set<MappedValue<Resource>> graphs;

        private Flux<MappingResult<Statement>> typeStatements;
    }
}
