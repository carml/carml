package io.carml.engine.rdf;

import static io.carml.engine.rdf.util.CollectionResults.appendScopedCollectionResults;
import static io.carml.engine.rdf.util.MappedStatements.cartesianProductBytesFlux;
import static io.carml.engine.rdf.util.MappedStatements.cartesianProductMappedStatementsFlux;
import static io.carml.util.LogUtil.exception;
import static io.carml.util.LogUtil.log;

import io.carml.engine.MappedValue;
import io.carml.engine.MappingResult;
import io.carml.engine.TermGenerator;
import io.carml.engine.TriplesMapperException;
import io.carml.logicalsourceresolver.DatatypeMapper;
import io.carml.logicalsourceresolver.ExpressionEvaluation;
import io.carml.model.SubjectMap;
import io.carml.model.TriplesMap;
import io.carml.output.NTriplesTermEncoder;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;
import lombok.AccessLevel;
import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.NonNull;
import lombok.extern.slf4j.Slf4j;
import org.eclipse.rdf4j.model.IRI;
import org.eclipse.rdf4j.model.Resource;
import org.eclipse.rdf4j.model.Statement;
import org.eclipse.rdf4j.model.Value;
import org.eclipse.rdf4j.model.ValueFactory;
import org.eclipse.rdf4j.model.vocabulary.RDF;
import reactor.core.publisher.Flux;

@Slf4j
@AllArgsConstructor(access = AccessLevel.PRIVATE)
public class RdfSubjectMapper {

    /** Every type statement's predicate is {@code rdf:type}, so the singleton set is shared. */
    private static final Set<MappedValue<IRI>> RDF_TYPE_PREDICATE = Set.of(RdfMappedValue.of(RDF.TYPE));

    @NonNull
    private final TermGenerator<Resource> subjectGenerator;

    private final Set<TermGenerator<Resource>> graphGenerators;

    /**
     * The classes this subject map declares, as a list because the cartesian-product factories take
     * their objects as one. Stored only in this form: holding the source {@code Set} alongside it
     * would be two representations of one fact, kept in step by hand across the factory methods.
     */
    private final List<MappedValue<? extends Value>> classList;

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
                List.copyOf(classes),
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
                List.of(),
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
                    case 1 -> Set.of(subjectValues.getFirst());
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
        if (classList.isEmpty()) {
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
        return !classList.isEmpty();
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

        return cartesianProductMappedStatementsFlux(
                subjects,
                RDF_TYPE_PREDICATE,
                classList,
                graphs,
                RdfTriplesMapper.defaultGraphModifier,
                valueFactory,
                RdfTriplesMapper.logAddStatements);
    }

    /**
     * Appends rdf:type statements directly to the encoder buffer, bypassing Statement creation, and
     * emits whatever chunks the encoder makes ready. Empty if this subject map declares no classes.
     *
     * <p>Appends happen on subscription, so callers sharing one encoder buffer must subscribe in
     * emission order to preserve byte-identity.
     *
     * @param subjects the evaluated subject terms
     * @param graphs the evaluated graph terms
     * @param encoder the encoder to append to
     * @param includeGraph whether to include the graph field in encoded output
     * @return a lazy flux of encoded byte arrays (lines in line mode, chunks in chunk mode)
     */
    Flux<byte[]> typeStatementChunksFlux(
            Set<MappedValue<Resource>> subjects,
            Set<MappedValue<Resource>> graphs,
            NTriplesTermEncoder encoder,
            boolean includeGraph) {
        if (classList.isEmpty() || subjects.isEmpty()) {
            return Flux.empty();
        }

        return cartesianProductBytesFlux(
                subjects,
                RDF_TYPE_PREDICATE,
                classList,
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
