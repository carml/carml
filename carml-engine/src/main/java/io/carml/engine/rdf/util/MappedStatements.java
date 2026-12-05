package io.carml.engine.rdf.util;

import static org.eclipse.rdf4j.model.util.Values.getValueFactory;

import io.carml.engine.MappedValue;
import io.carml.engine.MappingResult;
import io.carml.engine.rdf.MappedStatement;
import io.carml.model.LogicalTarget;
import io.carml.output.NTriplesTermEncoder;
import io.carml.util.ModelsException;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.function.Consumer;
import java.util.function.UnaryOperator;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import lombok.NonNull;
import lombok.experimental.UtilityClass;
import org.eclipse.rdf4j.model.IRI;
import org.eclipse.rdf4j.model.Resource;
import org.eclipse.rdf4j.model.Statement;
import org.eclipse.rdf4j.model.Value;
import org.eclipse.rdf4j.model.ValueFactory;
import reactor.core.publisher.Flux;

@UtilityClass
public class MappedStatements {

    /**
     * Wraps {@link #streamCartesianProductMappedStatements} in a {@link Flux}, bypassing the stream
     * pipeline when the product is a single statement.
     *
     * <p>The statement, and any {@code statementConsumers} side effect, is produced on subscription.
     * Empty subjects, predicates or objects take the general path and surface its
     * {@link ModelsException} as an {@code onError}.
     *
     * @return a {@link Flux} of the product's mapped statements
     */
    @SafeVarargs
    public static Flux<MappingResult<Statement>> cartesianProductMappedStatementsFlux(
            Set<MappedValue<Resource>> mappedSubjects,
            Set<MappedValue<IRI>> mappedPredicates,
            List<MappedValue<? extends Value>> mappedObjects,
            Set<MappedValue<Resource>> mappedGraphs,
            UnaryOperator<Resource> graphModifier,
            ValueFactory valueFactory,
            Consumer<Statement>... statementConsumers) {
        // Mirrors the stream variant's branch: with no graphs the product yields one statement per
        // (subject, predicate, object), with a null graph.
        var graphsMultiply = !mappedGraphs.isEmpty();

        if (isSingleCombination(mappedSubjects, mappedPredicates, mappedObjects, mappedGraphs, graphsMultiply)) {
            var subject = only(mappedSubjects);
            var predicate = only(mappedPredicates);
            var object = mappedObjects.getFirst();
            var graph = graphsMultiply ? only(mappedGraphs) : null;

            return Flux.defer(() -> Flux.just(createMappedStatement(
                    subject, predicate, object, graph, graphModifier, valueFactory, statementConsumers)));
        }

        return Flux.fromStream(() -> streamCartesianProductMappedStatements(
                mappedSubjects,
                mappedPredicates,
                mappedObjects,
                mappedGraphs,
                graphModifier,
                valueFactory,
                statementConsumers));
    }

    /**
     * Wraps {@link #streamCartesianProductBytes} in a {@link Flux}, bypassing the stream pipeline
     * when the product is a single line.
     *
     * <p>The append happens on subscription, not at assembly. That is load-bearing: one encoder
     * buffer is shared by every byte source of a mapping, so an eager append would interleave this
     * line ahead of sources concatenated before it and break byte-identity.
     *
     * @return a {@link Flux} of encoded byte arrays (lines in line mode, chunks in chunk mode),
     *     empty for an append that leaves the chunk unfilled
     */
    public static Flux<byte[]> cartesianProductBytesFlux(
            Set<MappedValue<Resource>> mappedSubjects,
            Set<MappedValue<IRI>> mappedPredicates,
            List<MappedValue<? extends Value>> mappedObjects,
            Set<MappedValue<Resource>> mappedGraphs,
            UnaryOperator<Resource> graphModifier,
            NTriplesTermEncoder encoder,
            boolean includeGraph) {
        // N-Triples output ignores graphs altogether, so they do not multiply the product there.
        var emitsGraphField = includeGraph && !mappedGraphs.isEmpty();

        if (isSingleCombination(mappedSubjects, mappedPredicates, mappedObjects, mappedGraphs, emitsGraphField)) {
            var subject = only(mappedSubjects).getValue();
            var predicate = only(mappedPredicates).getValue();
            var object = mappedObjects.getFirst().getValue();
            // Branch on the flag, not on the term being null: which encoder method the stream
            // variant calls depends only on whether graphs are a dimension.
            var graph = emitsGraphField ? only(mappedGraphs).getValue() : null;

            return Flux.defer(() -> {
                if (emitsGraphField) {
                    encoder.appendNQuad(subject, predicate, object, graphModifier.apply(graph));
                } else {
                    encoder.appendNTriple(subject, predicate, object);
                }

                var chunk = encoder.takeChunkIfFull();
                return chunk == null ? Flux.empty() : Flux.just(chunk);
            });
        }

        return Flux.fromStream(() -> streamCartesianProductBytes(
                mappedSubjects, mappedPredicates, mappedObjects, mappedGraphs, graphModifier, encoder, includeGraph));
    }

    /**
     * Whether the product is a single combination. {@code graphsMultiply} says whether graphs are a
     * dimension of the product at all — they are not for N-Triples output.
     */
    private static boolean isSingleCombination(
            Set<?> mappedSubjects,
            Set<?> mappedPredicates,
            List<?> mappedObjects,
            Set<?> mappedGraphs,
            boolean graphsMultiply) {
        return mappedSubjects.size() == 1
                && mappedPredicates.size() == 1
                && mappedObjects.size() == 1
                && (!graphsMultiply || mappedGraphs.size() == 1);
    }

    private static <T> T only(Set<T> values) {
        return values.iterator().next();
    }

    private static void requireNonEmptyTerms(
            Set<?> mappedSubjects, Set<?> mappedPredicates, List<?> mappedObjects, String product) {
        if (mappedSubjects.isEmpty() || mappedPredicates.isEmpty() || mappedObjects.isEmpty()) {
            throw new ModelsException(
                    "Could not create cartesian product %s because at least one of subjects, predicates or objects was empty."
                            .formatted(product));
        }
    }

    /** Produces the cartesian product of subjects x predicates x objects x graphs. */
    public static Stream<MappingResult<Statement>> streamCartesianProductMappedStatements(
            Set<MappedValue<Resource>> mappedSubjects,
            Set<MappedValue<IRI>> mappedPredicates,
            List<MappedValue<? extends Value>> mappedObjects,
            Set<MappedValue<Resource>> mappedGraphs) {
        return streamCartesianProductMappedStatements(
                mappedSubjects, mappedPredicates, mappedObjects, mappedGraphs, graph -> graph, getValueFactory());
    }

    @SafeVarargs
    public static Stream<MappingResult<Statement>> streamCartesianProductMappedStatements(
            Set<MappedValue<Resource>> mappedSubjects,
            Set<MappedValue<IRI>> mappedPredicates,
            List<MappedValue<? extends Value>> mappedObjects,
            Set<MappedValue<Resource>> mappedGraphs,
            UnaryOperator<Resource> graphModifier,
            ValueFactory valueFactory,
            Consumer<Statement>... statementConsumers) {
        requireNonEmptyTerms(mappedSubjects, mappedPredicates, mappedObjects, "statements");

        if (mappedGraphs.isEmpty()) {
            return mappedSubjects.stream()
                    .flatMap(subject -> mappedPredicates.stream()
                            .flatMap(predicate -> mappedObjects.stream()
                                    .map(object -> createMappedStatement(
                                            subject,
                                            predicate,
                                            object,
                                            null,
                                            graphModifier,
                                            valueFactory,
                                            statementConsumers))));
        } else {
            return mappedSubjects.stream()
                    .flatMap(subject -> mappedPredicates.stream()
                            .flatMap(predicate -> mappedObjects.stream()
                                    .flatMap(object -> mappedGraphs.stream()
                                            .map(graph -> createMappedStatement(
                                                    subject,
                                                    predicate,
                                                    object,
                                                    graph,
                                                    graphModifier,
                                                    valueFactory,
                                                    statementConsumers)))));
        }
    }

    /**
     * Produces the cartesian product of subjects x predicates x objects x graphs and appends each
     * combination directly to the encoder's internal buffer, bypassing {@link Statement} creation.
     *
     * <p>The stream emits one {@code byte[]} per element the encoder makes ready: in line mode
     * ({@code chunkSizeBytes == 0}) that is one array per triple/quad line, in chunk mode it is one
     * array per filled chunk (with intervening appends yielding {@code null}, which this method
     * filters out). The stream is lazy — appends happen as it is consumed, in cartesian-product
     * order — so callers that share one encoder buffer across several sources must subscribe to
     * these streams in emission order to preserve byte-identity.
     *
     * @param mappedSubjects the subject terms
     * @param mappedPredicates the predicate terms
     * @param mappedObjects the object terms
     * @param mappedGraphs the graph terms (empty for N-Triples / default graph)
     * @param graphModifier modifier applied to each graph resource (e.g. defaultGraph filter)
     * @param encoder the encoder to append to
     * @param includeGraph whether to include the graph field in encoded output (true for N-Quads,
     *     false for N-Triples)
     * @return a stream of encoded byte arrays (lines in line mode, chunks in chunk mode)
     */
    public static Stream<byte[]> streamCartesianProductBytes(
            Set<MappedValue<Resource>> mappedSubjects,
            Set<MappedValue<IRI>> mappedPredicates,
            List<MappedValue<? extends Value>> mappedObjects,
            Set<MappedValue<Resource>> mappedGraphs,
            UnaryOperator<Resource> graphModifier,
            NTriplesTermEncoder encoder,
            boolean includeGraph) {
        requireNonEmptyTerms(mappedSubjects, mappedPredicates, mappedObjects, "bytes");

        if (!includeGraph || mappedGraphs.isEmpty()) {
            return mappedSubjects.stream()
                    .flatMap(subject -> mappedPredicates.stream()
                            .flatMap(predicate -> mappedObjects.stream().map(object -> {
                                encoder.appendNTriple(subject.getValue(), predicate.getValue(), object.getValue());
                                return encoder.takeChunkIfFull();
                            })))
                    .filter(Objects::nonNull);
        } else {
            return mappedSubjects.stream()
                    .flatMap(subject -> mappedPredicates.stream()
                            .flatMap(predicate -> mappedObjects.stream()
                                    .flatMap(object -> mappedGraphs.stream().map(graph -> {
                                        var modifiedGraph = graphModifier.apply(graph.getValue());
                                        encoder.appendNQuad(
                                                subject.getValue(),
                                                predicate.getValue(),
                                                object.getValue(),
                                                modifiedGraph);
                                        return encoder.takeChunkIfFull();
                                    }))))
                    .filter(Objects::nonNull);
        }
    }

    @SafeVarargs
    public static MappingResult<Statement> createMappedStatement(
            @NonNull MappedValue<? extends Value> subjectValue,
            @NonNull MappedValue<? extends Value> predicateValue,
            @NonNull MappedValue<? extends Value> objectValue,
            MappedValue<? extends Value> graphValue,
            @NonNull UnaryOperator<Resource> graphModifier,
            @NonNull ValueFactory valueFactory,
            Consumer<Statement>... statementConsumers) {
        Resource subject = (Resource) subjectValue.getValue();
        IRI predicate = (IRI) predicateValue.getValue();
        Value object = objectValue.getValue();
        Resource graph = graphValue != null ? graphModifier.apply((Resource) graphValue.getValue()) : null;

        var statement = valueFactory.createStatement(subject, predicate, object, graph);

        for (Consumer<Statement> statementConsumer : statementConsumers) {
            statementConsumer.accept(statement);
        }

        var graphTargets = graphValue != null ? graphValue.getLogicalTargets() : Set.<LogicalTarget>of();

        var logicalTargets = Stream.of(
                        subjectValue.getLogicalTargets(),
                        predicateValue.getLogicalTargets(),
                        objectValue.getLogicalTargets(),
                        graphTargets)
                .flatMap(Set::stream)
                .collect(Collectors.toUnmodifiableSet());

        return MappedStatement.builder() //
                .statement(statement)
                .logicalTargets(logicalTargets)
                .build();
    }
}
