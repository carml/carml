package io.carml.engine.rdf;

import static io.carml.engine.rdf.util.MappedStatements.*;
import static java.util.stream.Collectors.toUnmodifiableSet;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.carml.engine.MappedValue;
import io.carml.engine.MappingResult;
import io.carml.output.NTriplesTermEncoder;
import io.carml.util.Fluxes;
import io.carml.util.ModelsException;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.UnaryOperator;
import java.util.stream.Stream;
import org.eclipse.rdf4j.model.IRI;
import org.eclipse.rdf4j.model.Resource;
import org.eclipse.rdf4j.model.Statement;
import org.eclipse.rdf4j.model.Value;
import org.eclipse.rdf4j.model.impl.SimpleValueFactory;
import org.eclipse.rdf4j.model.vocabulary.RDF;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import reactor.core.Scannable;
import reactor.core.publisher.Flux;

/**
 * The {@code Flux}-returning cartesian-product factories.
 *
 * <p>Each corpus entry asserts two things: that the output matches the stream variant, and which
 * path was taken. Equivalence alone would stay green if the shortcut never fired, since both paths
 * produce the same output by construction.
 */
class MappedStatementsFluxTest {

    private static final SimpleValueFactory VF = SimpleValueFactory.getInstance();

    private static final UnaryOperator<Resource> IDENTITY_GRAPH_MODIFIER = graph -> graph;

    private static final IRI S1 = VF.createIRI("http://example.org/s1");
    private static final IRI S2 = VF.createIRI("http://example.org/s2");
    private static final IRI P1 = VF.createIRI("http://example.org/p1");
    private static final IRI P2 = VF.createIRI("http://example.org/p2");
    private static final IRI G1 = VF.createIRI("http://example.org/g1");
    private static final IRI G2 = VF.createIRI("http://example.org/g2");

    /**
     * {@code source(FluxDefer)} is the shortcut; {@code source(FluxStream)} is the general path.
     * These are Reactor class names via {@link Scannable#stepName()}, since both operators are
     * package-private. If every path assertion fails at once, suspect a Reactor upgrade or an
     * assembly hook rather than the shortcut logic.
     */
    private static final String SHORTCUT = "source(FluxDefer)";

    private static final String GENERAL = "source(FluxStream)";

    private record Shape(
            String name,
            Set<MappedValue<Resource>> subjects,
            Set<MappedValue<IRI>> predicates,
            List<MappedValue<? extends Value>> objects,
            Set<MappedValue<Resource>> graphs,
            boolean includeGraph,
            String expectedBytesPath,
            String expectedStatementsPath) {
        @Override
        public String toString() {
            return name;
        }
    }

    private static Set<MappedValue<Resource>> resources(IRI... iris) {
        return Stream.of(iris).<MappedValue<Resource>>map(RdfMappedValue::of).collect(toUnmodifiableSet());
    }

    private static Set<MappedValue<IRI>> predicates(IRI... iris) {
        return Stream.of(iris).map(RdfMappedValue::of).collect(toUnmodifiableSet());
    }

    private static List<MappedValue<? extends Value>> objects(String... literals) {
        return Stream.of(literals)
                .<MappedValue<? extends Value>>map(literal -> RdfMappedValue.of(VF.createLiteral(literal)))
                .toList();
    }

    static Stream<Shape> shapes() {
        return Stream.of(
                // Single combination: one subject, one predicate, one object, no graph.
                new Shape(
                        "1x1x1, no graphs, nt",
                        resources(S1),
                        predicates(P1),
                        objects("v"),
                        Set.of(),
                        false,
                        SHORTCUT,
                        SHORTCUT),
                new Shape(
                        "1x1x1, no graphs, includeGraph",
                        resources(S1),
                        predicates(P1),
                        objects("v"),
                        Set.of(),
                        true,
                        SHORTCUT,
                        SHORTCUT),
                new Shape(
                        "1x1x1, 1 graph, includeGraph",
                        resources(S1),
                        predicates(P1),
                        objects("v"),
                        resources(G1),
                        true,
                        SHORTCUT,
                        SHORTCUT),
                // N-Triples ignores graphs, so two of them still yield one line, while the statement
                // product iterates them. The two factories must disagree about the path here.
                new Shape(
                        "1x1x1, 2 graphs, nt",
                        resources(S1),
                        predicates(P1),
                        objects("v"),
                        resources(G1, G2),
                        false,
                        SHORTCUT,
                        GENERAL),
                new Shape(
                        "1x1x1, 2 graphs, includeGraph",
                        resources(S1),
                        predicates(P1),
                        objects("v"),
                        resources(G1, G2),
                        true,
                        GENERAL,
                        GENERAL),
                new Shape(
                        "2 subjects",
                        resources(S1, S2),
                        predicates(P1),
                        objects("v"),
                        Set.of(),
                        false,
                        GENERAL,
                        GENERAL),
                new Shape(
                        "2 predicates",
                        resources(S1),
                        predicates(P1, P2),
                        objects("v"),
                        Set.of(),
                        false,
                        GENERAL,
                        GENERAL),
                new Shape(
                        "2 objects",
                        resources(S1),
                        predicates(P1),
                        objects("v1", "v2"),
                        Set.of(),
                        false,
                        GENERAL,
                        GENERAL),
                new Shape(
                        "2x2x2, 2 graphs, includeGraph",
                        resources(S1, S2),
                        predicates(P1, P2),
                        objects("v1", "v2"),
                        resources(G1, G2),
                        true,
                        GENERAL,
                        GENERAL));
    }

    @ParameterizedTest(name = "bytes (line mode): {0}")
    @MethodSource("shapes")
    void cartesianProductBytesFlux_matchesStreamVariantByteForByte(Shape shape) {
        assertBytePathsAgree(shape, NTriplesTermEncoder::withDefaults);
    }

    /** The same corpus in chunk mode, the production default, where most appends emit nothing. */
    @ParameterizedTest(name = "bytes (chunk mode): {0}")
    @MethodSource("shapes")
    void cartesianProductBytesFlux_matchesStreamVariantInChunkMode(Shape shape) {
        assertBytePathsAgree(
                shape,
                () -> NTriplesTermEncoder.builder().chunkSizeBytes(64 * 1024).build());
    }

    private void assertBytePathsAgree(Shape shape, java.util.function.Supplier<NTriplesTermEncoder> encoders) {
        var fluxEncoder = encoders.get();
        var streamEncoder = encoders.get();

        var flux = cartesianProductBytesFlux(
                shape.subjects(),
                shape.predicates(),
                shape.objects(),
                shape.graphs(),
                IDENTITY_GRAPH_MODIFIER,
                fluxEncoder,
                shape.includeGraph());

        assertThat(Scannable.from(flux).stepName())
                .as("path taken for %s", shape.name())
                .isEqualTo(shape.expectedBytesPath());

        var fromFlux = flux.collectList().block();
        var fromStream = streamCartesianProductBytes(
                        shape.subjects(),
                        shape.predicates(),
                        shape.objects(),
                        shape.graphs(),
                        IDENTITY_GRAPH_MODIFIER,
                        streamEncoder,
                        shape.includeGraph())
                .toList();

        assertThat(fromFlux).isNotNull();
        assertThat(lines(fromFlux)).isEqualTo(lines(fromStream));
        assertThat(fluxEncoder.lineCount()).isEqualTo(streamEncoder.lineCount());

        // In chunk mode the bytes are usually still buffered, so the remainder is where they are.
        assertThat(remainder(fluxEncoder)).isEqualTo(remainder(streamEncoder));
    }

    @ParameterizedTest(name = "statements: {0}")
    @MethodSource("shapes")
    void cartesianProductMappedStatementsFlux_matchesStreamVariant(Shape shape) {
        var flux = cartesianProductMappedStatementsFlux(
                shape.subjects(), shape.predicates(), shape.objects(), shape.graphs(), IDENTITY_GRAPH_MODIFIER, VF);

        assertThat(Scannable.from(flux).stepName())
                .as("path taken for %s", shape.name())
                .isEqualTo(shape.expectedStatementsPath());

        var fromFlux = flux.collectList().block();
        var fromStream = streamCartesianProductMappedStatements(
                        shape.subjects(),
                        shape.predicates(),
                        shape.objects(),
                        shape.graphs(),
                        IDENTITY_GRAPH_MODIFIER,
                        VF)
                .toList();

        assertThat(fromFlux).isNotNull();
        assertThat(statements(fromFlux)).isEqualTo(statements(fromStream));
    }

    @Test
    void cartesianProductBytesFlux_shortcut_appendsNothingBeforeSubscription() {
        var encoder = NTriplesTermEncoder.withDefaults();

        var flux = cartesianProductBytesFlux(
                resources(S1), predicates(P1), objects("v"), Set.of(), IDENTITY_GRAPH_MODIFIER, encoder, false);

        assertThat(Scannable.from(flux).stepName()).isEqualTo(SHORTCUT);
        assertThat(encoder.lineCount()).as("assembly must not append").isZero();

        var emitted = flux.collectList().block();

        assertThat(encoder.lineCount()).isEqualTo(1);
        assertThat(emitted).isNotNull().hasSize(1);
    }

    /**
     * Appends must happen in subscription order, not assembly order: assembling A before B and then
     * concatenating B before A must still emit B's line first.
     */
    @Test
    void cartesianProductBytesFlux_shortcut_appendsInSubscriptionOrderNotAssemblyOrder() {
        var encoder = NTriplesTermEncoder.withDefaults();

        var assembledFirst = cartesianProductBytesFlux(
                resources(S1), predicates(P1), objects("first"), Set.of(), IDENTITY_GRAPH_MODIFIER, encoder, false);
        var assembledSecond = cartesianProductBytesFlux(
                resources(S2), predicates(P2), objects("second"), Set.of(), IDENTITY_GRAPH_MODIFIER, encoder, false);

        // concatSequential, not Flux.concat(varargs): the latter assembles FluxConcatArray, which
        // this project bans and which production never uses for these sources.
        var emitted = Fluxes.concatSequential(assembledSecond, assembledFirst)
                .collectList()
                .block();

        assertThat(emitted).isNotNull().hasSize(2);
        assertThat(lines(emitted).get(0)).contains("\"second\"");
        assertThat(lines(emitted).get(1)).contains("\"first\"");
    }

    /** An append that leaves the chunk unfilled emits nothing; the line waits for the remainder. */
    @Test
    void cartesianProductBytesFlux_shortcut_chunkMode_emitsNothingUntilChunkFills() {
        var encoder = NTriplesTermEncoder.builder().chunkSizeBytes(64 * 1024).build();

        var emitted = cartesianProductBytesFlux(
                        resources(S1), predicates(P1), objects("v"), Set.of(), IDENTITY_GRAPH_MODIFIER, encoder, false)
                .collectList()
                .block();

        assertThat(emitted).isNotNull().isEmpty();
        assertThat(encoder.lineCount()).as("the append still happened").isEqualTo(1);

        var remainder = encoder.takeRemainder();
        assertThat(remainder).isNotNull();
        assertThat(new String(remainder, StandardCharsets.UTF_8)).contains("\"v\"");
    }

    @Test
    void cartesianProductMappedStatementsFlux_shortcut_invokesConsumersOnceOnSubscription() {
        var consumerCalls = new AtomicInteger();

        var flux = cartesianProductMappedStatementsFlux(
                resources(S1),
                predicates(P1),
                objects("v"),
                Set.of(),
                IDENTITY_GRAPH_MODIFIER,
                VF,
                statement -> consumerCalls.incrementAndGet());

        assertThat(Scannable.from(flux).stepName()).isEqualTo(SHORTCUT);
        assertThat(consumerCalls).as("assembly must not produce the statement").hasValue(0);

        flux.collectList().block();

        assertThat(consumerCalls).hasValue(1);
    }

    /** Dropping the varargs on the general path still compiles, so it needs its own assertion. */
    @Test
    void cartesianProductMappedStatementsFlux_generalPath_invokesConsumersOncePerStatement() {
        var consumerCalls = new AtomicInteger();

        var flux = cartesianProductMappedStatementsFlux(
                resources(S1),
                predicates(P1),
                objects("v1", "v2"),
                Set.of(),
                IDENTITY_GRAPH_MODIFIER,
                VF,
                statement -> consumerCalls.incrementAndGet());

        assertThat(Scannable.from(flux).stepName()).isEqualTo(GENERAL);
        assertThat(consumerCalls).as("assembly must not produce statements").hasValue(0);

        var emitted = flux.collectList().block();

        assertThat(emitted).isNotNull().hasSize(2);
        assertThat(consumerCalls).hasValue(2);
    }

    /** Production passes a modifier that maps the default-graph IRIs to null; it must be applied. */
    @Test
    void cartesianProductMappedStatementsFlux_shortcut_appliesGraphModifier() {
        UnaryOperator<Resource> defaultGraphToNull = graph -> RDF.NIL.equals(graph) ? null : graph;

        var flux = cartesianProductMappedStatementsFlux(
                resources(S1), predicates(P1), objects("v"), resources(RDF.NIL), defaultGraphToNull, VF);

        assertThat(Scannable.from(flux).stepName()).isEqualTo(SHORTCUT);

        var emitted = flux.collectList().block();

        assertThat(emitted).isNotNull().hasSize(1);
        assertThat(statements(emitted).get(0).getContext())
                .as("the modifier nullified the graph, so the statement belongs in the default graph")
                .isNull();
    }

    @Test
    void cartesianProductBytesFlux_shortcut_appliesGraphModifier() {
        var encoder = NTriplesTermEncoder.withDefaults();
        UnaryOperator<Resource> defaultGraphToNull = graph -> RDF.NIL.equals(graph) ? null : graph;

        var emitted = cartesianProductBytesFlux(
                        resources(S1),
                        predicates(P1),
                        objects("v"),
                        resources(RDF.NIL),
                        defaultGraphToNull,
                        encoder,
                        true)
                .collectList()
                .block();

        assertThat(emitted).isNotNull().hasSize(1);
        // The modifier nullified the graph, so the line has no graph field despite includeGraph.
        assertThat(lines(emitted).get(0)).doesNotContain(RDF.NIL.stringValue());
    }

    /** Empty terms report through the returned flux rather than throwing at assembly. */
    @Test
    void cartesianProductBytesFlux_emptyTerms_signalsErrorOnSubscription() {
        var encoder = NTriplesTermEncoder.withDefaults();

        List<Flux<byte[]>> assembled = List.of(
                cartesianProductBytesFlux(
                        Set.of(), predicates(P1), objects("v"), Set.of(), IDENTITY_GRAPH_MODIFIER, encoder, false),
                cartesianProductBytesFlux(
                        resources(S1), Set.of(), objects("v"), Set.of(), IDENTITY_GRAPH_MODIFIER, encoder, false),
                cartesianProductBytesFlux(
                        resources(S1), predicates(P1), List.of(), Set.of(), IDENTITY_GRAPH_MODIFIER, encoder, false));

        for (var flux : assembled) {
            assertThrows(ModelsException.class, () -> flux.collectList().block());
        }
    }

    @Test
    void cartesianProductMappedStatementsFlux_emptyTerms_signalsErrorOnSubscription() {
        List<Flux<MappingResult<Statement>>> assembled = List.of(
                cartesianProductMappedStatementsFlux(
                        Set.of(), predicates(P1), objects("v"), Set.of(), IDENTITY_GRAPH_MODIFIER, VF),
                cartesianProductMappedStatementsFlux(
                        resources(S1), Set.of(), objects("v"), Set.of(), IDENTITY_GRAPH_MODIFIER, VF),
                cartesianProductMappedStatementsFlux(
                        resources(S1), predicates(P1), List.of(), Set.of(), IDENTITY_GRAPH_MODIFIER, VF));

        for (var flux : assembled) {
            assertThrows(ModelsException.class, () -> flux.collectList().block());
        }
    }

    private static String remainder(NTriplesTermEncoder encoder) {
        var tail = encoder.takeRemainder();
        return tail == null ? "" : new String(tail, StandardCharsets.UTF_8);
    }

    private static List<String> lines(List<byte[]> chunks) {
        return chunks.stream()
                .map(chunk -> new String(chunk, StandardCharsets.UTF_8))
                .toList();
    }

    private static List<Statement> statements(List<MappingResult<Statement>> results) {
        return results.stream()
                .map(MappedStatement.class::cast)
                .map(MappedStatement::getStatement)
                .toList();
    }
}
