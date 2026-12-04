package io.carml.engine.rdf;

import static io.carml.model.TermType.BLANK_NODE;
import static io.carml.model.TermType.UNSAFE_IRI;
import static io.carml.model.TermType.URI;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.eclipse.rdf4j.model.util.Values.bnode;
import static org.eclipse.rdf4j.model.util.Values.iri;
import static org.eclipse.rdf4j.model.util.Values.literal;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.when;

import io.carml.engine.StreamingTermGenerator;
import io.carml.engine.TermGenerator;
import io.carml.engine.TermGeneratorFactoryException;
import io.carml.functions.BuiltInFunctionProvider;
import io.carml.functions.FunctionRegistry;
import io.carml.logicalsourceresolver.DatatypeMapper;
import io.carml.logicalsourceresolver.ExpressionEvaluation;
import io.carml.model.GraphMap;
import io.carml.model.ObjectMap;
import io.carml.model.PredicateMap;
import io.carml.model.SubjectMap;
import io.carml.model.TermMap;
import io.carml.model.TermType;
import io.carml.model.impl.CarmlCondition;
import io.carml.model.impl.CarmlDatatypeMap;
import io.carml.model.impl.CarmlGraphMap;
import io.carml.model.impl.CarmlLanguageMap;
import io.carml.model.impl.CarmlObjectMap;
import io.carml.model.impl.CarmlPredicateMap;
import io.carml.model.impl.CarmlSubjectMap;
import io.carml.model.impl.template.TemplateParser;
import io.carml.vocab.Rdf;
import java.text.Normalizer;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import org.eclipse.rdf4j.model.IRI;
import org.eclipse.rdf4j.model.Value;
import org.eclipse.rdf4j.model.impl.SimpleValueFactory;
import org.eclipse.rdf4j.model.vocabulary.RDF;
import org.eclipse.rdf4j.model.vocabulary.XSD;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
class RdfTermGeneratorFactoryTest {

    @Mock
    ExpressionEvaluation expressionEvaluation;

    @Mock
    DatatypeMapper datatypeMapper;

    private RdfTermGeneratorFactory rdfTermGeneratorFactory;

    @BeforeEach
    void beforeEach() {
        var rdfTermGeneratorConfig = RdfTermGeneratorConfig.builder()
                .baseIri(iri("http://example.org/"))
                .valueFactory(SimpleValueFactory.getInstance())
                .normalizationForm(Normalizer.Form.NFC)
                .build();
        rdfTermGeneratorFactory = RdfTermGeneratorFactory.of(rdfTermGeneratorConfig);
    }

    @Test
    void givenRdfTermGenerator_whenExpressionEvaluationReturnsEmpty_thenResultEmpty() {
        // Given
        var objectMap = CarmlObjectMap.builder()
                .id("obj-map-1")
                .template(TemplateParser.getInstance().parse("http://{foo}"))
                .build();

        var objectGenerator = rdfTermGeneratorFactory.getObjectGenerator(objectMap);
        when(expressionEvaluation.apply(any())).thenReturn(Optional.empty());
        when(datatypeMapper.apply(any())).thenReturn(Optional.empty());

        // When
        var objects = objectGenerator.apply(expressionEvaluation, datatypeMapper);

        // Then
        assertThat(objects).isEmpty();
    }

    @Test
    void givenRdfTermGenerator_whenExpressionEvaluationReturnsListWithOnlyNull_thenResultEmpty() {
        // Given
        var objectMap =
                CarmlObjectMap.builder().id("obj-map-1").reference("foo").build();

        var nullList = new ArrayList<>();
        nullList.add(null);
        var objectGenerator = rdfTermGeneratorFactory.getObjectGenerator(objectMap);

        when(expressionEvaluation.apply(any())).thenReturn(Optional.of(nullList));
        when(datatypeMapper.apply(any())).thenReturn(Optional.empty());

        // When
        var objects = objectGenerator.apply(expressionEvaluation, datatypeMapper);

        // Then
        assertThat(objects).isEmpty();
    }

    @Test
    void givenRdfTermGenerator_whenExpressionEvaluationReturnsListWithNullAndNonNull_thenResultWithoutNulls() {
        // Given
        var nullList = new ArrayList<>();
        nullList.add(null);
        nullList.add("bar");

        var objectMap =
                CarmlObjectMap.builder().id("obj-map-1").reference("foo").build();
        var objectGenerator = rdfTermGeneratorFactory.getObjectGenerator(objectMap);

        when(expressionEvaluation.apply(any())).thenReturn(Optional.of(nullList));
        when(datatypeMapper.apply(any())).thenReturn(Optional.empty());

        // When
        var objects = objectGenerator.apply(expressionEvaluation, datatypeMapper);

        // Then
        assertThat(objects).contains(RdfMappedValue.of(literal("bar")));
    }

    @Test
    void givenObjectMapWithLanguageMap_whenObjectGeneratorApplied_thenReturnLiteralWithLang() {
        // Given
        var objectMap = CarmlObjectMap.builder()
                .id("obj-map-1")
                .reference("foo")
                .languageMap(CarmlLanguageMap.builder().reference("foo").build())
                .build();

        when(expressionEvaluation.apply(any())).thenReturn(Optional.of(List.of("bar")));
        when(datatypeMapper.apply(any())).thenReturn(Optional.empty());

        var objectGenerator = rdfTermGeneratorFactory.getObjectGenerator(objectMap);

        // When
        var objects = objectGenerator.apply(expressionEvaluation, datatypeMapper);

        // Then
        assertThat(objects).contains(RdfMappedValue.of(literal("bar", "bar")));
    }

    @Test
    void givenObjectMapWithDatatypeMap_whenObjectGeneratorApplied_thenReturnLiteralWithDatatype() {
        // Given
        var objectMap = CarmlObjectMap.builder()
                .id("obj-map-1")
                .reference("foo")
                .datatypeMap(CarmlDatatypeMap.builder()
                        .template(TemplateParser.getInstance().parse("https://{foo}.com"))
                        .build())
                .build();

        when(expressionEvaluation.apply(any())).thenReturn(Optional.of(List.of("bar")));
        when(datatypeMapper.apply(any())).thenReturn(Optional.empty());

        var objectGenerator = rdfTermGeneratorFactory.getObjectGenerator(objectMap);

        // When
        var objects = objectGenerator.apply(expressionEvaluation, datatypeMapper);

        // Then
        assertThat(objects).contains(RdfMappedValue.of(literal("bar", iri("https://bar.com"))));
    }

    static Stream<Arguments> termGeneratorTestInput() {
        return Stream.of(
                Arguments.of(
                        CarmlSubjectMap.builder().reference("foo").build(),
                        "foo",
                        List.of("bar"),
                        null,
                        List.of(RdfMappedValue.of(iri("http://example.org/bar")))),
                Arguments.of(
                        CarmlSubjectMap.builder()
                                .reference("foo")
                                .termType(BLANK_NODE)
                                .build(),
                        "foo",
                        List.of("bar"),
                        null,
                        List.of(RdfMappedValue.of(bnode("bar")))),
                Arguments.of(
                        CarmlPredicateMap.builder()
                                .template(TemplateParser.getInstance().parse("http://example.org/{foo}"))
                                .build(),
                        "foo",
                        List.of(0),
                        XSD.BOOLEAN,
                        List.of(RdfMappedValue.of(iri("http://example.org/false")))),
                Arguments.of(
                        CarmlPredicateMap.builder()
                                .constant(iri("http://example.org/constant"))
                                .build(),
                        "foo",
                        List.of(),
                        null,
                        List.of(RdfMappedValue.of(iri("http://example.org/constant")))),
                Arguments.of(
                        CarmlObjectMap.builder()
                                .reference("foo")
                                .languageMap(CarmlLanguageMap.builder()
                                        .reference("foo")
                                        .build())
                                .build(),
                        "foo",
                        List.of("bar", "baz"),
                        XSD.STRING,
                        List.of(
                                RdfMappedValue.of(literal("bar", "bar")),
                                RdfMappedValue.of(literal("baz", "baz")),
                                RdfMappedValue.of(literal("bar", "baz")),
                                RdfMappedValue.of(literal("baz", "bar")))),
                Arguments.of(
                        CarmlObjectMap.builder()
                                .reference("foo")
                                .datatypeMap(CarmlDatatypeMap.builder()
                                        .template(TemplateParser.getInstance().parse("http://foo.org/{foo}-{foo}"))
                                        .build())
                                .build(),
                        "foo",
                        List.of("bar", "baz"),
                        XSD.STRING,
                        List.of(
                                RdfMappedValue.of(literal("bar", iri("http://foo.org/bar-bar"))),
                                RdfMappedValue.of(literal("bar", iri("http://foo.org/baz-bar"))),
                                RdfMappedValue.of(literal("bar", iri("http://foo.org/bar-baz"))),
                                RdfMappedValue.of(literal("bar", iri("http://foo.org/baz-baz"))),
                                RdfMappedValue.of(literal("baz", iri("http://foo.org/bar-bar"))),
                                RdfMappedValue.of(literal("baz", iri("http://foo.org/baz-bar"))),
                                RdfMappedValue.of(literal("baz", iri("http://foo.org/bar-baz"))),
                                RdfMappedValue.of(literal("baz", iri("http://foo.org/baz-baz"))))),
                Arguments.of(
                        CarmlObjectMap.builder().reference("foo").build(),
                        "foo",
                        List.of("2011-08-23T22:17:00.000+00:00"),
                        XSD.DATETIME,
                        List.of(RdfMappedValue.of(literal("2011-08-23T22:17:00Z", XSD.DATETIME)))),
                Arguments.of(
                        CarmlGraphMap.builder().reference("foo").build(),
                        "foo",
                        List.of("bar"),
                        null,
                        List.of(RdfMappedValue.of(iri("http://example.org/bar")))),
                Arguments.of(
                        CarmlSubjectMap.builder()
                                .template(TemplateParser.getInstance().parse("http://example.org/{foo}"))
                                .termType(URI)
                                .build(),
                        "foo",
                        List.of("Zoë"),
                        null,
                        List.of(RdfMappedValue.of(iri("http://example.org/Zo%C3%AB")))),
                Arguments.of(
                        CarmlSubjectMap.builder()
                                .template(TemplateParser.getInstance().parse("http://example.org/{foo}"))
                                .termType(UNSAFE_IRI)
                                .build(),
                        "foo",
                        List.of("Emily Smith"),
                        null,
                        List.of(RdfMappedValue.of(
                                SimpleValueFactory.getInstance().createIRI("http://example.org/Emily Smith")))),
                Arguments.of(
                        CarmlSubjectMap.builder()
                                .template(TemplateParser.getInstance().parse("{foo}"))
                                .termType(UNSAFE_IRI)
                                .build(),
                        "foo",
                        List.of("Emily Smith"),
                        null,
                        List.of(RdfMappedValue.of(
                                SimpleValueFactory.getInstance().createIRI("http://example.org/Emily Smith")))));
    }

    @ParameterizedTest
    @MethodSource("termGeneratorTestInput")
    void givenTermGenerator_whenApply_thenReturnExpectedValues(
            TermMap termMap,
            String expressionIn,
            List<Object> expressionOut,
            IRI datatypeOut,
            List<RdfMappedValue<Value>> expectedTerms) {
        // Given
        TermGenerator<? extends Value> termGenerator;
        if (termMap instanceof SubjectMap subjectMap) {
            termGenerator = rdfTermGeneratorFactory.getSubjectGenerator(subjectMap);
        } else if (termMap instanceof PredicateMap predicateMap) {
            termGenerator = rdfTermGeneratorFactory.getPredicateGenerator(predicateMap);
        } else if (termMap instanceof ObjectMap objectMap) {
            termGenerator = rdfTermGeneratorFactory.getObjectGenerator(objectMap);
        } else if (termMap instanceof GraphMap graphMap) {
            termGenerator = rdfTermGeneratorFactory.getGraphGenerator(graphMap);
        } else {
            throw new IllegalStateException();
        }

        lenient().when(expressionEvaluation.apply(expressionIn)).thenReturn(Optional.of(expressionOut));
        lenient().when(datatypeMapper.apply(any())).thenReturn(Optional.ofNullable(datatypeOut));

        // When
        var terms = termGenerator.apply(expressionEvaluation, datatypeMapper);

        // Then — copy to a List<Object> to dodge wildcard-capture mismatch when comparing.
        List<Object> termsList = new ArrayList<>(terms);
        assertThat(termsList).containsExactlyInAnyOrderElementsOf(expectedTerms);
    }

    @Nested
    class NativeTypedLiteralTests {

        @Test
        void givenIntegerValue_whenLiteralGenerated_thenXsdInteger() {
            var objectMap = CarmlObjectMap.builder().reference("foo").build();
            var generator = rdfTermGeneratorFactory.getObjectGenerator(objectMap);

            when(expressionEvaluation.apply("foo")).thenReturn(Optional.of(List.of(42)));
            when(datatypeMapper.apply(any())).thenReturn(Optional.empty());

            var terms = generator.apply(expressionEvaluation, datatypeMapper);

            assertThat(terms).containsExactlyInAnyOrder(RdfMappedValue.of(literal("42", XSD.INTEGER)));
        }

        @Test
        void givenLongValue_whenLiteralGenerated_thenXsdInteger() {
            var objectMap = CarmlObjectMap.builder().reference("foo").build();
            var generator = rdfTermGeneratorFactory.getObjectGenerator(objectMap);

            when(expressionEvaluation.apply("foo")).thenReturn(Optional.of(List.of(123456789L)));
            when(datatypeMapper.apply(any())).thenReturn(Optional.empty());

            var terms = generator.apply(expressionEvaluation, datatypeMapper);

            assertThat(terms).containsExactlyInAnyOrder(RdfMappedValue.of(literal("123456789", XSD.INTEGER)));
        }

        @Test
        void givenDoubleValue_whenLiteralGenerated_thenXsdDouble() {
            var objectMap = CarmlObjectMap.builder().reference("foo").build();
            var generator = rdfTermGeneratorFactory.getObjectGenerator(objectMap);

            when(expressionEvaluation.apply("foo")).thenReturn(Optional.of(List.of(3.14)));
            when(datatypeMapper.apply(any())).thenReturn(Optional.empty());

            var terms = generator.apply(expressionEvaluation, datatypeMapper);

            assertThat(terms).containsExactlyInAnyOrder(RdfMappedValue.of(literal(3.14)));
        }

        @Test
        void givenFloatValue_whenLiteralGenerated_thenXsdFloat() {
            var objectMap = CarmlObjectMap.builder().reference("foo").build();
            var generator = rdfTermGeneratorFactory.getObjectGenerator(objectMap);

            when(expressionEvaluation.apply("foo")).thenReturn(Optional.of(List.of(2.5f)));
            when(datatypeMapper.apply(any())).thenReturn(Optional.empty());

            var terms = generator.apply(expressionEvaluation, datatypeMapper);

            assertThat(terms).containsExactlyInAnyOrder(RdfMappedValue.of(literal(2.5f)));
        }

        @Test
        void givenBooleanValue_whenLiteralGenerated_thenXsdBoolean() {
            var objectMap = CarmlObjectMap.builder().reference("foo").build();
            var generator = rdfTermGeneratorFactory.getObjectGenerator(objectMap);

            when(expressionEvaluation.apply("foo")).thenReturn(Optional.of(List.of(true)));
            when(datatypeMapper.apply(any())).thenReturn(Optional.empty());

            var terms = generator.apply(expressionEvaluation, datatypeMapper);

            assertThat(terms).containsExactlyInAnyOrder(RdfMappedValue.of(literal(true)));
        }

        @Test
        void givenStringValue_whenLiteralGenerated_thenXsdString() {
            var objectMap = CarmlObjectMap.builder().reference("foo").build();
            var generator = rdfTermGeneratorFactory.getObjectGenerator(objectMap);

            when(expressionEvaluation.apply("foo")).thenReturn(Optional.of(List.of("hello")));
            when(datatypeMapper.apply(any())).thenReturn(Optional.empty());

            var terms = generator.apply(expressionEvaluation, datatypeMapper);

            assertThat(terms).containsExactlyInAnyOrder(RdfMappedValue.of(literal("hello")));
        }

        @Test
        void givenMappedDatatype_whenLiteralGenerated_thenMappedDatatypeUsed() {
            var objectMap = CarmlObjectMap.builder().reference("foo").build();
            var generator = rdfTermGeneratorFactory.getObjectGenerator(objectMap);

            when(expressionEvaluation.apply("foo")).thenReturn(Optional.of(List.of(42)));
            when(datatypeMapper.apply(any())).thenReturn(Optional.of(XSD.INT));

            var terms = generator.apply(expressionEvaluation, datatypeMapper);

            // When mappedDatatype is present, it takes precedence over native type
            assertThat(terms).containsExactlyInAnyOrder(RdfMappedValue.of(literal("42", XSD.INT)));
        }
    }

    @Nested
    class TemplateReuseTests {

        @Test
        void givenOneTemplateGenerator_whenRowsHaveDifferentDatatypes_thenLexicalFormFollowsEachRow() {
            // Given — one generator reused across rows, as the mapping pipeline does
            var subjectMap = CarmlSubjectMap.builder()
                    .template(TemplateParser.getInstance().parse("http://example.org/{n}"))
                    .build();
            var generator = rdfTermGeneratorFactory.getSubjectGenerator(subjectMap);

            ExpressionEvaluation rowValue = reference -> Optional.of("42");

            // When — the same value is presented with a different natural datatype per row
            var asDouble = generator.apply(rowValue, reference -> Optional.of(XSD.DOUBLE));
            var asInteger = generator.apply(rowValue, reference -> Optional.of(XSD.INTEGER));

            // Then — the datatype lookup is per row, so each row gets its own canonical form
            assertThat(asDouble).containsExactly(RdfMappedValue.of(iri("http://example.org/4.2E1")));
            assertThat(asInteger).containsExactly(RdfMappedValue.of(iri("http://example.org/42")));
        }

        @Test
        void givenOneTemplateGenerator_whenRowsVaryInCardinality_thenEachRowIsIndependent() {
            // Given
            var subjectMap = CarmlSubjectMap.builder()
                    .template(TemplateParser.getInstance().parse("http://example.org/{a}-{b}"))
                    .build();
            var generator = rdfTermGeneratorFactory.getSubjectGenerator(subjectMap);

            DatatypeMapper noDatatype = reference -> Optional.empty();

            // When — a single-valued row, then a multi-valued row, then a row missing a field, then
            // single-valued again, all through the same generator
            var single = generator.apply(rowOf("a", List.of("1"), "b", List.of("x")), noDatatype);
            var multi = generator.apply(rowOf("a", List.of("1", "2"), "b", List.of("x")), noDatatype);
            var missing = generator.apply(rowOf("a", List.of(), "b", List.of("x")), noDatatype);
            var singleAgain = generator.apply(rowOf("a", List.of("3"), "b", List.of("y")), noDatatype);

            // Then
            assertThat(single).containsExactly(RdfMappedValue.of(iri("http://example.org/1-x")));
            assertThat(multi)
                    .containsExactly(
                            RdfMappedValue.of(iri("http://example.org/1-x")),
                            RdfMappedValue.of(iri("http://example.org/2-x")));
            assertThat(missing).isEmpty();
            assertThat(singleAgain).containsExactly(RdfMappedValue.of(iri("http://example.org/3-y")));
        }

        @Test
        void givenGraphMapWithTemplate_whenGeneratorAppliedPerRow_thenRendersNamedGraphIri() {
            // Given — a named graph partitioned by a templated IRI
            var graphMap = CarmlGraphMap.builder()
                    .template(TemplateParser.getInstance().parse("http://example.org/graph/{tenant}"))
                    .build();
            var generator = rdfTermGeneratorFactory.getGraphGenerator(graphMap);

            DatatypeMapper noDatatype = reference -> Optional.empty();

            // When
            var first = generator.apply(reference -> Optional.of("acme"), noDatatype);
            var second = generator.apply(reference -> Optional.of("globex"), noDatatype);
            var missing = generator.apply(reference -> Optional.empty(), noDatatype);

            // Then
            assertThat(first).containsExactly(RdfMappedValue.of(iri("http://example.org/graph/acme")));
            assertThat(second).containsExactly(RdfMappedValue.of(iri("http://example.org/graph/globex")));
            assertThat(missing).isEmpty();
        }

        @Test
        void givenLanguageMapWithTemplate_whenObjectGeneratorAppliedPerRow_thenLiteralCarriesTemplatedLanguageTag() {
            // Given — a language tag assembled from the row rather than declared as a constant
            var objectMap = CarmlObjectMap.builder()
                    .reference("label")
                    .languageMap(CarmlLanguageMap.builder()
                            .template(TemplateParser.getInstance().parse("{lang}-{region}"))
                            .build())
                    .build();
            var generator = rdfTermGeneratorFactory.getObjectGenerator(objectMap);

            DatatypeMapper noDatatype = reference -> Optional.empty();

            // When
            var british = generator.apply(row("label", "colour", "lang", "en", "region", "GB"), noDatatype);
            var swiss = generator.apply(row("label", "Farbe", "lang", "de", "region", "CH"), noDatatype);

            // Then
            assertThat(british).containsExactly(RdfMappedValue.of(literal("colour", "en-GB")));
            assertThat(swiss).containsExactly(RdfMappedValue.of(literal("Farbe", "de-CH")));
        }

        @Test
        void givenOneTemplateGenerator_whenAppliedConcurrently_thenEachRowsTermIsIntact() throws Exception {
            // Given — one generator shared by concurrently mapped rows, as the statement pipeline
            // does when it maps a logical view's iterations with flatMap
            var subjectMap = CarmlSubjectMap.builder()
                    .template(TemplateParser.getInstance().parse("http://example.org/{a}/{b}"))
                    .build();
            var generator = rdfTermGeneratorFactory.getSubjectGenerator(subjectMap);

            var threads = 8;
            var rowsPerThread = 1_000;
            var executor = Executors.newFixedThreadPool(threads);

            try {
                var ready = new CountDownLatch(threads);
                var start = new CountDownLatch(1);

                var futures = IntStream.range(0, threads)
                        .mapToObj(thread -> executor.submit(() -> {
                            ready.countDown();
                            start.await();
                            var mismatches = new ArrayList<String>();
                            for (var row = 0; row < rowsPerThread; row++) {
                                // Values long enough that a shared render buffer would interleave
                                var a = "t%d%s".formatted(thread, "a".repeat(48));
                                var b = "r%d%s".formatted(row, "b".repeat(48));
                                var terms = generator.apply(
                                        rowOf("a", List.of(a), "b", List.of(b)), reference -> Optional.empty());
                                var expected =
                                        List.of(RdfMappedValue.of(iri("http://example.org/%s/%s".formatted(a, b))));
                                if (!expected.equals(terms)) {
                                    mismatches.add("expected %s but generated %s".formatted(expected, terms));
                                }
                            }
                            return mismatches;
                        }))
                        .toList();

                // When
                ready.await();
                start.countDown();

                // Then
                for (var future : futures) {
                    assertThat(future.get(60, TimeUnit.SECONDS)).isEmpty();
                }
            } finally {
                executor.shutdownNow();
            }
        }

        /** A row of single-valued fields, given as reference/value pairs. */
        private ExpressionEvaluation row(String... referenceValuePairs) {
            var fields = new LinkedHashMap<String, String>();
            for (var i = 0; i < referenceValuePairs.length; i += 2) {
                fields.put(referenceValuePairs[i], referenceValuePairs[i + 1]);
            }
            return reference -> Optional.ofNullable(fields.get(reference));
        }

        private ExpressionEvaluation rowOf(
                String firstReference, List<String> firstValues, String secondReference, List<String> secondValues) {
            return reference -> {
                if (reference.equals(firstReference)) {
                    return Optional.of(firstValues);
                }
                if (reference.equals(secondReference)) {
                    return Optional.of(secondValues);
                }
                return Optional.empty();
            };
        }
    }

    @Nested
    class IriSafeFieldTests {

        @Test
        void givenIriSafeField_whenPreEncodedValue_thenNotDoubleEncoded() {
            // Given — field is IRI-safe, value is already percent-encoded
            var config = RdfTermGeneratorConfig.builder()
                    .baseIri(iri("http://example.org/"))
                    .valueFactory(SimpleValueFactory.getInstance())
                    .normalizationForm(Normalizer.Form.NFC)
                    .iriSafeFieldNames(Set.of("city"))
                    .build();
            var factory = RdfTermGeneratorFactory.of(config);

            var subjectMap = CarmlSubjectMap.builder()
                    .template(TemplateParser.getInstance().parse("http://example.org/{city}"))
                    .build();

            var generator = factory.getSubjectGenerator(subjectMap);

            // Value is already encoded — IriSafe should prevent double-encoding
            when(expressionEvaluation.apply("city")).thenReturn(Optional.of(List.of("New%20York")));
            when(datatypeMapper.apply(any())).thenReturn(Optional.empty());

            // When
            var terms = generator.apply(expressionEvaluation, datatypeMapper);

            // Then — %20 preserved as-is, not double-encoded to %2520
            assertThat(terms).containsExactlyInAnyOrder(RdfMappedValue.of(iri("http://example.org/New%20York")));
        }

        @Test
        void givenNonIriSafeField_whenPreEncodedValue_thenDoubleEncoded() {
            // Given — default empty iriSafeFieldNames (same as non-LV path)
            var config = RdfTermGeneratorConfig.builder()
                    .baseIri(iri("http://example.org/"))
                    .valueFactory(SimpleValueFactory.getInstance())
                    .normalizationForm(Normalizer.Form.NFC)
                    .build();
            var factory = RdfTermGeneratorFactory.of(config);

            var subjectMap = CarmlSubjectMap.builder()
                    .template(TemplateParser.getInstance().parse("http://example.org/{city}"))
                    .build();

            var generator = factory.getSubjectGenerator(subjectMap);

            // Value is already encoded — without IriSafe, makeIriSafe will double-encode
            when(expressionEvaluation.apply("city")).thenReturn(Optional.of(List.of("New%20York")));
            when(datatypeMapper.apply(any())).thenReturn(Optional.empty());

            // When
            var terms = generator.apply(expressionEvaluation, datatypeMapper);

            // Then — % is encoded to %25, resulting in double-encoding
            assertThat(terms).containsExactlyInAnyOrder(RdfMappedValue.of(iri("http://example.org/New%2520York")));
        }

        @Test
        void givenMixedIriSafeAndNormalFields_thenOnlyNormalFieldEncoded() {
            // Given — safe_field is IRI-safe, normal_field is not
            var config = RdfTermGeneratorConfig.builder()
                    .baseIri(iri("http://example.org/"))
                    .valueFactory(SimpleValueFactory.getInstance())
                    .normalizationForm(Normalizer.Form.NFC)
                    .iriSafeFieldNames(Set.of("safe_field"))
                    .build();
            var factory = RdfTermGeneratorFactory.of(config);

            var subjectMap = CarmlSubjectMap.builder()
                    .template(TemplateParser.getInstance().parse("http://example.org/{safe_field}/{normal_field}"))
                    .build();

            var generator = factory.getSubjectGenerator(subjectMap);

            // safe_field has pre-encoded value, normal_field has raw value needing encoding
            when(expressionEvaluation.apply("safe_field")).thenReturn(Optional.of(List.of("New%20York")));
            when(expressionEvaluation.apply("normal_field")).thenReturn(Optional.of(List.of("hello world")));
            when(datatypeMapper.apply(any())).thenReturn(Optional.empty());

            // When
            var terms = generator.apply(expressionEvaluation, datatypeMapper);

            // Then — safe_field keeps %20 (not double-encoded), normal_field encodes space to %20
            assertThat(terms)
                    .containsExactlyInAnyOrder(RdfMappedValue.of(iri("http://example.org/New%20York/hello%20world")));
        }

        @Test
        void givenIriSafeFieldWithUnicodeValue_whenTemplate_thenUnicodePreserved() {
            // Given — IRI-safe field with Unicode value (valid in IRIs per RFC 3987)
            var config = RdfTermGeneratorConfig.builder()
                    .baseIri(iri("http://example.org/"))
                    .valueFactory(SimpleValueFactory.getInstance())
                    .normalizationForm(Normalizer.Form.NFC)
                    .iriSafeFieldNames(Set.of("name"))
                    .build();
            var factory = RdfTermGeneratorFactory.of(config);

            var subjectMap = CarmlSubjectMap.builder()
                    .template(TemplateParser.getInstance().parse("http://example.org/{name}"))
                    .build();

            var generator = factory.getSubjectGenerator(subjectMap);

            // Unicode characters are valid in IRIs — IriSafe means don't encode them
            when(expressionEvaluation.apply("name")).thenReturn(Optional.of(List.of("Zoë")));
            when(datatypeMapper.apply(any())).thenReturn(Optional.empty());

            // When
            var terms = generator.apply(expressionEvaluation, datatypeMapper);

            // Then — Unicode preserved as-is (Zoë not encoded to Zo%C3%AB)
            assertThat(terms).containsExactlyInAnyOrder(RdfMappedValue.of(iri("http://example.org/Zoë")));
        }

        @Test
        void givenEmptyIriSafeFieldNames_whenTemplate_thenAllFieldsEncoded() {
            // Given — explicit empty set
            var config = RdfTermGeneratorConfig.builder()
                    .baseIri(iri("http://example.org/"))
                    .valueFactory(SimpleValueFactory.getInstance())
                    .normalizationForm(Normalizer.Form.NFC)
                    .iriSafeFieldNames(Set.of())
                    .build();
            var factory = RdfTermGeneratorFactory.of(config);

            var subjectMap = CarmlSubjectMap.builder()
                    .template(TemplateParser.getInstance().parse("http://example.org/{city}"))
                    .build();

            var generator = factory.getSubjectGenerator(subjectMap);

            when(expressionEvaluation.apply("city")).thenReturn(Optional.of(List.of("New York")));
            when(datatypeMapper.apply(any())).thenReturn(Optional.empty());

            // When
            var terms = generator.apply(expressionEvaluation, datatypeMapper);

            // Then — behaves identically to default (all encoded)
            assertThat(terms).containsExactlyInAnyOrder(RdfMappedValue.of(iri("http://example.org/New%20York")));
        }
    }

    /**
     * The templated-IRI fast path. Each case pins an outcome that the validating chain produced
     * before it existed, including the failures: an {@code IllegalArgumentException} escaping from
     * {@code createIRI} would be a regression even though it is also a {@link RuntimeException},
     * so the exception messages are asserted, not just the types.
     */
    @Nested
    class IriValidationFastPathTests {

        private static final String CANNOT_GENERATE =
                "Could not generate a valid iri from term lexical form [%s] as-is, or prefixed with base iri "
                        + "[http://example.org/]";

        private RdfTermGeneratorFactory factoryWithIriSafeFields(String... fields) {
            return RdfTermGeneratorFactory.of(RdfTermGeneratorConfig.builder()
                    .baseIri(iri("http://example.org/"))
                    .valueFactory(SimpleValueFactory.getInstance())
                    .normalizationForm(Normalizer.Form.NFC)
                    .iriSafeFieldNames(Set.of(fields))
                    .build());
        }

        private ExpressionEvaluation singleValued(String reference, String value) {
            return candidate -> candidate.equals(reference) ? Optional.of(value) : Optional.empty();
        }

        @Test
        void givenAbsoluteTemplate_whenApplied_thenGeneratesTheIriUnchanged() {
            var subjectMap = CarmlSubjectMap.builder()
                    .template(TemplateParser.getInstance().parse("http://ex.org/person/{id}"))
                    .build();
            var generator = rdfTermGeneratorFactory.getSubjectGenerator(subjectMap);

            var terms = generator.apply(singleValued("id", "1"), reference -> Optional.empty());

            assertThat(terms).containsExactly(RdfMappedValue.of(iri("http://ex.org/person/1")));
        }

        @Test
        void givenAbsoluteTemplate_whenValueIsAstral_thenGeneratesTheIriContainingIt() {
            // Pinned end to end rather than only on the encoder: an astral code point used to be
            // truncated to its low 16 bits, so this rendered http://ex.org/<U+F600> and the
            // validating chain threw. The equivalence sweep cannot pin this — both of its arms
            // encode with the same live encoder, so an encoder regression moves them together.
            var grinningFace = Character.toString(0x1F600);
            var subjectMap = CarmlSubjectMap.builder()
                    .template(TemplateParser.getInstance().parse("http://ex.org/{id}"))
                    .build();
            var generator = rdfTermGeneratorFactory.getSubjectGenerator(subjectMap);

            var terms = generator.apply(singleValued("id", grinningFace), reference -> Optional.empty());

            assertThat(terms).hasSize(1);
            assertThat(terms.get(0).getValue().stringValue()).isEqualTo("http://ex.org/" + grinningFace);
        }

        @Test
        void givenAbsoluteTemplate_whenOneOfSeveralValuesIsEmpty_thenGeneratesAnIriForEach() {
            // Multi-valued and present-but-empty are each covered alone; combined, the empty value
            // renders a term too rather than suppressing the row.
            var subjectMap = CarmlSubjectMap.builder()
                    .template(TemplateParser.getInstance().parse("http://ex.org/item/{id}"))
                    .build();
            var generator = rdfTermGeneratorFactory.getSubjectGenerator(subjectMap);

            var terms = generator.apply(
                    reference -> reference.equals("id") ? Optional.of(List.of("1", "", "3")) : Optional.empty(),
                    reference -> Optional.empty());

            assertThat(terms)
                    .containsExactly(
                            RdfMappedValue.of(iri("http://ex.org/item/1")),
                            RdfMappedValue.of(iri("http://ex.org/item/")),
                            RdfMappedValue.of(iri("http://ex.org/item/3")));
        }

        @Test
        void givenExpressionAdaptedTemplate_whenApplied_thenClassifiesAndGeneratesOnAdaptedNames() {
            // Gather members and joinless RefObjectMap joins reach the classifier through
            // applyExpressionAdapter, which rewrites the expression names first. The classification
            // must be made against the adapted template, and the row read with the adapted names.
            var subjectMap = CarmlSubjectMap.builder()
                    .template(TemplateParser.getInstance().parse("http://ex.org/person/{id}"))
                    .build()
                    .applyExpressionAdapter(expression -> "parent_" + expression);
            var generator = rdfTermGeneratorFactory.getSubjectGenerator(subjectMap);

            var terms = generator.apply(singleValued("parent_id", "7"), reference -> Optional.empty());

            assertThat(terms).containsExactly(RdfMappedValue.of(iri("http://ex.org/person/7")));
        }

        @Test
        void givenExpressionAdaptedTemplate_whenAdaptedNameIsIriSafe_thenStillBypassesTheFastPath() {
            // The iri-safe check is made on whatever names the adapted template carries, so a field
            // declared iri-safe under its adapted name must still keep full validation.
            var subjectMap = CarmlSubjectMap.builder()
                    .template(TemplateParser.getInstance().parse("http://ex.org/{city}"))
                    .build()
                    .applyExpressionAdapter(expression -> "parent_" + expression);

            assertThat(IriTermStrategy.classify(subjectMap, iri("http://example.org/"), Set.of("parent_city")))
                    .isEqualTo(IriTermStrategy.VALIDATE);
            assertThat(IriTermStrategy.classify(subjectMap, iri("http://example.org/"), Set.of("city")))
                    .isEqualTo(IriTermStrategy.ABSOLUTE);
        }

        @Test
        void givenExpressionAdaptedTemplate_whenUnadaptedNameIsIriSafe_thenValueIsStillEncoded() {
            // The soundness question behind the case above. Claiming the template is only safe
            // because the classifier and the value transform resolve the iri-safe bypass against the
            // same — adapted — names. If the classifier read the adapted name while the transform
            // still matched the original, the fast path would be handed a raw, unencoded value.
            var subjectMap = CarmlSubjectMap.builder()
                    .template(TemplateParser.getInstance().parse("http://ex.org/{city}"))
                    .build()
                    .applyExpressionAdapter(expression -> "parent_" + expression);
            var generator = factoryWithIriSafeFields("city").getSubjectGenerator(subjectMap);

            var terms = generator.apply(singleValued("parent_city", "New York"), reference -> Optional.empty());

            assertThat(terms).containsExactly(RdfMappedValue.of(iri("http://ex.org/New%20York")));
        }

        @Test
        void givenAbsoluteTemplate_whenValueNeedsEncoding_thenGeneratesTheEncodedIri() {
            var subjectMap = CarmlSubjectMap.builder()
                    .template(TemplateParser.getInstance().parse("http://ex.org/{name}"))
                    .build();
            var generator = rdfTermGeneratorFactory.getSubjectGenerator(subjectMap);

            var terms = generator.apply(singleValued("name", "Emily Smith"), reference -> Optional.empty());

            assertThat(terms).containsExactly(RdfMappedValue.of(iri("http://ex.org/Emily%20Smith")));
        }

        @Test
        void givenRelativeTemplate_whenApplied_thenPrependsTheBaseIri() {
            var subjectMap = CarmlSubjectMap.builder()
                    .template(TemplateParser.getInstance().parse("person/{id}"))
                    .build();
            var generator = rdfTermGeneratorFactory.getSubjectGenerator(subjectMap);

            var terms = generator.apply(singleValued("id", "1"), reference -> Optional.empty());

            assertThat(terms).containsExactly(RdfMappedValue.of(iri("http://example.org/person/1")));
        }

        @Test
        void givenUriTermType_whenApplied_thenGeneratesTheUriEncodedIri() {
            var subjectMap = CarmlSubjectMap.builder()
                    .template(TemplateParser.getInstance().parse("http://ex.org/{name}"))
                    .termType(URI)
                    .build();
            var generator = rdfTermGeneratorFactory.getSubjectGenerator(subjectMap);

            var terms = generator.apply(singleValued("name", "Zoë"), reference -> Optional.empty());

            assertThat(terms).containsExactly(RdfMappedValue.of(iri("http://ex.org/Zo%C3%AB")));
        }

        @Test
        void givenTemplatedGraphMap_whenApplied_thenGeneratesTheIri() {
            var graphMap = CarmlGraphMap.builder()
                    .template(TemplateParser.getInstance().parse("http://ex.org/graph/{tenant}"))
                    .build();
            var generator = rdfTermGeneratorFactory.getGraphGenerator(graphMap);

            var terms = generator.apply(singleValued("tenant", "acme"), reference -> Optional.empty());

            assertThat(terms).containsExactly(RdfMappedValue.of(iri("http://ex.org/graph/acme")));
        }

        @Test
        void givenTemplatedIriObjectMap_whenApplied_thenGeneratesTheIri() {
            var objectMap = CarmlObjectMap.builder()
                    .template(TemplateParser.getInstance().parse("http://ex.org/{id}"))
                    .termType(TermType.IRI)
                    .build();
            var generator = rdfTermGeneratorFactory.getObjectGenerator(objectMap);

            var terms = generator.apply(singleValued("id", "1"), reference -> Optional.empty());

            assertThat(terms).containsExactly(RdfMappedValue.of(iri("http://ex.org/1")));
        }

        @Test
        void givenInvalidAbsoluteSkeleton_whenApplied_thenThrowsWithTheSameMessage() {
            // The space is in the template's own text, so the encoder never sees it and no row can
            // make this template valid.
            var subjectMap = CarmlSubjectMap.builder()
                    .template(TemplateParser.getInstance().parse("http://ex.org/a b/{id}"))
                    .build();
            var generator = rdfTermGeneratorFactory.getSubjectGenerator(subjectMap);
            var row = singleValued("id", "1");
            DatatypeMapper noDatatype = reference -> Optional.empty();

            assertThatThrownBy(() -> generator.apply(row, noDatatype))
                    .isInstanceOf(TermGeneratorFactoryException.class)
                    .hasMessage(CANNOT_GENERATE.formatted("http://ex.org/a b/1"));
        }

        @Test
        void givenRelativeTemplateThatCannotBeAbsolutized_whenApplied_thenThrowsWithTheSameMessage() {
            var subjectMap = CarmlSubjectMap.builder()
                    .template(TemplateParser.getInstance().parse("%{id}"))
                    .build();
            var generator = rdfTermGeneratorFactory.getSubjectGenerator(subjectMap);
            var row = singleValued("id", "1");
            DatatypeMapper noDatatype = reference -> Optional.empty();

            assertThatThrownBy(() -> generator.apply(row, noDatatype))
                    .isInstanceOf(TermGeneratorFactoryException.class)
                    .hasMessage(CANNOT_GENERATE.formatted("%1"));
        }

        @Test
        void givenIriSafeFieldWithUnsafeValue_whenApplied_thenThrowsWithTheSameMessage() {
            // A declared-IRI-safe field bypasses the encoder, so its raw value can still break the
            // IRI. That is exactly why such templates stay on the validating path.
            var factory = factoryWithIriSafeFields("id");
            var subjectMap = CarmlSubjectMap.builder()
                    .template(TemplateParser.getInstance().parse("http://ex.org/{id}"))
                    .build();
            var generator = factory.getSubjectGenerator(subjectMap);
            DatatypeMapper noDatatype = reference -> Optional.empty();

            for (var unsafe : List.of("%GG", "a]b", "a b")) {
                var row = singleValued("id", unsafe);
                assertThatThrownBy(() -> generator.apply(row, noDatatype))
                        .as("iri-safe field carrying [%s]", unsafe)
                        .isInstanceOf(TermGeneratorFactoryException.class)
                        .hasMessage(CANNOT_GENERATE.formatted("http://ex.org/" + unsafe));
            }
        }

        @Test
        void givenIriSafeFieldWithSafeValue_whenApplied_thenGeneratesTheIriUnchanged() {
            var factory = factoryWithIriSafeFields("id");
            var subjectMap = CarmlSubjectMap.builder()
                    .template(TemplateParser.getInstance().parse("http://ex.org/{id}"))
                    .build();
            var generator = factory.getSubjectGenerator(subjectMap);

            var terms = generator.apply(singleValued("id", "New%20York"), reference -> Optional.empty());

            assertThat(terms).containsExactly(RdfMappedValue.of(iri("http://ex.org/New%20York")));
        }

        @Test
        void givenUnsafeIriTermType_whenApplied_thenStillBypassesValidation() {
            var absolute = CarmlSubjectMap.builder()
                    .template(TemplateParser.getInstance().parse("http://ex.org/{name}"))
                    .termType(UNSAFE_IRI)
                    .build();
            var relative = CarmlSubjectMap.builder()
                    .template(TemplateParser.getInstance().parse("{name}"))
                    .termType(UNSAFE_IRI)
                    .build();
            var row = singleValued("name", "Emily Smith");
            DatatypeMapper noDatatype = reference -> Optional.empty();

            assertThat(rdfTermGeneratorFactory.getSubjectGenerator(absolute).apply(row, noDatatype))
                    .containsExactly(
                            RdfMappedValue.of(SimpleValueFactory.getInstance().createIRI("http://ex.org/Emily Smith")));
            assertThat(rdfTermGeneratorFactory.getSubjectGenerator(relative).apply(row, noDatatype))
                    .containsExactly(RdfMappedValue.of(
                            SimpleValueFactory.getInstance().createIRI("http://example.org/Emily Smith")));
        }

        @Test
        void givenConstantWithCondition_whenApplied_thenStillGatedPerRow() {
            var functionRegistry = FunctionRegistry.create();
            functionRegistry.registerAll(new BuiltInFunctionProvider());
            var factory = RdfTermGeneratorFactory.of(RdfTermGeneratorConfig.builder()
                    .baseIri(iri("http://example.org/"))
                    .valueFactory(SimpleValueFactory.getInstance())
                    .normalizationForm(Normalizer.Form.NFC)
                    .functionRegistry(functionRegistry)
                    .build());
            var predicateMap = CarmlPredicateMap.builder()
                    .constant(iri("http://ex.org/p"))
                    .conditions(
                            Set.of(CarmlCondition.builder().isNotNull("gate").build()))
                    .build();
            var generator = factory.getPredicateGenerator(predicateMap);
            DatatypeMapper noDatatype = reference -> Optional.empty();

            var gateOpen = generator.apply(singleValued("gate", "yes"), noDatatype);
            var gateShut = generator.apply(reference -> Optional.empty(), noDatatype);

            assertThat(gateOpen).containsExactly(RdfMappedValue.of(iri("http://ex.org/p")));
            assertThat(gateShut).isEmpty();
        }

        @Test
        void givenMultiValuedTemplateExpression_whenApplied_thenGeneratesEveryIri() {
            var subjectMap = CarmlSubjectMap.builder()
                    .template(TemplateParser.getInstance().parse("http://ex.org/{id}"))
                    .build();
            var relativeMap = CarmlSubjectMap.builder()
                    .template(TemplateParser.getInstance().parse("person/{id}"))
                    .build();
            ExpressionEvaluation row = reference -> Optional.of(List.of("1", "two three"));
            DatatypeMapper noDatatype = reference -> Optional.empty();

            assertThat(rdfTermGeneratorFactory.getSubjectGenerator(subjectMap).apply(row, noDatatype))
                    .containsExactly(
                            RdfMappedValue.of(iri("http://ex.org/1")),
                            RdfMappedValue.of(iri("http://ex.org/two%20three")));
            assertThat(rdfTermGeneratorFactory.getSubjectGenerator(relativeMap).apply(row, noDatatype))
                    .containsExactly(
                            RdfMappedValue.of(iri("http://example.org/person/1")),
                            RdfMappedValue.of(iri("http://example.org/person/two%20three")));
        }

        @Test
        void givenEmptyValuedTemplateExpression_whenApplied_thenBehavesAsBefore() {
            var subjectMap = CarmlSubjectMap.builder()
                    .template(TemplateParser.getInstance().parse("http://ex.org/{id}"))
                    .build();
            var generator = rdfTermGeneratorFactory.getSubjectGenerator(subjectMap);
            DatatypeMapper noDatatype = reference -> Optional.empty();

            // No values at all suppresses the term; a present but empty value renders the skeleton.
            assertThat(generator.apply(reference -> Optional.of(List.of()), noDatatype))
                    .isEmpty();
            assertThat(generator.apply(singleValued("id", ""), noDatatype))
                    .containsExactly(RdfMappedValue.of(iri("http://ex.org/")));
        }
    }

    @Test
    void givenConstantPredicateMap_whenAppliedTwice_thenReturnsSameListInstance() {
        var predicateMap = CarmlPredicateMap.builder()
                .constant(iri("http://example.org/predicate"))
                .build();
        var generator = rdfTermGeneratorFactory.getPredicateGenerator(predicateMap);

        var result1 = generator.apply(expressionEvaluation, datatypeMapper);
        var result2 = generator.apply(expressionEvaluation, datatypeMapper);

        assertThat(result1).isSameAs(result2);
    }

    @Test
    void givenMergeableGatherMap_whenGetObjectGenerator_thenReturnsNonStreamingGenerator() {
        // Given — a gather map with its own reference produces a non-empty
        // expressionMapExpressionSet, which marks it mergeable. Mergeable gather maps must NOT be
        // wrapped in a StreamingTermGenerator: the streaming path in RdfPredicateObjectMapper rejects
        // mergeable-with-graphs at runtime, so eager wrapping is the only safe choice here.
        var gathered = CarmlObjectMap.builder().reference("$.items.*").build();
        var mergeableGather = CarmlObjectMap.builder()
                .reference("$.head")
                .gatherAs(RDF.LIST)
                .strategy(Rdf.Rml.cartesianProduct)
                .gathers(List.of(gathered))
                .build();

        // When
        var generator = rdfTermGeneratorFactory.getObjectGenerator(mergeableGather);

        // Then
        assertThat(generator).isNotInstanceOf(StreamingTermGenerator.class);
    }

    @Test
    void givenNonMergeableGatherMap_whenGetObjectGenerator_thenReturnsStreamingGenerator() {
        // Given — a gather map with no expression-yielding fields of its own (no reference,
        // template, function) has an empty expressionMapExpressionSet, so it is non-mergeable.
        // Such gather maps benefit from streaming emission: the cartesian-product cardinality
        // can dwarf available heap when materialized eagerly.
        var gathered = CarmlObjectMap.builder().reference("$.items.*").build();
        var nonMergeableGather = CarmlObjectMap.builder()
                .gatherAs(RDF.LIST)
                .strategy(Rdf.Rml.cartesianProduct)
                .gathers(List.of(gathered))
                .build();

        // When
        var generator = rdfTermGeneratorFactory.getObjectGenerator(nonMergeableGather);

        // Then
        assertThat(generator).isInstanceOf(StreamingTermGenerator.class);
    }
}
