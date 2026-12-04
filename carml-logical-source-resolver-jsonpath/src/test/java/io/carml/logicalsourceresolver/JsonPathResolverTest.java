package io.carml.logicalsourceresolver;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.params.provider.Arguments.arguments;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.carml.logicalsourceresolver.LogicalSourceResolver.LogicalSourceResolverFactory;
import io.carml.model.JsonPathReferenceFormulation;
import io.carml.model.LogicalSource;
import io.carml.model.impl.CarmlFilePath;
import io.carml.model.impl.CarmlLogicalSource;
import io.carml.util.TypeRef;
import io.carml.vocab.Rdf.Rml;
import java.io.BufferedInputStream;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import org.apache.commons.io.IOUtils;
import org.eclipse.rdf4j.model.vocabulary.XSD;
import org.jspecify.annotations.NonNull;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import reactor.core.publisher.Flux;
import reactor.test.StepVerifier;

class JsonPathResolverTest {

    private static final JsonPathReferenceFormulation JSON_PATH = JsonPathReferenceFormulation.builder()
            .id(Rml.JsonPath.stringValue())
            .build();

    InputStream inputStream;

    private LogicalSourceResolverFactory<JsonNode> jsonPathResolverFactory;

    @BeforeEach
    void init() {
        jsonPathResolverFactory = JsonPathResolver.factory();
    }

    @Test
    void givenRecordResolver_whenSuppliedResolvedSourceUnsupported_thenThrowException() {
        // Given
        var foodSource = CarmlLogicalSource.builder()
                .id("food")
                .source(CarmlFilePath.of("food.json"))
                .iterator("$.food[*]")
                .referenceFormulation(JSON_PATH)
                .build();

        var countrySource = CarmlLogicalSource.builder()
                .id("country")
                .source(CarmlFilePath.of("food.json"))
                .iterator("$.food[*].countryOfOrigin")
                .referenceFormulation(JSON_PATH)
                .build();

        var resolvedSource = ResolvedSource.of("food.json", new TypeRef<>() {});
        var jsonPathResolver = jsonPathResolverFactory.apply(foodSource.getSource());
        var recordResolver = jsonPathResolver.getLogicalSourceRecords(Set.of(foodSource, countrySource));

        // When
        var exception = assertThrows(LogicalSourceResolverException.class, () -> recordResolver.apply(resolvedSource));

        // Then
        assertThat(exception.getMessage()).startsWith("Unsupported source object provided for logical sources:");
    }

    @Test
    void givenRecordResolverAndLogicalSources_whenGetRecordResolver_thenReturnSourceFluxWithMatchingObjects() {
        // Given
        var foodSource = CarmlLogicalSource.builder()
                .source(CarmlFilePath.of("food.json"))
                .iterator("$.food[*]")
                .referenceFormulation(JSON_PATH)
                .build();

        var countrySource = CarmlLogicalSource.builder()
                .source(CarmlFilePath.of("food.json"))
                .iterator("$.food[*].countryOfOrigin")
                .referenceFormulation(JSON_PATH)
                .build();

        inputStream = JsonPathResolverTest.class.getResourceAsStream("food.json");
        var resolvedSource = ResolvedSource.of(inputStream, new TypeRef<>() {});
        var jsonPathResolver = jsonPathResolverFactory.apply(foodSource.getSource());

        // When
        var recordResolver = jsonPathResolver.getLogicalSourceRecords(Set.of(foodSource, countrySource));
        Flux<Object> records = recordResolver
                .apply(resolvedSource)
                .flatMap(logicalSourceRecord -> stringFlux(logicalSourceRecord.getSourceRecord()));

        // Then
        StepVerifier.create(records).expectNextCount(18).verifyComplete();
    }

    @Test
    void givenRecordResolverAndLogicalSources_whenGetRecordResolverTwice_thenReturnSourceFluxWithMatchingObjects() {
        // Given
        var foodSource = CarmlLogicalSource.builder()
                .source(CarmlFilePath.of("food.json"))
                .iterator("$.food[*]")
                .referenceFormulation(JSON_PATH)
                .build();

        var countrySource = CarmlLogicalSource.builder()
                .source(CarmlFilePath.of("food.json"))
                .iterator("$.food[*].countryOfOrigin")
                .referenceFormulation(JSON_PATH)
                .build();

        inputStream = JsonPathResolverTest.class.getResourceAsStream("food.json");
        var resolvedSource = ResolvedSource.of(inputStream, new TypeRef<>() {});
        var jsonPathResolver = jsonPathResolverFactory.apply(foodSource.getSource());

        // When
        var recordResolver = jsonPathResolver.getLogicalSourceRecords(Set.of(foodSource, countrySource));
        Flux<Object> records = recordResolver
                .apply(resolvedSource)
                .flatMap(logicalSourceRecord -> stringFlux(logicalSourceRecord.getSourceRecord()));

        // Then
        StepVerifier.create(records).expectNextCount(18).verifyComplete();

        // Given
        var foodSource2 = CarmlLogicalSource.builder()
                .source(CarmlFilePath.of("food.json"))
                .iterator("$.food[*]")
                .referenceFormulation(JSON_PATH)
                .build();

        var countrySource2 = CarmlLogicalSource.builder()
                .source(CarmlFilePath.of("food.json"))
                .iterator("$.food[*].countryOfOrigin")
                .referenceFormulation(JSON_PATH)
                .build();

        inputStream = JsonPathResolverTest.class.getResourceAsStream("food.json");
        var resolvedSource2 = ResolvedSource.of(inputStream, new TypeRef<>() {});

        // When
        var recordResolver2 = jsonPathResolver.getLogicalSourceRecords(Set.of(foodSource2, countrySource2));
        Flux<Object> records2 = recordResolver2
                .apply(resolvedSource2)
                .flatMap(logicalSourceRecord -> stringFlux(logicalSourceRecord.getSourceRecord()));

        // Then
        StepVerifier.create(records2).expectNextCount(18).verifyComplete();
    }

    private Flux<String> stringFlux(Object object) {
        return Flux.merge(Flux.just("a" + object), Flux.just("b" + object), Flux.just("c" + object));
    }

    @Test
    void givenCompletedLogicalSourceRecordResolver_whenRequest_thenComplete() {
        // Given
        var foodSource = CarmlLogicalSource.builder()
                .source(CarmlFilePath.of("food.json"))
                .iterator("$.food[*]")
                .referenceFormulation(JSON_PATH)
                .build();

        var countrySource = CarmlLogicalSource.builder()
                .source(CarmlFilePath.of("food.json"))
                .iterator("$.food[*].countryOfOrigin")
                .referenceFormulation(JSON_PATH)
                .build();

        inputStream = JsonPathResolverTest.class.getResourceAsStream("food.json");
        var resolvedSource = ResolvedSource.of(inputStream, new TypeRef<>() {});

        var jsonPathResolver = jsonPathResolverFactory.apply(foodSource.getSource());
        var recordResolver = jsonPathResolver.getLogicalSourceRecords(Set.of(foodSource, countrySource));
        var items = recordResolver.apply(resolvedSource);

        // When
        var allRecordsGenerated = StepVerifier.create(items, 6).expectNextCount(6);

        // Then
        allRecordsGenerated.thenRequest(1).expectNextCount(0).verifyComplete();
    }

    @Test
    void givenJsonPathResolverWithSmallBufferSize_whenGetRecordResolver_thenReturnSourceFluxWithMatchingObjects() {
        // Given
        var foodSource = CarmlLogicalSource.builder()
                .source(CarmlFilePath.of("food.json"))
                .iterator("$.food[*]")
                .referenceFormulation(JSON_PATH)
                .build();

        var countrySource = CarmlLogicalSource.builder()
                .source(CarmlFilePath.of("food.json"))
                .iterator("$.food[*].countryOfOrigin")
                .referenceFormulation(JSON_PATH)
                .build();

        inputStream = JsonPathResolverTest.class.getResourceAsStream("food.json");
        var resolvedSource = ResolvedSource.of(inputStream, new TypeRef<>() {});

        var factory = JsonPathResolver.factory(200);
        var jsonPathResolver = factory.apply(foodSource.getSource());
        var recordResolver = jsonPathResolver.getLogicalSourceRecords(Set.of(foodSource, countrySource));

        // When
        var items = recordResolver.apply(resolvedSource);

        // Then
        StepVerifier.create(items, 1)
                .expectNextCount(1)
                .thenAwait(Duration.ofMillis(100))
                .thenRequest(1)
                .expectNextCount(1)
                .thenAwait(Duration.ofMillis(100))
                .thenRequest(1)
                .expectNextCount(1)
                .thenAwait(Duration.ofMillis(100))
                .thenRequest(1)
                .expectNextCount(1)
                .thenAwait(Duration.ofMillis(100))
                .thenRequest(1)
                .expectNextCount(1)
                .thenAwait(Duration.ofMillis(100))
                .thenRequest(1)
                .expectNextCount(1)
                .verifyComplete();
    }

    @Test
    void givenInputStreamWithAvailable0_whenGetRecordResolver_thenReturnSourceFluxWithMatchingObjects() {
        // Given
        var foodSource = CarmlLogicalSource.builder()
                .source(CarmlFilePath.of(""))
                .iterator("$.food[*]")
                .referenceFormulation(JSON_PATH)
                .build();

        inputStream =
                new BufferedInputStream(
                        Objects.requireNonNull(JsonPathResolverTest.class.getResourceAsStream("food.json"))) {
                    @Override
                    public synchronized int available() {
                        return 0;
                    }
                };

        var resolvedSource = ResolvedSource.of(inputStream, new TypeRef<>() {});
        var factory = JsonPathResolver.factory(200);
        var jsonPathResolver = factory.apply(foodSource.getSource());
        var recordResolver = jsonPathResolver.getLogicalSourceRecords(Set.of(foodSource));

        // When
        var items = recordResolver.apply(resolvedSource);

        // Then
        StepVerifier.create(items, 1)
                .expectNextCount(1)
                .thenAwait(Duration.ofMillis(100))
                .thenRequest(1)
                .expectNextCount(1)
                .thenAwait(Duration.ofMillis(100))
                .thenRequest(1)
                .expectNextCount(1)
                .verifyComplete();
    }

    @Test
    void givenJsonPathResolverAndProvidedRecord_whenGetRecordResolver_thenReturnSourceFluxWithMatchingObjects()
            throws IOException {
        // Given
        var foodSource = CarmlLogicalSource.builder()
                .source(CarmlFilePath.of("food.json"))
                .iterator("$.food[*]")
                .referenceFormulation(JSON_PATH)
                .build();

        var countrySource = CarmlLogicalSource.builder()
                .source(CarmlFilePath.of("food.json"))
                .iterator("$.food[*].countryOfOrigin")
                .referenceFormulation(JSON_PATH)
                .build();

        var rec = new ObjectMapper().readTree(JsonPathResolverTest.class.getResourceAsStream("food.json"));
        var resolvedSource = ResolvedSource.of(rec, new TypeRef<>() {});

        var jsonPathResolver = jsonPathResolverFactory.apply(foodSource.getSource());

        var recordResolver = jsonPathResolver.getLogicalSourceRecords(Set.of(foodSource, countrySource));

        // When
        var items = recordResolver.apply(resolvedSource);

        // Then
        StepVerifier.create(items, 1)
                .expectNextCount(1)
                .thenAwait(Duration.ofMillis(100))
                .thenRequest(1)
                .expectNextCount(1)
                .thenAwait(Duration.ofMillis(100))
                .thenRequest(1)
                .expectNextCount(1)
                .thenAwait(Duration.ofMillis(100))
                .thenRequest(1)
                .expectNextCount(1)
                .thenAwait(Duration.ofMillis(100))
                .thenRequest(1)
                .expectNextCount(1)
                .thenAwait(Duration.ofMillis(100))
                .thenRequest(1)
                .expectNextCount(1)
                .verifyComplete();
    }

    @Test
    void givenLogicalSourceWithoutIterator_whenGetRecordResolver_thenReturnsSingleRootNodeRecord() {
        // Per RML I/O spec, JSONPath sources without an explicit rml:iterator default to "$"
        // (the root JSON node) — equivalent to an explicit iterator("$").
        var rootSource = CarmlLogicalSource.builder()
                .source(CarmlFilePath.of("food.json"))
                .referenceFormulation(JSON_PATH)
                .build();

        Map<String, Object> waffles = Map.of("name", "Belgian Waffles", "countryOfOrigin", "Belgium");

        var rec = new ObjectMapper().valueToTree(waffles);
        var resolvedSource = ResolvedSource.of(rec, new TypeRef<>() {});

        var jsonPathResolver = jsonPathResolverFactory.apply(rootSource.getSource());

        // When
        var recordResolver = jsonPathResolver.getLogicalSourceRecords(Set.of(rootSource));
        var records = recordResolver.apply(resolvedSource);

        // Then
        StepVerifier.create(records)
                .expectNextMatches(logicalSourceRecord ->
                        logicalSourceRecord.getSourceRecord().equals(rec))
                .verifyComplete();
    }

    @Test
    void givenRecordResolverWithProvidedRecord_whenGetRecordResolver_thenReturnSourceFluxWithRecord() {
        // Given
        var foodSource = CarmlLogicalSource.builder()
                .source(CarmlFilePath.of("food.json"))
                .iterator("$")
                .referenceFormulation(JSON_PATH)
                .build();

        Map<String, Object> waffles = Map.of("name", "Belgian Waffles", "countryOfOrigin", "Belgium");

        var rec = new ObjectMapper().valueToTree(waffles);
        var resolvedSource = ResolvedSource.of(rec, new TypeRef<>() {});

        var jsonPathResolver = jsonPathResolverFactory.apply(foodSource.getSource());

        // When
        var recordResolver = jsonPathResolver.getLogicalSourceRecords(Set.of(foodSource));
        var records = recordResolver.apply(resolvedSource);

        // Then
        StepVerifier.create(records)
                .expectNextMatches(logicalSourceRecord ->
                        logicalSourceRecord.getSourceRecord().equals(rec))
                .verifyComplete();
    }

    @Test
    void givenProvidedRecordAndSingleValueIterator_whenGetRecordResolver_thenReturnSourceFluxWithRecord() {
        // Given
        var foodSource = CarmlLogicalSource.builder()
                .source(CarmlFilePath.of("food.json"))
                .iterator("$.name")
                .referenceFormulation(JSON_PATH)
                .build();

        Map<String, Object> waffles = Map.of("name", "Belgian Waffles", "countryOfOrigin", "Belgium");

        var rec = new ObjectMapper().valueToTree(waffles);
        var resolvedSource = ResolvedSource.of(rec, new TypeRef<>() {});

        var jsonPathResolver = jsonPathResolverFactory.apply(foodSource.getSource());

        // When
        var recordResolver = jsonPathResolver.getLogicalSourceRecords(Set.of(foodSource));
        var records = recordResolver.apply(resolvedSource);

        // Then
        StepVerifier.create(records)
                .expectNextMatches(logicalSourceRecord ->
                        logicalSourceRecord.getSourceRecord().equals(new ObjectMapper().valueToTree("Belgian Waffles")))
                .verifyComplete();
    }

    @Test
    void givenProvidedRecordAndNonResolvingIterator_whenGetRecordResolver_thenReturnSourceFluxWithRecord() {
        // Given
        var nonResolvingSource = CarmlLogicalSource.builder()
                .source(CarmlFilePath.of("food.json"))
                .iterator("$.foo")
                .referenceFormulation(JSON_PATH)
                .build();

        Map<String, Object> waffles = Map.of("name", "Belgian Waffles", "countryOfOrigin", "Belgium");

        var rec = new ObjectMapper().valueToTree(waffles);
        var resolvedSource = ResolvedSource.of(rec, new TypeRef<>() {});

        var jsonPathResolver = jsonPathResolverFactory.apply(nonResolvingSource.getSource());

        // When
        var recordResolver = jsonPathResolver.getLogicalSourceRecords(Set.of(nonResolvingSource));
        var records = recordResolver.apply(resolvedSource);

        // Then
        StepVerifier.create(records).expectNextCount(0).verifyComplete();
    }

    static Stream<Arguments> invalidExpressionCases() {
        return Stream.of(
                // definite path returning an array should throw
                arguments("$.food", "JSONPath expression '$.food' evaluated to an array"),
                // $$$$: caught by Jayway's InvalidPathException
                arguments("$$$$", "Invalid JSONPath expression: $$$$"),
                // mimics RMLIOREGTC0002c: expression with semicolons that Jayway silently accepts; caught by
                // containsInvalidBareNameChars validation (Jayway would return null, not throw)
                arguments("Dhkef;esfkdleshfjdls;fk", "Invalid JSONPath expression: Dhkef;esfkdleshfjdls;fk"));
    }

    @ParameterizedTest
    @MethodSource("invalidExpressionCases")
    void givenInvalidExpression_whenEvaluateExpression_thenThrowLogicalSourceResolverException(
            String expression, String expectedMessagePrefix) throws IOException {
        // Given
        var foodSource = CarmlLogicalSource.builder()
                .source(CarmlFilePath.of("food.json"))
                .iterator("$")
                .referenceFormulation(JSON_PATH)
                .build();

        var food = IOUtils.toString(
                Objects.requireNonNull(JsonPathResolverTest.class.getResourceAsStream("food.json")),
                StandardCharsets.UTF_8);
        var objectMapper = new ObjectMapper();

        var jsonPathResolver = jsonPathResolverFactory.apply(foodSource.getSource());

        var expressionEvaluationFactory = jsonPathResolver.getExpressionEvaluationFactory();
        var expressionEvaluation = expressionEvaluationFactory.apply(objectMapper.readTree(food));

        // When / Then
        var exception =
                assertThrows(LogicalSourceResolverException.class, () -> expressionEvaluation.apply(expression));
        assertThat(exception.getMessage()).startsWith(expectedMessagePrefix);
    }

    @Test
    void givenUnresolvableJsonPath_whenSourceFluxApplied_shouldReturnEmptyFlux() {
        // Given
        var foodSource = CarmlLogicalSource.builder()
                .source(CarmlFilePath.of("food.json"))
                .iterator("$.foo")
                .referenceFormulation(JSON_PATH)
                .build();

        var jsonPathResolver = jsonPathResolverFactory.apply(foodSource.getSource());

        var recordResolver = jsonPathResolver.getLogicalSourceRecords(Set.of(foodSource));
        inputStream = JsonPathResolverTest.class.getResourceAsStream("food.json");
        var resolvedSource = ResolvedSource.of(inputStream, new TypeRef<>() {});

        // When
        var items = recordResolver.apply(resolvedSource);

        // Then
        StepVerifier.create(items).verifyComplete();
    }

    @Test
    void givenInvalidJsonPath_whenSourceFluxApplied_shouldThrowException() {
        // Given
        LogicalSource foodSource = CarmlLogicalSource.builder()
                .source(CarmlFilePath.of("food.json"))
                .iterator("$.foo[invalid]")
                .referenceFormulation(JSON_PATH)
                .build();

        var jsonPathResolver = jsonPathResolverFactory.apply(foodSource.getSource());

        var recordResolver = jsonPathResolver.getLogicalSourceRecords(Set.of(foodSource));
        inputStream = JsonPathResolverTest.class.getResourceAsStream("food.json");
        var resolvedSource = ResolvedSource.of(inputStream, new TypeRef<>() {});

        // When
        var items = recordResolver.apply(resolvedSource);

        // Then
        StepVerifier.create(items)
                .expectErrorMatches(throwable ->
                        throwable.getMessage().equals("An exception occurred while parsing expression: $.foo[invalid]"))
                .verify();
    }

    @Test
    void givenDatatypeMapperFactory_whenIntegerField_thenReturnXsdInteger() {
        // Given
        var datatypeMapper =
                createDatatypeMapper(new ObjectMapper().createObjectNode().put("val", 42));

        // When / Then
        assertThat(datatypeMapper.apply("$.val")).isEqualTo(Optional.of(XSD.INTEGER));
    }

    @Test
    void givenDatatypeMapperFactory_whenDoubleField_thenReturnXsdDouble() {
        // Given
        var datatypeMapper =
                createDatatypeMapper(new ObjectMapper().createObjectNode().put("val", 3.14));

        // When / Then
        assertThat(datatypeMapper.apply("$.val")).isEqualTo(Optional.of(XSD.DOUBLE));
    }

    @Test
    void givenDatatypeMapperFactory_whenBooleanField_thenReturnXsdBoolean() {
        // Given
        var datatypeMapper =
                createDatatypeMapper(new ObjectMapper().createObjectNode().put("val", true));

        // When / Then
        assertThat(datatypeMapper.apply("$.val")).isEqualTo(Optional.of(XSD.BOOLEAN));
    }

    @Test
    void givenDatatypeMapperFactory_whenStringField_thenReturnEmpty() {
        // Given
        var datatypeMapper =
                createDatatypeMapper(new ObjectMapper().createObjectNode().put("val", "hello"));

        // When / Then
        assertThat(datatypeMapper.apply("$.val")).isEmpty();
    }

    @Test
    void givenDatatypeMapperFactory_whenExpressionResolvesToNull_thenReturnEmpty() {
        // Given
        var datatypeMapper =
                createDatatypeMapper(new ObjectMapper().createObjectNode().putNull("nullField"));

        // When / Then
        assertThat(datatypeMapper.apply("$.nullField")).isEmpty();
    }

    @Test
    void givenDatatypeMapperFactory_whenExpressionDoesNotResolve_thenReturnEmpty() {
        // Given
        var datatypeMapper =
                createDatatypeMapper(new ObjectMapper().createObjectNode().put("name", "test"));

        // When / Then
        assertThat(datatypeMapper.apply("$.nonExistent")).isEmpty();
    }

    @Test
    void givenDatatypeMapperFactory_whenExpressionResolvesToArray_thenReturnFirstNonNullElementDatatype() {
        // Given
        var objectMapper = new ObjectMapper();
        var arrayNode = objectMapper.createArrayNode().add(10).add(20);
        var datatypeMapper =
                createDatatypeMapper(objectMapper.createObjectNode().set("numbers", arrayNode));

        // When / Then
        assertThat(datatypeMapper.apply("$.numbers")).isEqualTo(Optional.of(XSD.INTEGER));
    }

    @Test
    void givenDatatypeMapperFactory_whenArrayWithLeadingNulls_thenReturnFirstNonNullElementDatatype() {
        // Given
        var objectMapper = new ObjectMapper();
        var arrayNode = objectMapper.createArrayNode().addNull().addNull().add(3.14);
        var datatypeMapper =
                createDatatypeMapper(objectMapper.createObjectNode().set("vals", arrayNode));

        // When / Then
        assertThat(datatypeMapper.apply("$.vals")).isEqualTo(Optional.of(XSD.DOUBLE));
    }

    @Test
    void givenDatatypeMapperFactory_whenEmptyArray_thenReturnEmpty() {
        // Given
        var objectMapper = new ObjectMapper();
        var datatypeMapper =
                createDatatypeMapper(objectMapper.createObjectNode().set("empty", objectMapper.createArrayNode()));

        // When / Then
        assertThat(datatypeMapper.apply("$.empty")).isEmpty();
    }

    @Test
    void givenDatatypeMapperFactory_whenExpressionResolvesToArrayOfNulls_thenReturnEmpty() {
        // Given
        var objectMapper = new ObjectMapper();
        var arrayNode = objectMapper.createArrayNode().addNull().addNull();
        var datatypeMapper =
                createDatatypeMapper(objectMapper.createObjectNode().set("nullArray", arrayNode));

        // When / Then
        assertThat(datatypeMapper.apply("$.nullArray")).isEmpty();
    }

    @Test
    void givenDatatypeMapperFactory_whenExpressionResolvesToObject_thenReturnEmpty() {
        // Given
        var objectMapper = new ObjectMapper();
        var nested = objectMapper.createObjectNode().put("key", "value");
        var datatypeMapper =
                createDatatypeMapper(objectMapper.createObjectNode().set("nested", nested));

        // When / Then
        assertThat(datatypeMapper.apply("$.nested")).isEmpty();
    }

    @Test
    void givenFactory_whenBufferSizeIsZero_thenThrowIllegalArgumentException() {
        var factory = JsonPathResolver.factory(0);
        var source = CarmlFilePath.of("food.json");
        assertThrows(IllegalArgumentException.class, () -> factory.apply(source));
    }

    @Test
    void givenFactory_whenBufferSizeIsNegative_thenThrowIllegalArgumentException() {
        var factory = JsonPathResolver.factory(-1);
        var source = CarmlFilePath.of("food.json");
        assertThrows(IllegalArgumentException.class, () -> factory.apply(source));
    }

    @Test
    void givenBracketNotationExpression_whenEvaluateExpression_thenReturnValue() {
        // Given — hyphenated JSON keys require bracket notation per JSONPath syntax
        var objectMapper = new ObjectMapper();
        var jsonNode = objectMapper.createObjectNode().put("my-field", "hello");

        var foodSource = CarmlLogicalSource.builder()
                .source(CarmlFilePath.of("food.json"))
                .iterator("$")
                .referenceFormulation(JSON_PATH)
                .build();

        var jsonPathResolver = jsonPathResolverFactory.apply(foodSource.getSource());
        var expressionEvaluationFactory = jsonPathResolver.getExpressionEvaluationFactory();
        var expressionEvaluation = expressionEvaluationFactory.apply(jsonNode);

        // When / Then — bracket notation works for keys with hyphens
        var result = expressionEvaluation.apply("$['my-field']");
        assertThat(result).isEqualTo(Optional.of("hello"));
    }

    @Test
    void givenInvalidJsonPathExpression_whenResolveDatatype_thenThrowLogicalSourceResolverException() {
        // Given
        var objectMapper = new ObjectMapper();
        var datatypeMapper =
                createDatatypeMapper(objectMapper.createObjectNode().put("val", 42));

        // When / Then
        var exception = assertThrows(LogicalSourceResolverException.class, () -> datatypeMapper.apply("$$$$"));
        assertThat(exception.getMessage()).startsWith("Invalid JSONPath expression: $$$$");
    }

    @Test
    void givenInvalidJsonPathIterator_whenGetObjectFluxWithJsonNode_thenFluxEmitsError() throws IOException {
        // Given
        var invalidSource = CarmlLogicalSource.builder()
                .source(CarmlFilePath.of("food.json"))
                .iterator("$$$$")
                .referenceFormulation(JSON_PATH)
                .build();

        var rec = new ObjectMapper().readTree(JsonPathResolverTest.class.getResourceAsStream("food.json"));
        var resolvedSource = ResolvedSource.of(rec, new TypeRef<>() {});

        var jsonPathResolver = jsonPathResolverFactory.apply(invalidSource.getSource());
        var recordResolver = jsonPathResolver.getLogicalSourceRecords(Set.of(invalidSource));

        // When
        var items = recordResolver.apply(resolvedSource);

        // Then
        StepVerifier.create(items)
                .expectErrorMatches(throwable -> throwable instanceof LogicalSourceResolverException
                        && throwable.getMessage().startsWith("Invalid JSONPath expression in iterator: $$$$"))
                .verify();
    }

    @Test
    void givenInputStreamThatThrowsIOException_whenGetRecordResolver_thenFluxEmitsError() {
        // Given
        var foodSource = CarmlLogicalSource.builder()
                .source(CarmlFilePath.of("food.json"))
                .iterator("$.food[*]")
                .referenceFormulation(JSON_PATH)
                .build();

        var brokenStream = new InputStream() {
            @Override
            public int read() throws IOException {
                throw new IOException("disk failure");
            }

            @Override
            public int read(byte @NonNull [] bytes, int off, int len) throws IOException {
                throw new IOException("disk failure");
            }
        };

        var resolvedSource = ResolvedSource.of(brokenStream, new TypeRef<>() {});
        var jsonPathResolver = jsonPathResolverFactory.apply(foodSource.getSource());
        var recordResolver = jsonPathResolver.getLogicalSourceRecords(Set.of(foodSource));

        // When / Then
        StepVerifier.create(recordResolver.apply(resolvedSource))
                .expectErrorMatches(throwable -> throwable instanceof LogicalSourceResolverException
                        && throwable.getMessage().equals("Error reading input stream."))
                .verify();
    }

    @Test
    void getInlineRecordParser_givenJsonObject_returnsSingleNode() {
        var jsonPathResolver = jsonPathResolverFactory.apply(CarmlFilePath.of("inline.json"));
        var parser = jsonPathResolver.getInlineRecordParser().orElseThrow();

        var result = parser.apply("{\"name\":\"alice\"}");

        assertThat(result).hasSize(1);
        assertThat(result.get(0).isObject()).isTrue();
        assertThat(result.get(0).get("name").asText()).isEqualTo("alice");
    }

    @Test
    void getInlineRecordParser_givenJsonArray_returnsSingleArrayNode() {
        var jsonPathResolver = jsonPathResolverFactory.apply(CarmlFilePath.of("inline.json"));
        var parser = jsonPathResolver.getInlineRecordParser().orElseThrow();

        var result = parser.apply("[{\"a\":1},{\"b\":2}]");

        assertThat(result).hasSize(1);
        assertThat(result.get(0).isArray()).isTrue();
    }

    @Test
    void getInlineRecordParser_givenMalformedJson_throwsException() {
        var jsonPathResolver = jsonPathResolverFactory.apply(CarmlFilePath.of("inline.json"));
        var parser = jsonPathResolver.getInlineRecordParser().orElseThrow();

        var exception = assertThrows(LogicalSourceResolverException.class, () -> parser.apply("{malformed"));
        assertThat(exception.getMessage()).isEqualTo("Error parsing inline JSON text for iterable field evaluation");
    }

    @Test
    void givenNdjsonAndRootIterator_whenGetRecordResolver_thenReturnRecordPerLine() {
        // Given: records that cross read buffer boundaries, CRLF, a blank line, no trailing newline
        var lines = IntStream.rangeClosed(1, 50)
                .mapToObj(i -> "{\"id\":%d,\"name\":\"record %d\"}".formatted(i, i))
                .toList();
        var ndjson = String.join("\r\n", lines.subList(0, 25)) + "\n\n" + String.join("\n", lines.subList(25, 50));

        // When
        var records =
                resolveRecords(JsonPathResolver.factory(200), ndjson, StandardCharsets.UTF_8, jsonSource("root", "$"));

        // Then
        assertThat(records)
                .containsExactlyElementsOf(
                        lines.stream().map(line -> "root=" + line).toList());
    }

    @Test
    void givenNdjsonAndRootAndChildIterators_whenGetRecordResolver_thenReturnRecordsOfEachLine() {
        var ndjson = "{\"a\":1}\n{\"a\":2}\n{\"a\":3}\n";

        var records = resolveRecords(
                jsonPathResolverFactory,
                ndjson,
                StandardCharsets.UTF_8,
                jsonSource("root", "$"),
                jsonSource("child", "$.a"));

        assertThat(records)
                .containsExactlyInAnyOrder(
                        "root={\"a\":1}", "root={\"a\":2}", "root={\"a\":3}", "child=1", "child=2", "child=3");
    }

    @Test
    void givenNdjsonOfArraysAndRootIterator_whenGetRecordResolver_thenReturnArrayPerLine() {
        var records = resolveRecords(
                jsonPathResolverFactory, "[1,2]\n[3]\n", StandardCharsets.UTF_8, jsonSource("root", "$"));

        assertThat(records).containsExactly("root=[1,2]", "root=[3]");
    }

    @Test
    void givenNdjsonWithScalarLinesAndRootIterator_whenGetRecordResolver_thenReturnEachObjectOnce() {
        var records = resolveRecords(
                jsonPathResolverFactory,
                "\"x\"\n{\"a\":1}\n5\n{\"a\":2}\n",
                StandardCharsets.UTF_8,
                jsonSource("root", "$"));

        assertThat(records).containsExactly("root={\"a\":1}", "root={\"a\":2}");
    }

    @Test
    void givenArrayDocumentAndRootIterator_whenGetRecordResolver_thenReturnArrayAsOneRecord() {
        var records = resolveRecords(
                jsonPathResolverFactory, "[{\"a\":1},{\"a\":2}]", StandardCharsets.UTF_8, jsonSource("root", "$"));

        assertThat(records).containsExactly("root=[{\"a\":1},{\"a\":2}]");
    }

    @Test
    void givenEmptyInputAndRootIterator_whenGetRecordResolver_thenReturnNoRecords() {
        assertThat(resolveRecords(jsonPathResolverFactory, "", StandardCharsets.UTF_8, jsonSource("root", "$")))
                .isEmpty();
        assertThat(resolveRecords(jsonPathResolverFactory, "", StandardCharsets.UTF_16, jsonSource("root", "$")))
                .isEmpty();
    }

    @Test
    void givenUtf16NdjsonAndRootAndChildIterators_whenGetRecordResolver_thenReturnRecordsOfEachLine() {
        var ndjson = "{\"a\":1}\n{\"a\":2}\n{\"a\":3}";

        var records = resolveRecords(
                jsonPathResolverFactory,
                ndjson,
                StandardCharsets.UTF_16,
                jsonSource("root", "$"),
                jsonSource("child", "$.a"));

        assertThat(records)
                .containsExactlyInAnyOrder(
                        "root={\"a\":1}", "root={\"a\":2}", "root={\"a\":3}", "child=1", "child=2", "child=3");
    }

    @ParameterizedTest
    @MethodSource("charsets")
    void givenNdjsonWithMalformedLine_whenGetRecordResolver_thenFluxEmitsError(Charset charset) {
        var logicalSource = jsonSource("root", "$");
        var records = recordFlux(jsonPathResolverFactory, "{\"a\":1}\n{\"a\":\n", charset, logicalSource);

        StepVerifier.create(records).expectNextCount(1).verifyError();
    }

    static Stream<Charset> charsets() {
        return Stream.of(StandardCharsets.UTF_8, StandardCharsets.UTF_16);
    }

    private static LogicalSource jsonSource(String id, String iterator) {
        return CarmlLogicalSource.builder()
                .id(id)
                .source(CarmlFilePath.builder().path("records.json").build())
                .iterator(iterator)
                .referenceFormulation(JSON_PATH)
                .build();
    }

    private static List<String> resolveRecords(
            LogicalSourceResolverFactory<JsonNode> factory,
            String json,
            Charset charset,
            LogicalSource... logicalSources) {
        return recordFlux(factory, json, charset, logicalSources)
                .map(lsRecord -> lsRecord.getLogicalSource().getId() + "=" + lsRecord.getSourceRecord())
                .collectList()
                .block();
    }

    private static Flux<LogicalSourceRecord<JsonNode>> recordFlux(
            LogicalSourceResolverFactory<JsonNode> factory,
            String json,
            Charset charset,
            LogicalSource... logicalSources) {
        var source = CarmlFilePath.builder()
                .path("records.json")
                .encoding(charset == StandardCharsets.UTF_16 ? Rml.UTF_16 : null)
                .build();
        var resolvedSource =
                ResolvedSource.of(new ByteArrayInputStream(json.getBytes(charset)), new TypeRef<InputStream>() {});
        return factory.apply(source)
                .getLogicalSourceRecords(Set.of(logicalSources))
                .apply(resolvedSource);
    }

    private DatatypeMapper createDatatypeMapper(JsonNode jsonNode) {
        var foodSource = CarmlLogicalSource.builder()
                .source(CarmlFilePath.of("food.json"))
                .iterator("$")
                .referenceFormulation(JSON_PATH)
                .build();

        var jsonPathResolver = jsonPathResolverFactory.apply(foodSource.getSource());
        return jsonPathResolver.getDatatypeMapperFactory().orElseThrow().apply(jsonNode);
    }
}
