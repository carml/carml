package io.carml.engine.rdf;

import static java.util.stream.Collectors.toUnmodifiableSet;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.withSettings;

import io.carml.engine.NonExistentReferenceException;
import io.carml.engine.RmlMapper;
import io.carml.logicalview.DefaultLogicalViewEvaluatorFactory;
import io.carml.logicalview.LogicalViewEvaluatorFactory;
import io.carml.logicalview.directserialization.DirectSerializationCapability;
import io.carml.logicalview.directserialization.DirectSerializationOutcome;
import io.carml.logicalview.directserialization.OutputFormat;
import io.carml.util.RmlMappingLoader;
import io.carml.util.TypeRef;
import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import org.eclipse.rdf4j.model.util.ModelCollector;
import org.eclipse.rdf4j.rio.RDFFormat;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import reactor.core.publisher.Mono;

class StrictModeTest {

    @Test
    void givenNonExistentReference_whenMapWithStrictMode_thenThrowNonExistentReferenceException() {
        // Given
        var mapping = RmlMappingLoader.build().load(RDFFormat.TURTLE, resource("strict-mode-nonexistent-ref.rml.ttl"));
        var rmlMapper =
                RdfRmlMapper.builder().triplesMaps(mapping).strictMode(true).build();

        // When / Then — use mapRecord (LS path) so strict mode validation fires
        var resultMono = rmlMapper
                .mapRecord(Mono.just(resource("strict-mode-data.json")), new TypeRef<>() {})
                .collect(ModelCollector.toTreeModel());
        var exception = assertThrows(NonExistentReferenceException.class, resultMono::block);

        assertThat(exception.getMessage()).contains("$.THIS_VALUE_DOES_NOT_EXIST");
        assertThat(exception.getMessage()).contains("never produced a non-null result");
    }

    @Test
    void givenNonExistentReference_whenMapWithStrictMode_thenMapFails() {
        var mapping = RmlMappingLoader.build().load(RDFFormat.TURTLE, resource("strict-mode-nonexistent-ref.rml.ttl"));
        var rmlMapper =
                RdfRmlMapper.builder().triplesMaps(mapping).strictMode(true).build();

        var resultMono = rmlMapper.map(resource("strict-mode-data.json")).collect(ModelCollector.toTreeModel());
        var exception = assertThrows(NonExistentReferenceException.class, resultMono::block);

        assertThat(exception.getMessage()).contains("$.THIS_VALUE_DOES_NOT_EXIST");
    }

    @Test
    void givenNonExistentReference_whenMapToBytesWithStrictMode_thenMapFails() {
        var mapping = RmlMappingLoader.build().load(RDFFormat.TURTLE, resource("strict-mode-nonexistent-ref.rml.ttl"));
        var rmlMapper =
                RdfRmlMapper.builder().triplesMaps(mapping).strictMode(true).build();

        var bytes = rmlMapper
                .mapToNTriplesBytes(Map.of(RmlMapper.DEFAULT_STREAM_NAME, resource("strict-mode-data.json")), Set.of())
                .collectList();
        var exception = assertThrows(NonExistentReferenceException.class, bytes::block);

        assertThat(exception.getMessage()).contains("$.THIS_VALUE_DOES_NOT_EXIST");
    }

    @Test
    void givenViewFieldThatNeverHasAValue_whenMapWithStrictMode_thenMapFailsNamingTheField() {
        var mapping =
                RmlMappingLoader.build().load(RDFFormat.TURTLE, resource("strict-mode-view-nonexistent-ref.rml.ttl"));
        var rmlMapper =
                RdfRmlMapper.builder().triplesMaps(mapping).strictMode(true).build();

        var resultMono = rmlMapper.map(resource("strict-mode-data.json")).collect(ModelCollector.toTreeModel());
        var exception = assertThrows(NonExistentReferenceException.class, resultMono::block);

        assertThat(exception.getMessage()).contains("nickname").doesNotContain("[name");
    }

    @Test
    void givenTwoTriplesMaps_whenOnlyOneHasAMissingReference_thenOnlyThatOneIsReported() {
        var mapping = RmlMappingLoader.build().load(RDFFormat.TURTLE, resource("strict-mode-two-maps.rml.ttl"));
        var rmlMapper =
                RdfRmlMapper.builder().triplesMaps(mapping).strictMode(true).build();

        var resultMono = rmlMapper.map(resource("strict-mode-data.json")).collect(ModelCollector.toTreeModel());
        var exception = assertThrows(NonExistentReferenceException.class, resultMono::block);

        assertThat(exception.getMessage()).contains("NickMap", "$.Nickname").doesNotContain("NameMap");
    }

    @Test
    void givenReusedMapper_whenSecondRunFiltersOutTheFailingMap_thenSecondRunPasses() {
        var mapping = RmlMappingLoader.build().load(RDFFormat.TURTLE, resource("strict-mode-two-maps.rml.ttl"));
        var nameMap = mapping.stream()
                .filter(triplesMap -> triplesMap.getResourceName().endsWith("NameMap"))
                .collect(toUnmodifiableSet());
        var rmlMapper =
                RdfRmlMapper.builder().triplesMaps(mapping).strictMode(true).build();

        var firstRun = rmlMapper.map(resource("strict-mode-data.json")).collectList();
        assertThrows(NonExistentReferenceException.class, firstRun::block);

        var secondRun = rmlMapper
                .map(Map.of(RmlMapper.DEFAULT_STREAM_NAME, resource("strict-mode-data.json")), nameMap)
                .collectList();
        assertDoesNotThrow(() -> secondRun.block());
    }

    @Test
    void givenReusedMapper_whenOnlyTheFirstRunMatched_thenSecondRunFails() {
        var mapping = RmlMappingLoader.build().load(RDFFormat.TURTLE, resource("strict-mode-two-maps.rml.ttl"));
        var rmlMapper =
                RdfRmlMapper.builder().triplesMaps(mapping).strictMode(true).build();
        var withNicknames = new ByteArrayInputStream(
                "{\"students\":[{\"Name\":\"Venus\",\"Nickname\":\"V\"}]}".getBytes(StandardCharsets.UTF_8));

        var firstRun = rmlMapper.map(withNicknames).collectList();
        assertDoesNotThrow(() -> firstRun.block());

        var secondRun = rmlMapper.map(resource("strict-mode-data.json")).collectList();
        assertThrows(NonExistentReferenceException.class, secondRun::block);
    }

    @Test
    void givenJoinedRefObjectMap_whenMapWithStrictMode_thenJoinConditionIsNotReported() {
        var mapping = RmlMappingLoader.build().load(RDFFormat.TURTLE, resource("strict-mode-join.rml.ttl"));
        var rmlMapper =
                RdfRmlMapper.builder().triplesMaps(mapping).strictMode(true).build();

        var model = assertDoesNotThrow(() -> rmlMapper
                .map(resource("strict-mode-join-data.json"))
                .collect(ModelCollector.toTreeModel())
                .block());

        assertThat(model).hasSize(2);
    }

    @Test
    void givenStrictMode_whenTryMapDirectToFile_thenUnavailableWithoutAskingTheCapability(@TempDir Path tempDir) {
        var mapping = RmlMappingLoader.build().load(RDFFormat.TURTLE, resource("cars.rml.ttl"));
        var capableFactory = mock(
                LogicalViewEvaluatorFactory.class, withSettings().extraInterfaces(DirectSerializationCapability.class));
        var rmlMapper = RdfRmlMapper.builder()
                .triplesMaps(mapping)
                .strictMode(true)
                .logicalViewEvaluatorFactory(capableFactory)
                .logicalViewEvaluatorFactory(new DefaultLogicalViewEvaluatorFactory())
                .build();

        var outcome = rmlMapper.tryMapDirectToFile(tempDir.resolve("out.nt"), OutputFormat.NTRIPLES);

        assertThat(outcome).isInstanceOf(DirectSerializationOutcome.Unavailable.class);
        verify((DirectSerializationCapability) capableFactory, never())
                .trySerializeToFile(any(), any(), anyBoolean(), any());
    }

    @Test
    void givenNonExistentReference_whenMapWithLenientMode_thenSucceedSilently() {
        // Given
        var mapping = RmlMappingLoader.build().load(RDFFormat.TURTLE, resource("strict-mode-nonexistent-ref.rml.ttl"));
        var rmlMapper =
                RdfRmlMapper.builder().triplesMaps(mapping).strictMode(false).build();

        // When / Then
        var model = assertDoesNotThrow(() -> rmlMapper
                .map(resource("strict-mode-data.json"))
                .collect(ModelCollector.toTreeModel())
                .block());

        assertThat(model).isNotNull();
    }

    @Test
    void givenDefaultMode_whenMapWithNonExistentReference_thenSucceedSilently() {
        // Given - default mode (no explicit strictMode call)
        var mapping = RmlMappingLoader.build().load(RDFFormat.TURTLE, resource("strict-mode-nonexistent-ref.rml.ttl"));
        var rmlMapper = RdfRmlMapper.builder().triplesMaps(mapping).build();

        // When / Then - should not throw (lenient is default)
        assertDoesNotThrow(() -> rmlMapper
                .map(resource("strict-mode-data.json"))
                .collect(ModelCollector.toTreeModel())
                .block());
    }

    @Test
    void givenAllReferencesExist_whenMapWithStrictMode_thenSucceedWithoutError() {
        // Given
        var mapping = RmlMappingLoader.build().load(RDFFormat.TURTLE, resource("cars.rml.ttl"));
        var rmlMapper =
                RdfRmlMapper.builder().triplesMaps(mapping).strictMode(true).build();

        // When / Then - all references exist, so strict mode should succeed
        var model = assertDoesNotThrow(() -> rmlMapper
                .map(resource("cars.csv"))
                .collect(ModelCollector.toTreeModel())
                .block());

        assertThat(model).isNotNull().hasSize(21);
    }

    @Test
    void givenEmptyLogicalSource_whenMapWithStrictMode_thenCompleteWithoutError() {
        // Given - empty source means no records to evaluate; strict mode should not false-positive
        var mapping = RmlMappingLoader.build().load(RDFFormat.TURTLE, resource("strict-mode-nonexistent-ref.rml.ttl"));
        var rmlMapper =
                RdfRmlMapper.builder().triplesMaps(mapping).strictMode(true).build();

        var emptySource = new ByteArrayInputStream("{\"students\":[]}".getBytes(StandardCharsets.UTF_8));

        // When / Then - no records processed, so validation should be skipped
        assertDoesNotThrow(() ->
                rmlMapper.map(emptySource).collect(ModelCollector.toTreeModel()).block());
    }

    private static InputStream resource(String name) {
        return Objects.requireNonNull(
                StrictModeTest.class.getResourceAsStream(name), () -> "Resource not found: " + name);
    }
}
