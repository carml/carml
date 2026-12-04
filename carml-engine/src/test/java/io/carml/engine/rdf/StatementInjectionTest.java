package io.carml.engine.rdf;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

import io.carml.engine.TermGeneratorFactoryException;
import io.carml.util.RmlMappingLoader;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import org.eclipse.rdf4j.model.Model;
import org.eclipse.rdf4j.rio.RDFFormat;
import org.eclipse.rdf4j.rio.Rio;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Guards the property that a mapping's <em>structure</em> is decided by the mapping, never by the
 * data it reads. Language tags and {@code rml:UnsafeIRI} lexical forms are where it can be lost:
 * both are expression-valued and neither has an escape mechanism, so a value can end the statement
 * early and assert whatever follows.
 *
 * <p>The assertions are about the output, not the mechanism — refusing the term is what the engine
 * does today, but a design that sanitised instead would pass too. The only way to fail is to let
 * source data add a statement.
 */
class StatementInjectionTest {

    /** Closes the tag, ends the statement, opens another on a fresh line — both lines parse. */
    private static final String LANGUAGE_TAG_PAYLOAD =
            "en .\n<http://evil.example/s> <http://evil.example/p> <http://evil.example/o>";

    /** The same trick one term to the left. */
    private static final String IRI_PAYLOAD =
            "http://ex.org/x> <http://evil.example/p> <http://evil.example/o> .\n<http://evil.example/s";

    private static final String LANGUAGE_MAPPING = """
            @prefix rml: <http://w3id.org/rml/> .
            @prefix ex: <http://example.org/> .

            <#M> a rml:TriplesMap ;
              rml:logicalSource [
                rml:source [ a rml:RelativePathSource ; rml:root rml:MappingDirectory ; rml:path "data.csv" ] ;
                rml:referenceFormulation rml:CSV ] ;
              rml:subjectMap [ rml:template "http://example.org/p/{id}" ] ;
              rml:predicateObjectMap [
                rml:predicate ex:name ;
                rml:objectMap [ rml:reference "name" ; rml:languageMap [ rml:reference "payload" ] ] ] .
            """;

    private static final String UNSAFE_IRI_MAPPING = """
            @prefix rml: <http://w3id.org/rml/> .
            @prefix ex: <http://example.org/> .

            <#M> a rml:TriplesMap ;
              rml:logicalSource [
                rml:source [ a rml:RelativePathSource ; rml:root rml:MappingDirectory ; rml:path "data.csv" ] ;
                rml:referenceFormulation rml:CSV ] ;
              rml:subjectMap [ rml:template "http://example.org/p/{id}" ] ;
              rml:predicateObjectMap [
                rml:predicate ex:link ;
                rml:objectMap [ rml:reference "payload" ; rml:termType rml:UnsafeIRI ] ] .
            """;

    @TempDir
    Path tempDir;

    @ParameterizedTest(name = "language tag [{0}]")
    @ValueSource(strings = {LANGUAGE_TAG_PAYLOAD, "en\" . <http://evil.example/s> <http://evil.example/p> <http://e"})
    @DisplayName("a language tag out of the source cannot add a statement to the output")
    void injectedLanguageTag_addsNoStatement(String payload) throws IOException {
        assertNoFabricatedStatement(LANGUAGE_MAPPING, payload);
    }

    @ParameterizedTest(name = "unsafe IRI [{0}]")
    @ValueSource(strings = {IRI_PAYLOAD, "http://ex.org/a\nb", "http://ex.org/a\"b"})
    @DisplayName("an rml:UnsafeIRI out of the source cannot add a statement to the output")
    void injectedUnsafeIri_addsNoStatement(String payload) throws IOException {
        assertNoFabricatedStatement(UNSAFE_IRI_MAPPING, payload);
    }

    @Test
    @DisplayName("an invalid language tag is refused by name, so the mapping author can see which value did it")
    void invalidLanguageTag_isReportedWithItsValue() throws IOException {
        write(LANGUAGE_MAPPING, "a-english");

        var thrown = catchThrowable(() -> mapper().mapToModel());

        assertThat(termGeneratorFailure(thrown)).isNotNull().hasMessageContaining("a-english");
    }

    @Test
    @DisplayName("an unsafe IRI is refused by name, and says which characters it will not emit")
    void unsafeIriBreakingTheTerm_isReportedWithItsValue() throws IOException {
        write(UNSAFE_IRI_MAPPING, "http://ex.org/a>b");

        var thrown = catchThrowable(() -> mapper().mapToModel());

        assertThat(termGeneratorFailure(thrown))
                .isNotNull()
                .hasMessageContaining("http://ex.org/a>b")
                .hasMessageContaining("rml:UnsafeIRI");
    }

    /**
     * Pins the memo rather than the rule: a cache that recorded a tag before checking it would
     * accept the bad one on every row after the first, which a single-row fixture cannot detect.
     * Hence the bad row last, behind two good ones that fill the memo.
     */
    @Test
    @DisplayName("an invalid tag behind valid ones is still refused, so the memo cannot be primed")
    void invalidLanguageTagAfterValidOnes_isStillRefused() throws IOException {
        writeRows(LANGUAGE_MAPPING, "en", "en-US", "a-english");

        var thrown = catchThrowable(() -> mapper().mapToModel());

        assertThat(termGeneratorFailure(thrown)).isNotNull().hasMessageContaining("a-english");
    }

    @Test
    @DisplayName("a repeated tag is mapped on every row, so the memo does not swallow one")
    void repeatedValidLanguageTag_mapsEveryRow() throws IOException {
        writeRows(LANGUAGE_MAPPING, "en", "en", "en");

        assertThat(mapper().mapToModel()).hasSize(3);
    }

    /** Over-rejection control: validation that refused ordinary tags would pass every test above. */
    @ParameterizedTest(name = "language tag [{0}]")
    @ValueSource(strings = {"en", "es", "eng", "en-US", "nl-BE", "zh-Hans-CN", "i-klingon", "x-private"})
    @DisplayName("well-formed language tags are still mapped")
    void wellFormedLanguageTag_isAccepted(String languageTag) throws IOException {
        write(LANGUAGE_MAPPING, languageTag);

        var model = mapper().mapToModel();

        assertThat(model).hasSize(1);
        assertThat(model.iterator().next().getObject().stringValue()).isEqualTo("Alice1");
    }

    /**
     * The delicate over-rejection control: none of these is a valid IRI, and RMLTC0027b requires
     * the space one to be emitted. The refusal above is about ending the term, not about grammar.
     */
    @ParameterizedTest(name = "unsafe IRI [{0}]")
    @ValueSource(
            strings = {
                "http://example.com/Person/Emily Smith",
                "http://example.com/Person/Bob/Charles",
                "http://example.com/Person/Zoë Krüger",
                "http://ex.org/a{b}",
                "http://ex.org/a|b",
                "http://ex.org/a^b"
            })
    @DisplayName("unsafe IRIs that are merely ungrammatical are still emitted")
    void ungrammaticalUnsafeIri_isAccepted(String payload) throws IOException {
        write(UNSAFE_IRI_MAPPING, payload);

        var model = mapper().mapToModel();

        assertThat(model).hasSize(1);
        assertThat(model.iterator().next().getObject().stringValue()).isEqualTo(payload);
    }

    /**
     * Both pipelines are driven because they serialize independently — the byte one writes the term
     * itself, the statement one hands a {@code Literal} to an RDF4J writer — and both were verified
     * exposed before this guard existed.
     */
    private void assertNoFabricatedStatement(String mapping, String payload) throws IOException {
        write(mapping, payload);

        assertOneStatementOrRefusal(this::mapToModelOutput, "statement pipeline", payload);
        assertOneStatementOrRefusal(this::mapToBytesOutput, "byte pipeline", payload);
    }

    private void assertOneStatementOrRefusal(OutputSupplier output, String pipeline, String payload) {
        String serialized;
        try {
            serialized = output.get();
        } catch (RuntimeException thrown) {
            // Refusal is enough: nothing was written. Checked narrowly, and through the cause chain
            // because the pipelines wrap, so an unrelated failure cannot pass by throwing.
            assertThat(termGeneratorFailure(thrown))
                    .withFailMessage(
                            "[%s] payload [%s] failed for a reason other than term validation", pipeline, payload)
                    .isNotNull();
            return;
        }

        Model parsed;
        try {
            parsed = Rio.parse(
                    new ByteArrayInputStream(serialized.getBytes(StandardCharsets.UTF_8)), "", RDFFormat.NTRIPLES);
        } catch (IOException | RuntimeException unparseable) {
            // Output that no parser accepts is a defect too, and a louder one than a refusal.
            throw new AssertionError(
                    "[%s] payload [%s] produced output that does not parse:%n%s"
                            .formatted(pipeline, payload, serialized),
                    unparseable);
        }

        assertThat(parsed)
                .withFailMessage(
                        "[%s] payload [%s] produced %d statements where the mapping declares 1:%n%s",
                        pipeline, payload, parsed.size(), serialized)
                .hasSize(1);
        assertThat(serialized)
                .withFailMessage(
                        "[%s] payload [%s] put a source-chosen subject in the output:%n%s",
                        pipeline, payload, serialized)
                .doesNotContain("evil.example");
    }

    /** Returns the {@link TermGeneratorFactoryException} in the chain, or {@code null} if none. */
    private static Throwable termGeneratorFailure(Throwable thrown) {
        for (var current = thrown; current != null; current = current.getCause()) {
            if (current instanceof TermGeneratorFactoryException) {
                return current;
            }
            if (current.getCause() == current) {
                return null;
            }
        }
        return null;
    }

    private String mapToModelOutput() {
        var output = new ByteArrayOutputStream();
        Rio.write(mapper().mapToModel(), output, RDFFormat.NTRIPLES);
        return output.toString(StandardCharsets.UTF_8);
    }

    private String mapToBytesOutput() {
        var output = new ByteArrayOutputStream();
        mapper().mapToNTriplesBytes().toStream().forEach(bytes -> {
            try {
                output.write(bytes);
            } catch (IOException ioException) {
                throw new UncheckedIOException(ioException);
            }
        });
        return output.toString(StandardCharsets.UTF_8);
    }

    private RdfRmlMapper mapper() {
        var mapping = RmlMappingLoader.build().load(RDFFormat.TURTLE, tempDir.resolve("mapping.rml.ttl"));
        return RdfRmlMapper.builder().triplesMaps(mapping).fileResolver(tempDir).build();
    }

    private void write(String mapping, String payload) throws IOException {
        writeRows(mapping, payload);
    }

    private void writeRows(String mapping, String... payloads) throws IOException {
        Files.writeString(tempDir.resolve("mapping.rml.ttl"), mapping, StandardCharsets.UTF_8);
        Files.writeString(tempDir.resolve("data.csv"), csv(payloads), StandardCharsets.UTF_8);
    }

    /** Quotes each payload as one CSV field, so an embedded newline stays inside its column. */
    private static String csv(String... payloads) {
        var rows = new StringBuilder("id,name,payload\n");
        for (var index = 0; index < payloads.length; index++) {
            rows.append(index + 1)
                    .append(",Alice")
                    .append(index + 1)
                    .append(",\"")
                    .append(payloads[index].replace("\"", "\"\""))
                    .append("\"\n");
        }
        return rows.toString();
    }

    @FunctionalInterface
    private interface OutputSupplier {
        String get();
    }
}
