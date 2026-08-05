package io.carml.engine.rdf;

import static org.assertj.core.api.Assertions.assertThat;
import static org.eclipse.rdf4j.model.util.Values.iri;

import io.carml.logicalsourceresolver.DatatypeMapper;
import io.carml.logicalsourceresolver.ExpressionEvaluation;
import io.carml.model.TermType;
import io.carml.model.impl.CarmlObjectMap;
import io.carml.model.impl.template.TemplateParser;
import java.text.Normalizer;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.Optional;
import java.util.stream.Stream;
import org.eclipse.rdf4j.model.impl.SimpleValueFactory;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * The same source value must produce the same lexical form whether it is referenced directly or
 * substituted into a template.
 *
 * <p>It did not, for a field with <b>no</b> natural datatype. A reference term map resolves its
 * mapped datatype with {@code orElse(null)}; template substitution used to resolve it with
 * {@code orElse(XSD.STRING)}, and {@code xsd:string} is non-null, so
 * {@link io.carml.util.CanonicalRdfLexicalForm} took its {@code TemporalAccessor} branch — which,
 * unlike the {@code xsd:hexBinary} branch beside it, is not gated on what the datatype actually is.
 * An untyped {@code LocalDateTime} therefore rendered {@code 2026-04-22T12:00:00.0} inside a
 * template and {@code 2026-04-22T12:00} through a reference, in the same mapping, from the same
 * field.
 *
 * <p>The inconsistency was found while making the spillable join reproduce the engine's lexical
 * forms: a wire format carries one string per value, so it could satisfy one of the two and not the
 * other. Only values whose Java runtime type the conversion inspects were ever affected —
 * {@code normalize(x, xsd:string)} is the identity for everything else.
 */
class UntypedValueLexicalFormConsistencyTest {

    private static final DatatypeMapper NO_NATURAL_DATATYPE = reference -> Optional.empty();

    private static final String FIELD = "field";

    static Stream<Arguments> untypedValues() {
        return Stream.of(
                Arguments.of("LocalDateTime", LocalDateTime.of(2026, 4, 22, 12, 0)),
                Arguments.of("LocalDateTime with seconds", LocalDateTime.of(2026, 4, 22, 12, 0, 22)),
                Arguments.of("ZonedDateTime", ZonedDateTime.of(2026, 4, 22, 12, 0, 0, 0, ZoneOffset.ofHours(2))),
                Arguments.of("OffsetDateTime", OffsetDateTime.of(2026, 4, 22, 12, 0, 0, 0, ZoneOffset.UTC)),
                Arguments.of("Instant", Instant.parse("2026-04-22T12:00:00Z")),
                Arguments.of("LocalDate", LocalDate.of(1981, 10, 10)),
                Arguments.of("String", "plain"),
                Arguments.of("Integer", 42),
                Arguments.of("Double", 3.14d),
                Arguments.of("Boolean", Boolean.TRUE));
    }

    private static RdfTermGeneratorFactory termGeneratorFactory() {
        return RdfTermGeneratorFactory.of(RdfTermGeneratorConfig.builder()
                .baseIri(iri("http://example.org/"))
                .valueFactory(SimpleValueFactory.getInstance())
                .normalizationForm(Normalizer.Form.NFC)
                .build());
    }

    private static String generate(CarmlObjectMap objectMap, Object value) {
        ExpressionEvaluation expressionEvaluation = reference -> Optional.of(value);
        var terms =
                termGeneratorFactory().getObjectGenerator(objectMap).apply(expressionEvaluation, NO_NATURAL_DATATYPE);

        assertThat(terms).hasSize(1);
        return terms.get(0).getValue().stringValue();
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("untypedValues")
    @DisplayName("an untyped value renders the same through a template as through a reference")
    void untypedValue_rendersIdenticallyThroughTemplateAndReference(String name, Object value) {
        var viaReference = generate(
                CarmlObjectMap.builder()
                        .id("reference-map")
                        .reference(FIELD)
                        .termType(TermType.LITERAL)
                        .build(),
                value);

        var viaTemplate = generate(
                CarmlObjectMap.builder()
                        .id("template-map")
                        .template(TemplateParser.getInstance().parse("{%s}".formatted(FIELD)))
                        .termType(TermType.LITERAL)
                        .build(),
                value);

        assertThat(viaTemplate).as("template vs reference for %s", name).isEqualTo(viaReference);
    }
}
