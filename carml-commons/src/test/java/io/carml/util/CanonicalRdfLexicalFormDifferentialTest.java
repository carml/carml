package io.carml.util;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

import java.nio.ByteBuffer;
import java.time.*;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import org.eclipse.rdf4j.model.IRI;
import org.eclipse.rdf4j.model.util.Values;
import org.eclipse.rdf4j.model.vocabulary.RDF;
import org.eclipse.rdf4j.model.vocabulary.XSD;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * Pins {@link CanonicalRdfLexicalForm#apply} against {@link ReferenceCanonicalRdfLexicalForm}, the
 * implementation as it stood before the conversion was split into a runtime-type half and a
 * datatype half.
 *
 * <p>The split exists so the spillable join can take only the first half; the engine still wants
 * both, and this is what says the engine got exactly what it had. Every value is crossed with every
 * datatype, including combinations that make no semantic sense ({@code ZonedDateTime} as
 * {@code xsd:integer}, a {@code byte[]} as {@code xsd:string}) — those are where a restructured
 * if/else chain would diverge, and where the two implementations must agree on <em>throwing</em> too.
 */
class CanonicalRdfLexicalFormDifferentialTest {

    private static List<Object> values() {
        var direct = ByteBuffer.allocateDirect(4);
        direct.put(new byte[] {0x01, 0x02, 0x03, 0x04});
        direct.flip();

        return new ArrayList<>(List.of(
                "hello",
                "05",
                "+001",
                "-5.9000",
                "",
                "not a number",
                42,
                -7L,
                3.14d,
                0.0d,
                -5.90f,
                Boolean.TRUE,
                Boolean.FALSE,
                new byte[] {(byte) 0xCA, (byte) 0xFE, (byte) 0xBA, (byte) 0xBE},
                new byte[] {},
                ByteBuffer.wrap(new byte[] {(byte) 0x89, 0x50, 0x4E, 0x47}),
                ByteBuffer.wrap(new byte[] {0x00, (byte) 0x89, 0x50, 0x00}, 1, 2),
                ByteBuffer.wrap(new byte[] {0x01, 0x02}).asReadOnlyBuffer(),
                direct,
                ZonedDateTime.of(2026, 4, 22, 12, 0, 0, 0, ZoneId.of("Europe/Berlin")),
                ZonedDateTime.of(2009, 10, 10, 12, 12, 22, 0, ZoneId.of("Europe/Berlin")),
                LocalDateTime.of(2026, 4, 22, 12, 0),
                LocalDateTime.of(2009, 10, 10, 12, 12, 22),
                LocalDate.of(1981, 10, 10),
                LocalTime.parse("22:17:34.000"),
                OffsetTime.parse("22:17:34.885+00:00"),
                OffsetDateTime.parse("2011-08-23T22:17:00.885+05:30"),
                OffsetDateTime.of(2026, 4, 22, 12, 0, 0, 0, ZoneOffset.UTC),
                Instant.parse("2026-04-22T12:00:00Z"),
                Year.of(2026)));
    }

    private static List<IRI> datatypes() {
        var datatypes = new ArrayList<>(List.of(
                XSD.STRING,
                XSD.INTEGER,
                XSD.INT,
                XSD.DECIMAL,
                XSD.DOUBLE,
                XSD.FLOAT,
                XSD.BOOLEAN,
                XSD.HEXBINARY,
                XSD.BASE64BINARY,
                XSD.DATE,
                XSD.TIME,
                XSD.DATETIME,
                XSD.GYEAR,
                XSD.ANYURI,
                RDF.LANGSTRING,
                Values.iri("http://example.org/CustomDatatype")));
        // Null is a datatype the engine really passes: template term maps have no mapped datatype.
        datatypes.add(null);
        return datatypes;
    }

    @Test
    @DisplayName("apply is unchanged by the split, over every value × datatype combination")
    void apply_forEveryValueAndDatatype_matchesTheReferenceImplementation() {
        var actual = CanonicalRdfLexicalForm.get();
        var reference = new ReferenceCanonicalRdfLexicalForm();

        var compared = 0;
        var threw = 0;
        for (var value : values()) {
            for (var datatype : datatypes()) {
                var actualThrowable = catchThrowable(() -> actual.apply(value, datatype));
                var referenceThrowable = catchThrowable(() -> reference.apply(value, datatype));

                var describedAs = "value %s (%s) with datatype %s"
                        .formatted(describe(value), value.getClass().getSimpleName(), datatype);
                if (referenceThrowable != null) {
                    threw++;
                    assertThat(actualThrowable)
                            .as("both must throw for " + describedAs)
                            .isNotNull()
                            .isInstanceOf(referenceThrowable.getClass())
                            .hasMessage(referenceThrowable.getMessage());
                } else {
                    assertThat(actualThrowable)
                            .as("neither must throw for " + describedAs)
                            .isNull();
                    assertThat(actual.apply(value, datatype))
                            .as(describedAs)
                            .isEqualTo(reference.apply(value, datatype));
                }
                compared++;
            }
        }

        // A corpus that never reaches the failure branch would pass while proving nothing about it,
        // and the exception path is half of what the try/catch in this class exists for.
        assertThat(compared).isEqualTo(values().size() * datatypes().size());
        assertThat(threw).as("the corpus must reach the failure branch").isPositive();
    }

    private static String describe(Object value) {
        return value instanceof byte[] bytes ? Arrays.toString(bytes) : value.toString();
    }
}
