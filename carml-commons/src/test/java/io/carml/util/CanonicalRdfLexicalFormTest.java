package io.carml.util;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.ByteBuffer;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.OffsetTime;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.stream.Stream;
import org.eclipse.rdf4j.model.IRI;
import org.eclipse.rdf4j.model.vocabulary.XSD;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

class CanonicalRdfLexicalFormTest {

    static Stream<Arguments> rdfLexicalFormTestArgs() {
        return Stream.of(
                Arguments.of(.224, XSD.DECIMAL, "0.224"),
                Arguments.of("+001", XSD.DECIMAL, "1.0"), // different
                // from
                // https://www.w3.org/TR/r2rml/#xsd-summary
                Arguments.of(42.0, XSD.DECIMAL, "42.0"), // different from https://www.w3.org/TR/r2rml/#xsd-summary
                Arguments.of("-5.9000", XSD.DECIMAL, "-5.9"),
                Arguments.of("05", XSD.INTEGER, "5"),
                Arguments.of(+333, XSD.INTEGER, "333"),
                Arguments.of("00", XSD.INTEGER, "0"),
                Arguments.of(-5.90, XSD.DOUBLE, "-5.9E0"),
                Arguments.of(+0.00014770215000, XSD.DOUBLE, "1.4770215E-4"),
                Arguments.of(+01E+3, XSD.DOUBLE, "1.0E3"),
                Arguments.of(100.0, XSD.DOUBLE, "1.0E2"),
                Arguments.of(0, XSD.DOUBLE, "0.0E0"),
                Arguments.of(1, XSD.BOOLEAN, "true"),
                Arguments.of(0, XSD.BOOLEAN, "false"),
                Arguments.of(OffsetTime.parse("22:17:34.885+00:00"), XSD.TIME, "22:17:34.885Z"),
                Arguments.of(LocalTime.parse("22:17:34.000"), XSD.TIME, "22:17:34.0"),
                Arguments.of(OffsetTime.parse("22:17:34.1+01:00"), XSD.TIME, "22:17:34.1+01:00"),
                Arguments.of(
                        OffsetDateTime.parse("2011-08-23T22:17:00.000+00:00"), XSD.DATETIME, "2011-08-23T22:17:00Z"),
                Arguments.of(
                        OffsetDateTime.parse("2011-08-23T22:17:00.885+05:30"),
                        XSD.DATETIME,
                        "2011-08-23T16:47:00.885Z"),
                Arguments.of(
                        ZonedDateTime.of(2009, 10, 10, 12, 12, 22, 0, ZoneId.of("Europe/Berlin")),
                        XSD.DATETIME,
                        "2009-10-10T12:12:22"),
                Arguments.of(LocalDateTime.of(2009, 10, 10, 12, 12, 22), XSD.DATETIME, "2009-10-10T12:12:22"),
                Arguments.of(LocalDate.of(1981, 10, 10), XSD.DATE, "1981-10-10"),
                Arguments.of(new byte[] {(byte) 0x89, 0x50, 0x4E, 0x47}, XSD.HEXBINARY, "89504E47"),
                Arguments.of(new byte[] {}, XSD.HEXBINARY, ""),
                Arguments.of(ByteBuffer.wrap(new byte[] {(byte) 0x89, 0x50, 0x4E, 0x47}), XSD.HEXBINARY, "89504E47"),
                Arguments.of(ByteBuffer.wrap(new byte[] {0x00, (byte) 0x89, 0x50, 0x00}, 1, 2), XSD.HEXBINARY, "8950"),
                // A timestamp landing on a whole minute. Its canonical form must carry the seconds
                // field, because XMLDatatypeUtil rejects "2026-04-22T12:00" as xsd:dateTime.
                Arguments.of(
                        ZonedDateTime.of(2026, 4, 22, 12, 0, 0, 0, ZoneId.of("Europe/Berlin")),
                        XSD.DATETIME,
                        "2026-04-22T12:00:00"),
                Arguments.of(LocalDateTime.of(2026, 4, 22, 12, 0), XSD.DATETIME, "2026-04-22T12:00:00"),
                // No datatype: the value's own toString(), whatever it happens to be.
                Arguments.of(LocalDateTime.of(2026, 4, 22, 12, 0), null, "2026-04-22T12:00"),
                Arguments.of("05", null, "05"),
                Arguments.of(3.14d, null, "3.14"));
    }

    @ParameterizedTest
    @MethodSource("rdfLexicalFormTestArgs")
    void givenValueAndDatatype_whenApply_thenReturnExpectedLexicalForm(Object value, IRI datatype, String expected) {
        // Given
        var lexicalForm = CanonicalRdfLexicalForm.get();

        // When
        String result = lexicalForm.apply(value, datatype);

        // Then
        assertThat(result).isEqualTo(expected);
    }

    @Test
    @DisplayName("a read-only buffer is hex-printed rather than throwing")
    void apply_readOnlyByteBuffer_isHexPrinted() {
        // ByteBuffer.array() throws ReadOnlyBufferException; duplicate().get(...) does not.
        var readOnly = ByteBuffer.wrap(new byte[] {0x01, 0x02}).asReadOnlyBuffer();

        assertThat(CanonicalRdfLexicalForm.get().apply(readOnly, XSD.HEXBINARY)).isEqualTo("0102");
    }

    @Test
    @DisplayName("a direct buffer is hex-printed rather than throwing")
    void apply_directByteBuffer_isHexPrinted() {
        // ByteBuffer.array() throws UnsupportedOperationException on a direct buffer.
        var direct = ByteBuffer.allocateDirect(4);
        direct.put(new byte[] {0x01, 0x02, 0x03, 0x04});
        direct.flip();

        assertThat(CanonicalRdfLexicalForm.get().apply(direct, XSD.HEXBINARY)).isEqualTo("01020304");
    }

    @Test
    void apply_valueThatCannotBeNormalized_throwsWithValueAndDatatypeInTheMessage() {
        assertThatThrownBy(() -> CanonicalRdfLexicalForm.get().apply("not a number", XSD.INTEGER))
                .isInstanceOf(RdfLexicalFormException.class)
                .hasMessageContaining("not a number")
                .hasMessageContaining(XSD.INTEGER.stringValue())
                .hasCauseInstanceOf(RuntimeException.class);
    }

    /**
     * The property the spillable join depends on: canonicalizing an already-canonical form under the
     * same datatype must be a no-op. Without it, a row that crosses a string-only wire would produce
     * different RDF from the same row that does not.
     */
    @ParameterizedTest
    @MethodSource("rdfLexicalFormTestArgs")
    @DisplayName("apply is idempotent under the same datatype")
    void apply_appliedTwice_equalsApplyingOnce(Object value, IRI datatype, String ignoredExpected) {
        var lexicalForm = CanonicalRdfLexicalForm.get();

        var once = lexicalForm.apply(value, datatype);

        assertThat(lexicalForm.apply(once, datatype)).isEqualTo(once);
    }
}
