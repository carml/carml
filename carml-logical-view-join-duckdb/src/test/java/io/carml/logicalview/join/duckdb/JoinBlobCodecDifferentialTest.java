package io.carml.logicalview.join.duckdb;

import static org.assertj.core.api.Assertions.assertThat;

import io.carml.logicalview.EvaluatedValues;
import io.carml.logicalview.ViewIteration;
import io.carml.model.ReferenceFormulation;
import io.carml.model.impl.CarmlReferenceFormulation;
import io.carml.util.CanonicalRdfLexicalForm;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.eclipse.rdf4j.model.IRI;
import org.eclipse.rdf4j.model.vocabulary.XSD;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * Pins what a row yields after a round trip against what the engine would have produced from the
 * original values — {@link CanonicalRdfLexicalForm}, the shared conversion, applied to each field
 * under its own natural datatype.
 *
 * <p>This used to compare against a frozen copy of the codec's own previous implementation. That
 * oracle could only ever prove the codec still behaved as it had, and it did: the copy had drifted
 * several fixes behind the engine, and the differential test agreed with the drift at every step.
 * Comparing against the engine's conversion is what detects drift, because drift is exactly a
 * difference from it.
 *
 * <p>The corpus reaches the shapes hand-written cases tend to miss — reference formulations on a
 * subset of keys (so that map is never empty and never mirrors the datatypes map), unicode and empty
 * keys, values long enough to force the writer's buffer to grow, index keys at both root and nested
 * positions, null values interleaved with present ones, rows with many fields, and every value type
 * whose {@code toString()} would lose the content.
 */
class JoinBlobCodecDifferentialTest {

    /**
     * One codec per test class, mirroring production: a blob's schema id is only meaningful to the
     * registry that issued it, so encode and decode have to share an instance.
     */
    private final JoinBlobCodec codec = new JoinBlobCodec();

    private static final CanonicalRdfLexicalForm LEXICAL_FORM = CanonicalRdfLexicalForm.get();

    private record Row(
            String name,
            int index,
            Map<String, Object> values,
            Map<String, IRI> datatypes,
            Map<String, ReferenceFormulation> referenceFormulations) {

        @Override
        public String toString() {
            return name;
        }
    }

    static List<Row> corpus() {
        var rows = new ArrayList<Row>();

        rows.add(row("empty", 0, new LinkedHashMap<>(), Map.of()));

        rows.add(row("single ascii field", 7, values("name", "value"), Map.of()));

        rows.add(row(
                "index keys at root and nested",
                3,
                values("#", 3, "items.#", 11, "items.label", "x"),
                Map.of("#", XSD.INTEGER, "items.#", XSD.INTEGER)));

        rows.add(row(
                "null values interleaved",
                1,
                values("a", "present", "b", null, "c", "also present", "d", null),
                Map.of("a", XSD.STRING)));

        rows.add(row(
                "unicode keys and values",
                2,
                values("naïve", "葉篤正", "emoji-" + Character.toString(0x1F600), "Zoë Krüger", "", "empty key"),
                Map.of("naïve", XSD.STRING)));

        rows.add(row("empty string value and empty key", 4, values("", "", "k", ""), Map.of("k", XSD.STRING)));

        rows.add(row(
                "value longer than the writer's initial buffer",
                5,
                values("long", "x".repeat(4096), "longer", "ü".repeat(4096)),
                Map.of("long", XSD.STRING)));

        var many = new LinkedHashMap<String, Object>();
        var manyDatatypes = new LinkedHashMap<String, IRI>();
        for (var field = 0; field < 64; field++) {
            // Odd fields are declared xsd:integer, so they carry a value that is one. The engine's
            // conversion is the oracle here and it rejects "value_01" as an integer — as it should,
            // and as it would on the non-spill path too.
            var value = field % 2 == 0 ? "value_%02d".formatted(field) : Integer.toString(field);
            many.put("field_%02d".formatted(field), field % 3 == 0 ? null : value);
            manyDatatypes.put("field_%02d".formatted(field), field % 2 == 0 ? XSD.STRING : XSD.INTEGER);
        }
        rows.add(row("64 fields", 6, many, manyDatatypes));

        rows.add(row(
                "typed values needing canonical forms",
                8,
                values(
                        "bytes",
                        ByteBuffer.wrap(new byte[] {0x00, 0x7F, (byte) 0xFF}),
                        "zoned",
                        ZonedDateTime.of(2026, 8, 4, 12, 30, 0, 0, ZoneOffset.ofHours(2)),
                        "localDateTime",
                        LocalDateTime.of(2026, 8, 4, 12, 30),
                        "localDate",
                        LocalDate.of(2026, 8, 4),
                        "offset",
                        OffsetDateTime.of(2026, 8, 4, 12, 30, 0, 0, ZoneOffset.ofHours(-5)),
                        "instant",
                        Instant.parse("2026-08-04T10:30:00Z"),
                        "integer",
                        42,
                        "double",
                        1.5d,
                        "boolean",
                        Boolean.TRUE),
                Map.of("bytes", XSD.HEXBINARY, "zoned", XSD.DATETIME, "integer", XSD.INTEGER)));

        // The value types whose toString() is unusable, under the datatype that reaches the branch.
        // byte[] is what the SQL evaluator emits for binary columns; the ByteBuffer variants are the
        // shapes ByteBuffer.array() cannot handle.
        var direct = ByteBuffer.allocateDirect(4);
        direct.put(new byte[] {0x01, 0x02, 0x03, 0x04});
        direct.flip();
        rows.add(row(
                "binary values under xsd:hexBinary",
                9,
                values(
                        "byteArray",
                        new byte[] {(byte) 0xCA, (byte) 0xFE, (byte) 0xBA, (byte) 0xBE},
                        "emptyByteArray",
                        new byte[] {},
                        "sliced",
                        ByteBuffer.wrap(new byte[] {(byte) 0xCA, (byte) 0xFE, (byte) 0xBA, (byte) 0xBE}, 2, 2),
                        "readOnly",
                        ByteBuffer.wrap(new byte[] {0x01, 0x02}).asReadOnlyBuffer(),
                        "direct",
                        direct),
                Map.of(
                        "byteArray", XSD.HEXBINARY,
                        "emptyByteArray", XSD.HEXBINARY,
                        "sliced", XSD.HEXBINARY,
                        "readOnly", XSD.HEXBINARY,
                        "direct", XSD.HEXBINARY)));

        // Timestamps landing on a whole minute, whose canonical form loses its seconds field if the
        // conversion goes via toLocalDateTime().toString() — the engine then rejects it outright.
        rows.add(row(
                "timestamps on a whole minute",
                10,
                values(
                        "zonedWholeMinute",
                        ZonedDateTime.of(2026, 4, 22, 12, 0, 0, 0, ZoneOffset.ofHours(2)),
                        "localWholeMinute",
                        LocalDateTime.of(2026, 4, 22, 12, 0),
                        "untypedWholeMinute",
                        LocalDateTime.of(2026, 4, 22, 12, 0)),
                Map.of("zonedWholeMinute", XSD.DATETIME, "localWholeMinute", XSD.DATETIME)));

        // Values a datatype-driven normalization would rewrite. The wire form must leave them alone:
        // the datatype here is the field's natural one, and a template term map has none at all.
        rows.add(row(
                "values normalization would rewrite",
                11,
                values("ratio", 3.14d, "padded", "05", "trailing", "-5.9000"),
                Map.of("ratio", XSD.DOUBLE, "padded", XSD.INTEGER, "trailing", XSD.DECIMAL)));

        return rows;
    }

    private static Row row(String name, int index, Map<String, Object> values, Map<String, IRI> datatypes) {
        return new Row(name, index, values, datatypes, referenceFormulationsFor(values));
    }

    /**
     * Reference formulations for every other key of the row, so the third wire map is non-empty,
     * differently shaped from the natural-datatypes map, and would not survive the two being
     * swapped.
     */
    private static Map<String, ReferenceFormulation> referenceFormulationsFor(Map<String, Object> values) {
        var formulations = new LinkedHashMap<String, ReferenceFormulation>();
        var index = 0;
        for (var key : values.keySet()) {
            if (index++ % 2 == 0) {
                formulations.put(
                        key,
                        CarmlReferenceFormulation.builder()
                                .id("http://example.org/rf/" + index)
                                .build());
            }
        }
        return formulations;
    }

    private static Map<String, Object> values(Object... keysAndValues) {
        var map = new LinkedHashMap<String, Object>();
        for (var i = 0; i < keysAndValues.length; i += 2) {
            map.put((String) keysAndValues[i], keysAndValues[i + 1]);
        }
        return map;
    }

    /**
     * What a value must read as after the round trip: the engine's canonical form, taken from the
     * original value. Index keys are the one place the codec restores a Java type rather than a
     * string, so they are compared as such.
     */
    private static void assertValueMatchesTheEngine(Row row, String key, Object roundTripped) {
        var original = row.values().get(key);
        if (original == null) {
            assertThat(roundTripped).as("null value for key '%s'", key).isNull();
            return;
        }

        var datatype = row.datatypes().get(key);
        var expected = LEXICAL_FORM.apply(original, datatype);
        var viaWire = LEXICAL_FORM.apply(roundTripped, datatype);

        assertThat(viaWire)
                .as("key '%s': engine's lexical form after the round trip", key)
                .isEqualTo(expected);
    }

    @ParameterizedTest(name = "parent: {0}")
    @MethodSource("corpus")
    @DisplayName("a parent round trip yields the lexical forms the engine would have produced")
    void parentRoundTrip_yieldsTheEnginesLexicalForms(Row row) {
        var parent = ViewIteration.of(row.index(), row.values(), row.referenceFormulations(), row.datatypes());

        var decoded = codec.decodeParent(codec.encodeParent(parent));

        assertThat(decoded.getIndex()).isEqualTo(row.index());
        assertThat(decoded.getKeys()).containsExactlyElementsOf(row.values().keySet());
        for (var key : row.values().keySet()) {
            assertValueMatchesTheEngine(row, key, decoded.getValue(key).orElse(null));
            assertThat(decoded.getNaturalDatatype(key))
                    .as("natural datatype for key '%s'", key)
                    .isEqualTo(java.util.Optional.ofNullable(row.datatypes().get(key)));
            assertThat(decoded.getFieldReferenceFormulation(key)
                            .map(formulation -> formulation.getAsResource().stringValue()))
                    .as("reference formulation for key '%s'", key)
                    .isEqualTo(java.util.Optional.ofNullable(
                                    row.referenceFormulations().get(key))
                            .map(formulation -> formulation.getAsResource().stringValue()));
        }
        // Guards against the natural-datatypes and reference-formulations maps being swapped: they
        // are deliberately differently shaped, so an empty expectation on either side would not hold.
        assertThat(decoded.getKeys().stream()
                        .filter(key -> decoded.getFieldReferenceFormulation(key).isPresent())
                        .count())
                .as("the corpus must actually carry reference formulations")
                .isEqualTo(row.referenceFormulations().size());
    }

    @ParameterizedTest(name = "child: {0}")
    @MethodSource("corpus")
    @DisplayName("a child round trip yields the lexical forms the engine would have produced")
    void childRoundTrip_yieldsTheEnginesLexicalForms(Row row) {
        var child = new EvaluatedValues(row.values(), row.referenceFormulations(), row.datatypes());

        var decoded = codec.decodeChild(codec.encodeChild(child));

        assertThat(decoded.values().keySet())
                .containsExactlyElementsOf(row.values().keySet());
        assertThat(decoded.naturalDatatypes()).containsExactlyEntriesOf(row.datatypes());
        assertThat(decoded.referenceFormulations().keySet())
                .containsExactlyElementsOf(row.referenceFormulations().keySet());

        for (var entry : decoded.values().entrySet()) {
            assertValueMatchesTheEngine(row, entry.getKey(), entry.getValue());

            // Java types matter: index keys must come back as Integer, everything else as String.
            var isIndexKey = "#".equals(entry.getKey()) || entry.getKey().endsWith(".#");
            if (entry.getValue() != null) {
                assertThat(entry.getValue())
                        .as("java type of value for key '%s'", entry.getKey())
                        .isInstanceOf(isIndexKey ? Integer.class : String.class);
            }
        }
    }
}
