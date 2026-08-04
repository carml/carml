package io.carml.logicalview.join.duckdb;

import static org.assertj.core.api.Assertions.assertThat;

import io.carml.logicalview.EvaluatedValues;
import io.carml.logicalview.ViewIteration;
import io.carml.model.ReferenceFormulation;
import io.carml.model.impl.CarmlReferenceFormulation;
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
 * Differential test between {@link JoinBlobCodec} and {@link ReferenceArrowBlobCodec}, the per-row
 * Arrow IPC implementation it replaced.
 *
 * <p>The two produce different <em>bytes</em> by design — that is the whole point of the change — so
 * what is compared is what each round-trip <em>yields</em>: the decoded index, the values map (keys,
 * insertion order, values and their Java types), the natural datatypes and the reference
 * formulations. {@code JoinBlobCodecTest} pins the same contract on hand-written cases; this pins it
 * across a generated corpus that reaches the shapes hand-written cases tend to miss — reference
 * formulations on a subset of keys (so that map is never empty and never mirrors the datatypes map),
 * unicode and empty keys, values long enough to force the writer's buffer to grow, index keys at both the root
 * and nested positions, null values interleaved with present ones, and rows with many fields.
 */
class JoinBlobCodecDifferentialTest {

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
            many.put("field_%02d".formatted(field), field % 3 == 0 ? null : "value_%02d".formatted(field));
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

        return rows;
    }

    private static Row row(String name, int index, Map<String, Object> values, Map<String, IRI> datatypes) {
        return new Row(name, index, values, datatypes, referenceFormulationsFor(values));
    }

    /**
     * Reference formulations for every other key of the row, so the third wire map is non-empty,
     * differently shaped from the natural-datatypes map, and would not survive the two being
     * swapped. Every row in this corpus previously passed {@code Map.of()} here, which left that map
     * untested by the differential corpus entirely.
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

    @ParameterizedTest(name = "parent: {0}")
    @MethodSource("corpus")
    @DisplayName("parent round-trip yields the same result as the Arrow IPC codec")
    void parentRoundTrip_matchesTheArrowCodec(Row row) {
        var parent = ViewIteration.of(row.index(), row.values(), row.referenceFormulations(), row.datatypes());

        var actual = JoinBlobCodec.decodeParent(JoinBlobCodec.encodeParent(parent));
        var reference = ReferenceArrowBlobCodec.decodeParent(ReferenceArrowBlobCodec.encodeParent(parent));

        assertThat(actual.getIndex()).isEqualTo(reference.getIndex());
        assertThat(actual.getKeys()).containsExactlyElementsOf(reference.getKeys());
        for (var key : reference.getKeys()) {
            assertThat(actual.getValue(key)).as("value for key '%s'", key).isEqualTo(reference.getValue(key));
            assertThat(actual.getNaturalDatatype(key))
                    .as("natural datatype for key '%s'", key)
                    .isEqualTo(reference.getNaturalDatatype(key));
            assertThat(actual.getFieldReferenceFormulation(key))
                    .as("reference formulation for key '%s'", key)
                    .isEqualTo(reference.getFieldReferenceFormulation(key));
        }
        // Guards against the natural-datatypes and reference-formulations maps being swapped: they
        // are deliberately differently shaped, so an empty expectation on either side would not hold.
        assertThat(actual.getKeys().stream()
                        .filter(key -> actual.getFieldReferenceFormulation(key).isPresent())
                        .count())
                .as("the corpus must actually carry reference formulations")
                .isEqualTo(row.referenceFormulations().size());
    }

    @ParameterizedTest(name = "child: {0}")
    @MethodSource("corpus")
    @DisplayName("child round-trip yields the same result as the Arrow IPC codec")
    void childRoundTrip_matchesTheArrowCodec(Row row) {
        var child = new EvaluatedValues(row.values(), row.referenceFormulations(), row.datatypes());

        var actual = JoinBlobCodec.decodeChild(JoinBlobCodec.encodeChild(child));
        var reference = ReferenceArrowBlobCodec.decodeChild(ReferenceArrowBlobCodec.encodeChild(child));

        assertThat(actual.values()).containsExactlyEntriesOf(reference.values());
        assertThat(actual.naturalDatatypes()).containsExactlyEntriesOf(reference.naturalDatatypes());
        assertThat(actual.referenceFormulations()).containsExactlyEntriesOf(reference.referenceFormulations());

        // Java types matter: index keys must come back as Integer, everything else as String. An
        // assertion on the maps alone would pass if both sides degraded a value the same way, so the
        // types are asserted against the source row rather than against the reference.
        for (var entry : actual.values().entrySet()) {
            var isIndexKey = "#".equals(entry.getKey()) || entry.getKey().endsWith(".#");
            if (entry.getValue() != null) {
                assertThat(entry.getValue())
                        .as("java type of value for key '%s'", entry.getKey())
                        .isInstanceOf(isIndexKey ? Integer.class : String.class);
            }
        }
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("corpus")
    @DisplayName("the compact blob is materially smaller than the Arrow IPC one")
    void blob_isSmallerThanTheArrowIpcBlob(Row row) {
        var parent = ViewIteration.of(row.index(), row.values(), row.referenceFormulations(), row.datatypes());

        var compact = JoinBlobCodec.encodeParent(parent).length;
        var arrow = ReferenceArrowBlobCodec.encodeParent(parent).length;

        // What the change removes is a per-row *constant* — the schema flatbuffer and record-batch
        // metadata — so the absolute saving is the invariant, not the ratio. Measured across this
        // corpus it is ~1,730 bytes whether the row carries 5 bytes of payload or 12 KB, which is
        // also why the ratio is uninformative: it is 99% on a tiny row and 12% on a huge one, while
        // the bytes removed barely move. A first version of this test asserted the ratio and failed
        // on the two large rows for exactly that reason.
        assertThat(arrow - compact)
                .as("bytes removed for row '%s' (arrow %d, compact %d)", row.name(), arrow, compact)
                .isGreaterThan(1_000);
    }
}
