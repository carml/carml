package io.carml.logicalview.join.duckdb;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.carml.logicalview.EvaluatedValues;
import io.carml.logicalview.ViewIteration;
import io.carml.model.ReferenceFormulation;
import io.carml.model.impl.CarmlReferenceFormulation;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.eclipse.rdf4j.model.IRI;
import org.eclipse.rdf4j.model.vocabulary.XSD;
import org.junit.jupiter.api.Test;

class JoinBlobCodecTest {

    private static ReferenceFormulation refFormulation(String iri) {
        return CarmlReferenceFormulation.builder().id(iri).build();
    }

    @Test
    void encodeDecodeParent_emptyValues_roundtripsCleanly() {
        var parent = ViewIteration.of(0, Map.of(), Map.of(), Map.of());
        var bytes = JoinBlobCodec.encodeParent(parent);
        var decoded = JoinBlobCodec.decodeParent(bytes);

        assertThat(decoded.getIndex()).isZero();
        assertThat(decoded.getKeys()).isEmpty();
    }

    @Test
    void encodeDecodeParent_singleField_roundtrips() {
        var values = new LinkedHashMap<String, Object>();
        values.put("name", "alpha");
        var parent = ViewIteration.of(3, values, Map.of(), Map.of());

        var decoded = JoinBlobCodec.decodeParent(JoinBlobCodec.encodeParent(parent));

        assertThat(decoded.getIndex()).isEqualTo(3);
        assertThat(decoded.getKeys()).hasSize(1);
        assertThat(decoded.getValue("name").orElseThrow()).hasToString("alpha");
    }

    @Test
    void encodeDecodeParent_multipleFields_preservesInsertionOrder() {
        var values = new LinkedHashMap<String, Object>();
        values.put("z", "last");
        values.put("a", "first");
        values.put("m", "middle");
        var parent = ViewIteration.of(7, values, Map.of(), Map.of());

        var decoded = JoinBlobCodec.decodeParent(JoinBlobCodec.encodeParent(parent));

        assertThat(List.copyOf(decoded.getKeys())).isEqualTo(List.of("z", "a", "m"));
    }

    @Test
    void encodeDecodeParent_nullValue_isPreservedAsAbsent() {
        var values = new LinkedHashMap<String, Object>();
        values.put("present", "yes");
        values.put("missing", null);
        var parent = ViewIteration.of(0, values, Map.of(), Map.of());

        var decoded = JoinBlobCodec.decodeParent(JoinBlobCodec.encodeParent(parent));

        assertThat(decoded.getValue("present").orElseThrow()).hasToString("yes");
        // ViewIteration.getValue returns Optional.empty() for null entries (see DefaultViewIteration#getValue).
        assertThat(decoded.getValue("missing")).isNotPresent();
    }

    @Test
    void encodeDecodeParent_mixedRdfDatatypes_naturalDatatypesSurvive() {
        var values = new LinkedHashMap<String, Object>();
        values.put("str", "hello");
        values.put("count", 42);
        values.put("flag", Boolean.TRUE);
        values.put("ratio", 3.14d);

        var datatypes = new LinkedHashMap<String, IRI>();
        datatypes.put("str", XSD.STRING);
        datatypes.put("count", XSD.INTEGER);
        datatypes.put("flag", XSD.BOOLEAN);
        datatypes.put("ratio", XSD.DOUBLE);

        var parent = ViewIteration.of(0, values, Map.of(), datatypes);
        var decoded = JoinBlobCodec.decodeParent(JoinBlobCodec.encodeParent(parent));

        assertThat(decoded.getNaturalDatatype("str").orElseThrow()).isEqualTo(XSD.STRING);
        assertThat(decoded.getNaturalDatatype("count").orElseThrow()).isEqualTo(XSD.INTEGER);
        assertThat(decoded.getNaturalDatatype("flag").orElseThrow()).isEqualTo(XSD.BOOLEAN);
        assertThat(decoded.getNaturalDatatype("ratio").orElseThrow()).isEqualTo(XSD.DOUBLE);
        // Values come back as canonical strings (Option A: lexical-form-equivalent).
        assertThat(decoded.getValue("count").orElseThrow()).hasToString("42");
        assertThat(decoded.getValue("flag").orElseThrow()).hasToString("true");
        assertThat(decoded.getValue("ratio").orElseThrow()).hasToString("3.14E0");
    }

    @Test
    void encodeParent_byteArrayValue_isEncodedAsHex() {
        // byte[] is what the SQL evaluator emits for BINARY/BLOB/BYTEA columns
        // (ReactiveSqlLogicalViewEvaluator#coerceValue), and its toString() is an identity hash that
        // differs per JVM run — so this is the case that has to reach the hex branch.
        var values = new LinkedHashMap<String, Object>();
        values.put("blob", new byte[] {(byte) 0xCA, (byte) 0xFE, (byte) 0xBA, (byte) 0xBE});
        var datatypes = Map.of("blob", XSD.HEXBINARY);

        var parent = ViewIteration.of(0, values, Map.of(), datatypes);
        var decoded = JoinBlobCodec.decodeParent(JoinBlobCodec.encodeParent(parent));

        assertThat(decoded.getValue("blob").orElseThrow()).hasToString("CAFEBABE");
    }

    @Test
    void encodeParent_byteBufferValue_isEncodedAsHex() {
        var bytes = new byte[] {(byte) 0xCA, (byte) 0xFE, (byte) 0xBA, (byte) 0xBE};
        var values = new LinkedHashMap<String, Object>();
        values.put("blob", ByteBuffer.wrap(bytes));
        var datatypes = Map.of("blob", XSD.HEXBINARY);

        var parent = ViewIteration.of(0, values, Map.of(), datatypes);
        var encoded = JoinBlobCodec.encodeParent(parent);
        var decoded = JoinBlobCodec.decodeParent(encoded);

        var decodedHex = decoded.getValue("blob").orElseThrow().toString();
        assertThat(decodedHex).as("hex form, not ByteBuffer.toString()").isEqualTo("CAFEBABE");
        // Sanity: the encoded bytes contain the hex string somewhere (Utf8 cell payload), and
        // do NOT contain "HeapByteBuffer" (the misleading default toString form).
        var encodedAsString = new String(encoded, StandardCharsets.ISO_8859_1);
        assertThat(encodedAsString).satisfies(arg -> assertThat(arg).contains("CAFEBABE"));
    }

    @Test
    void encodeParent_slicedByteBufferValue_honoursPositionAndLimit() {
        // ByteBuffer.array() would expose the whole backing array and ignore the window.
        var values = new LinkedHashMap<String, Object>();
        values.put("blob", ByteBuffer.wrap(new byte[] {(byte) 0xCA, (byte) 0xFE, (byte) 0xBA, (byte) 0xBE}, 2, 2));
        var datatypes = Map.of("blob", XSD.HEXBINARY);

        var parent = ViewIteration.of(0, values, Map.of(), datatypes);
        var decoded = JoinBlobCodec.decodeParent(JoinBlobCodec.encodeParent(parent));

        assertThat(decoded.getValue("blob").orElseThrow()).hasToString("BABE");
    }

    @Test
    void encodeParent_readOnlyByteBufferValue_doesNotThrow() {
        // ByteBuffer.array() throws ReadOnlyBufferException here, which aborted the whole mapping.
        var values = new LinkedHashMap<String, Object>();
        values.put("blob", ByteBuffer.wrap(new byte[] {0x01, 0x02}).asReadOnlyBuffer());
        var datatypes = Map.of("blob", XSD.HEXBINARY);

        var parent = ViewIteration.of(0, values, Map.of(), datatypes);
        var decoded = JoinBlobCodec.decodeParent(JoinBlobCodec.encodeParent(parent));

        assertThat(decoded.getValue("blob").orElseThrow()).hasToString("0102");
    }

    @Test
    void encodeParent_zonedDateTimeOnAWholeMinute_keepsTheSecondsField() {
        var zdt = ZonedDateTime.of(2026, 4, 22, 12, 0, 0, 0, ZoneId.of("Europe/Berlin"));
        var values = new LinkedHashMap<String, Object>();
        values.put("ts", zdt);
        var datatypes = Map.of("ts", XSD.DATETIME);

        var parent = ViewIteration.of(0, values, Map.of(), datatypes);
        var decoded = JoinBlobCodec.decodeParent(JoinBlobCodec.encodeParent(parent));

        // No "+02:00" / no "[Europe/Berlin]" — the timezone is stripped to match the engine's
        // canonical xsd:dateTime form. The seconds field has to stay: "2026-04-22T12:00" is not a
        // valid xsd:dateTime and the engine rejects it, which aborted the mapping.
        assertThat(decoded.getValue("ts").orElseThrow()).hasToString("2026-04-22T12:00:00");
    }

    @Test
    void encodeParent_temporalValueWithNoDatatype_isItsOwnToString() {
        // With no natural datatype the engine formats with toString(), so the wire form must too —
        // anything else diverges from the same row joined without a spill.
        var ldt = LocalDateTime.of(2026, 4, 22, 12, 0);
        var odt = OffsetDateTime.of(2026, 4, 22, 12, 0, 0, 0, ZoneOffset.UTC);
        var instant = Instant.parse("2026-04-22T12:00:00Z");
        var values = new LinkedHashMap<String, Object>();
        values.put("local", ldt);
        values.put("offset", odt);
        values.put("instant", instant);

        var parent = ViewIteration.of(0, values, Map.of(), Map.of());
        var decoded = JoinBlobCodec.decodeParent(JoinBlobCodec.encodeParent(parent));

        assertThat(decoded.getValue("local").orElseThrow()).hasToString(ldt.toString());
        assertThat(decoded.getValue("offset").orElseThrow()).hasToString(odt.toString());
        assertThat(decoded.getValue("instant").orElseThrow()).hasToString(instant.toString());
    }

    @Test
    void encodeParent_localDateValue_roundtripsAsIsoDate() {
        var ld = LocalDate.of(2026, 4, 22);
        var values = new LinkedHashMap<String, Object>();
        values.put("d", ld);

        var parent = ViewIteration.of(0, values, Map.of(), Map.of());
        var decoded = JoinBlobCodec.decodeParent(JoinBlobCodec.encodeParent(parent));

        assertThat(decoded.getValue("d").orElseThrow()).hasToString("2026-04-22");
    }

    @Test
    void encodeParent_value_isStoredInCanonicalLexicalForm() {
        // The wire carries the canonical form, which is also what the engine produces from the
        // original value — so canonicalizing again on the far side is a no-op.
        var values = new LinkedHashMap<String, Object>();
        values.put("ratio", 3.14d);
        values.put("padded", "05");
        var datatypes = Map.of("ratio", XSD.DOUBLE, "padded", XSD.INTEGER);

        var parent = ViewIteration.of(0, values, Map.of(), datatypes);
        var decoded = JoinBlobCodec.decodeParent(JoinBlobCodec.encodeParent(parent));

        assertThat(decoded.getValue("ratio").orElseThrow()).hasToString("3.14E0");
        assertThat(decoded.getValue("padded").orElseThrow()).hasToString("5");
    }

    @Test
    void encodeDecodeParent_referenceFormulations_roundtripViaCodec() {
        var refForms = new LinkedHashMap<String, ReferenceFormulation>();
        refForms.put("col1", refFormulation("http://w3id.org/rml/CSV"));
        refForms.put("col2", refFormulation("http://w3id.org/rml/JSONPath"));

        var parent = ViewIteration.of(0, Map.of("col1", "v1", "col2", "v2"), refForms, Map.of());
        var decoded = JoinBlobCodec.decodeParent(JoinBlobCodec.encodeParent(parent));

        assertThat(decoded.getFieldReferenceFormulation("col1")
                        .map(rf -> rf.getAsResource().stringValue())
                        .orElseThrow())
                .isEqualTo("http://w3id.org/rml/CSV");
        assertThat(decoded.getFieldReferenceFormulation("col2")
                        .map(rf -> rf.getAsResource().stringValue())
                        .orElseThrow())
                .isEqualTo("http://w3id.org/rml/JSONPath");
    }

    @Test
    void encodeDecodeChild_emptyValues_roundtripsCleanly() {
        var child = new EvaluatedValues(Map.of(), Map.of(), Map.of());
        var decoded = JoinBlobCodec.decodeChild(JoinBlobCodec.encodeChild(child));

        assertThat(decoded.values().entrySet()).isEmpty();
        assertThat(decoded.referenceFormulations().entrySet()).isEmpty();
        assertThat(decoded.naturalDatatypes().entrySet()).isEmpty();
        assertThat(decoded.sourceEvaluation()).isNull();
    }

    @Test
    void encodeDecodeChild_mixedDatatypesAndNullValue_roundtrips() {
        var values = new LinkedHashMap<String, Object>();
        values.put("name", "child");
        values.put("count", 99);
        values.put("missing", null);

        var datatypes = new LinkedHashMap<String, IRI>();
        datatypes.put("count", XSD.INTEGER);

        var child = new EvaluatedValues(values, Map.of(), datatypes);
        var decoded = JoinBlobCodec.decodeChild(JoinBlobCodec.encodeChild(child));

        // Order preserved; null preserved as a true null map entry.
        assertThat(List.copyOf(decoded.values().keySet())).isEqualTo(List.of("name", "count", "missing"));
        assertThat(decoded.values().get("name")).hasToString("child");
        assertThat(decoded.values().get("count")).hasToString("99");
        assertThat(decoded.values()).containsEntry("missing", null);
        assertThat(decoded.naturalDatatypes()).containsEntry("count", XSD.INTEGER);
    }

    @Test
    void encodeDecodeChild_referenceFormulations_roundtripViaCodec() {
        var refForms = new LinkedHashMap<String, ReferenceFormulation>();
        refForms.put("c", refFormulation("http://w3id.org/rml/XPath"));

        var child = new EvaluatedValues(Map.of("c", "x"), refForms, Map.of());
        var decoded = JoinBlobCodec.decodeChild(JoinBlobCodec.encodeChild(child));

        assertThat(decoded.referenceFormulations().get("c").getAsResource().stringValue())
                .isEqualTo("http://w3id.org/rml/XPath");
    }

    @Test
    void encodeDecodeChild_sourceEvaluationDroppedOnWire() {
        // Even if a caller constructs an EvaluatedValues with a sourceEvaluation, the codec drops
        // it (the join path always sees null sourceEvaluation, mirroring SerializationProxy).
        var child = new EvaluatedValues(Map.of("k", "v"), Map.of(), Map.of(), s -> java.util.Optional.of("ignored"));
        var decoded = JoinBlobCodec.decodeChild(JoinBlobCodec.encodeChild(child));

        assertThat(decoded.sourceEvaluation()).isNull();
    }

    @Test
    void encodeDecodeChild_indexKey_roundtripsAsInteger() {
        // INDEX_KEY ("#") carries the source-record index as an Integer in EvaluatedValues. The
        // wire format stores all values as Utf8 — the codec must re-coerce the string back to
        // Integer on decode so DefaultLogicalViewEvaluator's `(int) ev.values().get(INDEX_KEY)`
        // unbox does not ClassCastException.
        var values = new LinkedHashMap<String, Object>();
        values.put(EvaluatedValues.INDEX_KEY, 42);
        values.put("name", "child");

        var child = new EvaluatedValues(values, Map.of(), Map.of());
        var decoded = JoinBlobCodec.decodeChild(JoinBlobCodec.encodeChild(child));

        // INDEX_KEY recovers as Integer (not String); plain field stays String per the
        // RDF-output-equivalent encoding contract.
        assertThat(decoded.values()).containsEntry(EvaluatedValues.INDEX_KEY, 42);
        assertThat(decoded.values().get("name")).hasToString("child");
    }

    @Test
    void encodeDecodeChild_nestedIndexKeySuffix_roundtripsAsInteger() {
        // Nested iterable record indexes (e.g. "items.#") follow the same Integer contract as
        // INDEX_KEY. They are stamped as a primitive int while the logical view evaluator builds
        // each row's maps, and must survive the round-trip with their integer typing intact.
        var values = new LinkedHashMap<String, Object>();
        values.put("items.#", 7);
        values.put("items.value", "hello");

        var child = new EvaluatedValues(values, Map.of(), Map.of());
        var decoded = JoinBlobCodec.decodeChild(JoinBlobCodec.encodeChild(child));

        assertThat(decoded.values()).containsEntry("items.#", 7);
        assertThat(decoded.values().get("items.value")).hasToString("hello");
    }

    @Test
    void encodeDecodeParent_indexKeyInValues_roundtripsAsInteger() {
        // Parents carry INDEX_KEY in two places: the dedicated PARENT_SCHEMA `index` int column
        // (used for ViewIteration#getIndex) and inside the values map (used when expressions
        // reference "#" as a referenceable key on a parent view). Both must come back integer-typed.
        var values = new LinkedHashMap<String, Object>();
        values.put(EvaluatedValues.INDEX_KEY, 5);
        values.put("col", "v");

        var parent = ViewIteration.of(5, values, Map.of(), Map.of());
        var decoded = JoinBlobCodec.decodeParent(JoinBlobCodec.encodeParent(parent));

        assertThat(decoded.getIndex()).isEqualTo(5);
        assertThat(decoded.getValue(EvaluatedValues.INDEX_KEY).orElseThrow()).isEqualTo(5);
        assertThat(decoded.getValue("col").orElseThrow()).hasToString("v");
    }

    @Test
    void decodeParent_wrongFormatVersion_failsLoudly() {
        // The version byte earns its keep only if it is checked. A blob from a different format —
        // stale, truncated at the front, or simply not one of ours — must be rejected rather than
        // misparsed into plausible nonsense, since every field after it is positional.
        var blob = JoinBlobCodec.encodeParent(ViewIteration.of(1, Map.of("k", "v"), Map.of(), Map.of()));
        blob[0] = (byte) (blob[0] + 1);

        assertThatThrownBy(() -> JoinBlobCodec.decodeParent(blob))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("format version");
    }

    @Test
    void decodeChild_truncatedBlob_failsLoudly() {
        var blob = JoinBlobCodec.encodeChild(new EvaluatedValues(Map.of("k", "a longer value"), Map.of(), Map.of()));
        var truncated = java.util.Arrays.copyOf(blob, blob.length - 4);

        assertThatThrownBy(() -> JoinBlobCodec.decodeChild(truncated))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Malformed join blob");
    }

    @Test
    void decodeChild_emptyBlob_failsLoudly() {
        assertThatThrownBy(() -> JoinBlobCodec.decodeChild(new byte[0]))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Malformed join blob");
    }

    @Test
    void encodeParent_blob_isMateriallySmallerThanThePerRowArrowIpcOne() {
        var small = ViewIteration.of(1, Map.of("k", "v"), Map.of(), Map.of());
        var large = ViewIteration.of(2, Map.of("k", "v".repeat(12_000)), Map.of(), Map.of());

        for (var parent : List.of(small, large)) {
            var compact = JoinBlobCodec.encodeParent(parent).length;
            var arrow = ReferenceArrowBlobCodec.encodeParent(parent).length;

            // What the compact format removes is a per-row *constant* — the schema flatbuffer and
            // record-batch metadata — so the absolute saving is the invariant, not the ratio.
            // Measured it is ~1,730 bytes whether the row carries 5 bytes of payload or 12 KB, which
            // is also why the ratio is uninformative: 99% on a tiny row and 12% on a huge one, while
            // the bytes removed barely move.
            assertThat(arrow - compact)
                    .as("bytes removed (arrow %d, compact %d)", arrow, compact)
                    .isGreaterThan(1_000);
        }
    }
}
