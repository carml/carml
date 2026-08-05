package io.carml.logicalview.join.duckdb;

import io.carml.logicalview.EvaluatedValues;
import io.carml.logicalview.ReferenceFormulationCodec;
import io.carml.logicalview.ViewIteration;
import io.carml.model.ReferenceFormulation;
import io.carml.util.CanonicalRdfLexicalForm;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.function.BiFunction;
import org.eclipse.rdf4j.model.IRI;
import org.eclipse.rdf4j.model.util.Values;

/**
 * Encodes / decodes {@link ViewIteration} and {@link EvaluatedValues} as DuckDB BLOB column payloads
 * for {@link DuckDbJoinExecutor}, using a compact length-prefixed binary layout.
 *
 * <p>The wire form stores all values as UTF-8 strings with a parallel {@code natural datatypes} map
 * of IRI strings. What makes that RDF-output-equivalent to the {@code Map<String, Object>} it
 * replaces is that the engine's lexical-form generation is datatype-driven rather than
 * Java-runtime-type-driven — with one exception, the handful of runtime types whose {@code
 * toString()} loses the content ({@code byte[]} and {@code ByteBuffer} under {@code xsd:hexBinary},
 * and every {@code TemporalAccessor}). {@link CanonicalRdfLexicalForm} is applied here at encode
 * time so those survive; the engine applies it again on the far side under the same datatype, which
 * is a no-op because the conversion is idempotent.
 *
 * <p>What the wire cannot carry is the value's Java <em>type</em>, and the engine inspects it in one
 * place: the {@code TemporalAccessor} branch, which — unlike the {@code xsd:hexBinary} branch beside
 * it — fires for any non-null datatype. A temporal value therefore has to arrive with the same
 * natural datatype it left with, which it does, since that map travels alongside.
 *
 * <p>{@link EvaluatedValues#sourceEvaluation()} is dropped on the wire — it is always {@code null}
 * in the join path.
 *
 * <p><b>Why not Arrow IPC.</b> This codec used to write one Arrow IPC stream per row, each with its
 * own {@code RootAllocator} and {@code VectorSchemaRoot}. Arrow IPC is a <em>batch</em> format: on
 * this schema a one-row stream measured 1,752 bytes where the marginal cost of a row is 68, so ~96%
 * of every blob was schema flatbuffer and record-batch metadata, and the matching share of the CPU
 * was framing rather than payload. A blob here is opaque to the join SQL — it is stored in a
 * {@code BLOB} column and handed back untouched — so the container is free to be whatever is
 * cheapest, and at one row per blob a columnar format buys nothing.
 *
 * <p><b>Layout.</b> A version byte, then for a parent the {@code int} index, then the {@code int}
 * schema id, then — only when that id is {@link JoinSchemaRegistry#INLINE_SCHEMA} — the natural
 * datatype and reference formulation maps, then the values map. Each map is an entry count followed
 * by that many key-value pairs; each string is a byte length followed by its UTF-8 bytes, with length
 * {@value #NULL_LENGTH} denoting {@code null}. Keys are never null (null-keyed entries are dropped
 * at encode time, as they were before); only a value in the values map may be.
 *
 * <p><b>Why the shape is a reference and not two maps.</b> Both of those maps describe the view, not
 * the row, and re-sending them per row cost 66% of an S7 parent blob (119 bytes of 179) and 45.7% of
 * that scenario's CPU — mostly re-parsing the same {@code xsd:integer} IRI text through full RFC 3987
 * validation, once per row. {@link JoinSchemaRegistry} interns them instead, and the blob carries an
 * id. The registry is capped; past the cap it hands back {@code INLINE_SCHEMA} and the maps go into
 * the blob exactly as they used to, so a mapping whose shape genuinely varies per row degrades to the
 * old size and speed rather than growing memory without bound.
 *
 * <p>That reference is only meaningful to the registry that issued it, which is why this class is no
 * longer static: one instance belongs to one {@link DuckDbJoinExecutor}. The blobs live in a DuckDB
 * temp table for the duration of a single join and are never persisted, so writer and reader are
 * always the same instance and the format needs no backward compatibility. The version byte is there
 * so that a malformed or stale blob fails immediately and legibly rather than being misparsed into
 * plausible nonsense.
 */
final class JoinBlobCodec {

    /**
     * Held rather than obtained per call: {@code get()} allocates, and this runs once per value per
     * join row per side.
     */
    private static final CanonicalRdfLexicalForm CANONICAL_LEXICAL_FORM = CanonicalRdfLexicalForm.get();

    private static final byte FORMAT_VERSION = 2;

    /** String length marking a {@code null} value; no real string can have a negative length. */
    private static final int NULL_LENGTH = -1;

    /** Comfortably holds a typical join row without a growth step. */
    private static final int INITIAL_CAPACITY = 256;

    private final JoinSchemaRegistry schemas;

    JoinBlobCodec() {
        this(new JoinSchemaRegistry());
    }

    JoinBlobCodec(JoinSchemaRegistry schemas) {
        this.schemas = schemas;
    }

    /** Encodes a parent {@link ViewIteration} as a blob. */
    byte[] encodeParent(ViewIteration parent) {
        var naturalDatatypes = collectNaturalDatatypes(parent);
        var referenceFormulations = collectReferenceFormulations(parent);
        var writer = new BlobWriter();
        writer.writeByte(FORMAT_VERSION);
        writer.writeInt(parent.getIndex());
        writeSchema(writer, naturalDatatypes, referenceFormulations);
        writeValueMap(writer, collectValues(parent), naturalDatatypes);
        return writer.toByteArray();
    }

    /** Encodes a child {@link EvaluatedValues} row as a blob. */
    byte[] encodeChild(EvaluatedValues child) {
        var writer = new BlobWriter();
        writer.writeByte(FORMAT_VERSION);
        writeSchema(writer, child.naturalDatatypes(), child.referenceFormulations());
        writeValueMap(writer, child.values(), child.naturalDatatypes());
        return writer.toByteArray();
    }

    /** Decodes a parent blob back into a {@link ViewIteration}. */
    ViewIteration decodeParent(byte[] bytes) {
        var reader = new BlobReader(bytes);
        reader.readAndCheckVersion();
        var index = reader.readInt();
        var schema = readSchema(reader);
        var values = readValueMap(reader);
        // The copied forms are already Map.copyOf results, so ViewIteration.of's defensive copy of
        // each returns the very same instance instead of rebuilding a map per row.
        return ViewIteration.of(index, values, schema.copiedFormulations(), schema.copiedDatatypes());
    }

    /** Decodes a child blob back into an {@link EvaluatedValues}. */
    EvaluatedValues decodeChild(byte[] bytes) {
        var reader = new BlobReader(bytes);
        reader.readAndCheckVersion();
        var schema = readSchema(reader);
        var values = readValueMap(reader);
        // EvaluatedValues is a record and stores what it is given, so these hand the shared,
        // insertion-ordered maps straight through — no copy, and the iteration order the inline
        // form produced is preserved.
        return new EvaluatedValues(values, schema.formulations(), schema.datatypes());
    }

    /**
     * Writes the shape as an id, or as the two maps inline when the registry declines to intern it.
     * Interning is the whole point of the format, but declining has to stay cheap and correct: a
     * mapping whose shape varies per row must degrade to the old encoding rather than grow the
     * registry without bound.
     */
    private void writeSchema(
            BlobWriter writer,
            Map<String, IRI> naturalDatatypes,
            Map<String, ReferenceFormulation> referenceFormulations) {
        var datatypes = naturalDatatypes == null ? Map.<String, IRI>of() : naturalDatatypes;
        var formulations =
                referenceFormulations == null ? Map.<String, ReferenceFormulation>of() : referenceFormulations;

        var schemaId = schemas.idFor(datatypes, formulations);
        writer.writeInt(schemaId);
        if (schemaId != JoinSchemaRegistry.INLINE_SCHEMA) {
            return;
        }
        writeStringMap(writer, toIriStringMap(datatypes));
        writeStringMap(writer, ReferenceFormulationCodec.toIris(formulations));
    }

    private JoinSchemaRegistry.Schema readSchema(BlobReader reader) {
        var schemaId = reader.readInt();
        if (schemaId == JoinSchemaRegistry.INLINE_SCHEMA) {
            return JoinSchemaRegistry.Schema.of(
                    readIriMap(reader), ReferenceFormulationCodec.fromIris(readStringMap(reader)));
        }
        var schema = schemas.schemaFor(schemaId);
        if (schema == null) {
            // Only reachable from a blob this registry did not write — a stale table, or a codec
            // paired with the wrong executor. Fail here rather than hand back an empty shape, which
            // would silently strip every datatype from the row and change the RDF.
            throw new IllegalStateException("Malformed join blob: unknown schema id %d (registry holds %d)"
                    .formatted(schemaId, schemas.size()));
        }
        return schema;
    }

    private static Map<String, Object> collectValues(ViewIteration parent) {
        var values = new LinkedHashMap<String, Object>();
        for (var key : parent.getKeys()) {
            values.put(key, parent.getValue(key).orElse(null));
        }
        return values;
    }

    private static Map<String, IRI> collectNaturalDatatypes(ViewIteration parent) {
        var datatypes = new LinkedHashMap<String, IRI>();
        for (var key : parent.getKeys()) {
            parent.getNaturalDatatype(key).ifPresent(iri -> datatypes.put(key, iri));
        }
        return datatypes;
    }

    private static Map<String, ReferenceFormulation> collectReferenceFormulations(ViewIteration parent) {
        var formulations = new LinkedHashMap<String, ReferenceFormulation>();
        for (var key : parent.getKeys()) {
            parent.getFieldReferenceFormulation(key).ifPresent(rf -> formulations.put(key, rf));
        }
        return formulations;
    }

    /**
     * Writes the values map, each value converted under its own field's natural datatype. A null key
     * drops the entry; a null value is kept, since the absence of a value for a present key is
     * meaningful downstream.
     */
    private static void writeValueMap(
            BlobWriter writer, Map<String, Object> entries, Map<String, IRI> naturalDatatypes) {
        if (entries == null || entries.isEmpty()) {
            writer.writeInt(0);
            return;
        }
        var datatypes = naturalDatatypes == null ? Map.<String, IRI>of() : naturalDatatypes;
        var countPosition = writer.reserveInt();
        var written = 0;
        for (var entry : entries.entrySet()) {
            if (entry.getKey() == null) {
                continue;
            }
            writer.writeString(entry.getKey());
            writer.writeString(wireString(entry.getValue(), datatypes.get(entry.getKey())));
            written++;
        }
        writer.setInt(countPosition, written);
    }

    /** Writes a string map. Entries with a null key or a null value are dropped. */
    private static void writeStringMap(BlobWriter writer, Map<String, String> entries) {
        if (entries == null || entries.isEmpty()) {
            writer.writeInt(0);
            return;
        }
        var countPosition = writer.reserveInt();
        var written = 0;
        for (var entry : entries.entrySet()) {
            if (entry.getKey() == null || entry.getValue() == null) {
                continue;
            }
            writer.writeString(entry.getKey());
            writer.writeString(entry.getValue());
            written++;
        }
        writer.setInt(countPosition, written);
    }

    private static Map<String, String> toIriStringMap(Map<String, IRI> entries) {
        if (entries == null || entries.isEmpty()) {
            return Map.of();
        }
        var result = new LinkedHashMap<String, String>(entries.size());
        for (var entry : entries.entrySet()) {
            if (entry.getKey() == null || entry.getValue() == null) {
                continue;
            }
            result.put(entry.getKey(), entry.getValue().stringValue());
        }
        return result;
    }

    private static Map<String, Object> readValueMap(BlobReader reader) {
        // Index keys ("#" and "*.#") carry the source-record index as an Integer in EvaluatedValues;
        // the wire form stores all values as strings, so they are parsed back here. Other values stay
        // as String — downstream RDF lexical-form generation is datatype-driven, not
        // Java-runtime-type-driven.
        //
        // This is now belt and braces rather than load-bearing: DefaultLogicalViewEvaluator routes
        // every index read through resolveIndexValue, which accepts Number or String precisely
        // because a spillable join may have round-tripped the value through a wire format. Restoring
        // the type here keeps what callers observe identical either way.
        return readMap(reader, JoinBlobCodec::reinterpretValueByKey);
    }

    private static Object reinterpretValueByKey(String key, String rawValue) {
        if (rawValue != null && isIndexKey(key)) {
            try {
                return Integer.valueOf(rawValue);
            } catch (NumberFormatException nfe) {
                // Should not happen — only writeValueMap on the encode side feeds these keys, and it
                // takes Integer index values, stamped as a primitive int while the logical view
                // evaluator builds each row's maps. Fall back to the raw string instead of throwing
                // so a stray non-numeric value in a future caller path does not abort the whole join.
                return rawValue;
            }
        }
        return rawValue;
    }

    private static boolean isIndexKey(String key) {
        return EvaluatedValues.INDEX_KEY.equals(key) || key.endsWith(EvaluatedValues.INDEX_KEY_SUFFIX);
    }

    private static Map<String, IRI> readIriMap(BlobReader reader) {
        return readMap(reader, (key, raw) -> Values.iri(raw));
    }

    private static Map<String, String> readStringMap(BlobReader reader) {
        return readMap(reader, (key, raw) -> raw);
    }

    private static <V> LinkedHashMap<String, V> readMap(BlobReader reader, BiFunction<String, String, V> valueMapper) {
        var entryCount = reader.readInt();
        if (entryCount < 0) {
            throw new IllegalStateException("Malformed join blob: negative entry count %d".formatted(entryCount));
        }
        // Left at the default capacity rather than pre-sized from entryCount: a row carries a handful
        // of fields, so the default table already fits, and pre-sizing from a number read out of the
        // blob would let a malformed one allocate before the bounds checks below could reject it.
        var result = new LinkedHashMap<String, V>();
        for (var entry = 0; entry < entryCount; entry++) {
            var key = reader.readString();
            var value = reader.readString();
            if (key == null) {
                // Keys are never null on the wire — null-keyed entries are dropped at encode time —
                // so this means a malformed blob. Fail here rather than letting a null key reach
                // ViewIteration.of, whose Map.copyOf then throws an NPE with nothing to debug from.
                throw new IllegalStateException("Malformed join blob: null key at offset %d".formatted(entry));
            }
            result.put(key, value == null ? null : valueMapper.apply(key, value));
        }
        return result;
    }

    /**
     * Returns the canonical lexical form to store for a value, or null for a null value — which the
     * shared conversion cannot be handed, since it has no lexical form to produce. The engine
     * canonicalizes again on the far side under the same natural datatype, which is a no-op:
     * the conversion is idempotent.
     */
    private static String wireString(Object value, IRI naturalDatatype) {
        return value == null ? null : CANONICAL_LEXICAL_FORM.apply(value, naturalDatatype);
    }

    /**
     * Append-only byte buffer. Deliberately not {@code ByteArrayOutputStream} + {@code
     * DataOutputStream}: every write on those is synchronized, and this runs once per join row per
     * side.
     */
    private static final class BlobWriter {

        private byte[] buffer = new byte[INITIAL_CAPACITY];

        private int length;

        void writeByte(byte value) {
            ensureCapacity(Byte.BYTES);
            buffer[length++] = value;
        }

        void writeInt(int value) {
            ensureCapacity(Integer.BYTES);
            setIntAt(length, value);
            length += Integer.BYTES;
        }

        /**
         * Reserves room for an int to be filled in by {@link #setInt} once its value is known, and
         * returns its position. Used for entry counts, which are only known after the entries with
         * null keys or values have been dropped.
         */
        int reserveInt() {
            var position = length;
            writeInt(0);
            return position;
        }

        void setInt(int position, int value) {
            setIntAt(position, value);
        }

        void writeString(String value) {
            if (value == null) {
                writeInt(NULL_LENGTH);
                return;
            }
            var utf8 = value.getBytes(StandardCharsets.UTF_8);
            writeInt(utf8.length);
            ensureCapacity(utf8.length);
            System.arraycopy(utf8, 0, buffer, length, utf8.length);
            length += utf8.length;
        }

        byte[] toByteArray() {
            return Arrays.copyOf(buffer, length);
        }

        private void setIntAt(int position, int value) {
            buffer[position] = (byte) (value >>> 24);
            buffer[position + 1] = (byte) (value >>> 16);
            buffer[position + 2] = (byte) (value >>> 8);
            buffer[position + 3] = (byte) value;
        }

        private void ensureCapacity(int additional) {
            if (length + additional > buffer.length) {
                buffer = Arrays.copyOf(buffer, Math.max(buffer.length * 2, length + additional));
            }
        }
    }

    /** Reads back what {@link BlobWriter} produced, checking bounds so a malformed blob fails legibly. */
    private static final class BlobReader {

        private final byte[] buffer;

        private int position;

        BlobReader(byte[] buffer) {
            this.buffer = buffer;
        }

        void readAndCheckVersion() {
            require(Byte.BYTES);
            var version = buffer[position++];
            if (version != FORMAT_VERSION) {
                throw new IllegalStateException(
                        "Unsupported join blob format version %d, expected %d".formatted(version, FORMAT_VERSION));
            }
        }

        int readInt() {
            require(Integer.BYTES);
            var value = (buffer[position] & 0xFF) << 24
                    | (buffer[position + 1] & 0xFF) << 16
                    | (buffer[position + 2] & 0xFF) << 8
                    | (buffer[position + 3] & 0xFF);
            position += Integer.BYTES;
            return value;
        }

        String readString() {
            var length = readInt();
            if (length == NULL_LENGTH) {
                return null;
            }
            if (length < 0) {
                throw new IllegalStateException("Malformed join blob: negative string length %d".formatted(length));
            }
            require(length);
            var value = new String(buffer, position, length, StandardCharsets.UTF_8);
            position += length;
            return value;
        }

        private void require(int additional) {
            // Subtraction rather than `position + additional > buffer.length`: a corrupt blob can
            // carry a length prefix near Integer.MAX_VALUE, and the addition would overflow negative
            // and sail through the very check this method exists to make.
            if (additional > buffer.length - position) {
                throw new IllegalStateException("Malformed join blob: needed %d more byte(s) at offset %d of %d"
                        .formatted(additional, position, buffer.length));
            }
        }
    }
}
