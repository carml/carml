package io.carml.logicalview.join.duckdb;

import io.carml.model.ReferenceFormulation;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import org.eclipse.rdf4j.model.IRI;

/**
 * Interns the <em>shape</em> of a join row — its field→natural-datatype and
 * field→reference-formulation maps — so a blob can carry one {@code int} instead of both maps.
 *
 * <p>Those two maps describe the view, not the row: every row of a given side carries the same ones.
 * Writing them per row cost 66% of an S7 parent blob's bytes (119 of 179) and, far worse, made the
 * decoder rebuild each datatype IRI from its string — a full RFC 3987 {@code ParsedIRI} validation of
 * the same {@code xsd:integer} text once per row, measured at 25.5% of that scenario, with another
 * 13.9% on the encode side turning each {@link ReferenceFormulation} back into its own IRI string via
 * the uncached {@code CarmlResource.getAsResource()}.
 *
 * <p>Interning is sound here because a shape is only ever <em>read</em> once it has been placed in an
 * {@code EvaluatedValues} — the logical-view evaluator documents that no map is mutated after that
 * point, and every derivation builds fresh maps instead. So one instance can safely back every row
 * that shares it. It is confined to a single {@link DuckDbJoinExecutor}: blobs live in a DuckDB temp
 * table for the duration of one join and are never persisted, so writer and reader are always the
 * same registry.
 *
 * <p><b>The registry is capped.</b> Nothing guarantees that all rows of a side share a shape —
 * nested and iterable fields can vary the key set per row — and this class sits inside the one
 * component whose whole purpose is to bound memory. Past {@link #maxSchemas} distinct shapes it stops
 * interning and returns {@link #INLINE_SCHEMA}, which tells the codec to write the maps into the blob
 * as it did before. Degraded, never unbounded, and never wrong.
 */
final class JoinSchemaRegistry {

    /**
     * Schema id meaning "not interned — the maps follow inline in the blob". Negative so it can never
     * collide with a real id.
     */
    static final int INLINE_SCHEMA = -1;

    /**
     * Distinct shapes to intern before falling back to inline encoding. A shape is a handful of small
     * strings, so this is kilobytes at worst; the number exists to bound a pathological mapping, not
     * to be tuned.
     */
    static final int DEFAULT_MAX_SCHEMAS = 1024;

    /**
     * One interned row shape. Both forms of each map are held because the two decode paths want
     * different things and neither should pay a copy per row: {@code datatypes}/{@code formulations}
     * preserve the insertion order the wire form used to produce and go straight into an
     * {@code EvaluatedValues} on the child path, while {@code copiedDatatypes}/{@code
     * copiedFormulations} are already {@link Map#copyOf} results, so the defensive copy inside
     * {@code ViewIteration.of} short-circuits to the same instance on the parent path.
     */
    record Schema(
            Map<String, IRI> datatypes,
            Map<String, ReferenceFormulation> formulations,
            Map<String, IRI> copiedDatatypes,
            Map<String, ReferenceFormulation> copiedFormulations) {

        static Schema of(Map<String, IRI> datatypes, Map<String, ReferenceFormulation> formulations) {
            // Sanitized rather than stored as handed over, for two independent reasons. Entries with
            // a null key or value are dropped because the wire form dropped them, so keeping them
            // would make an interned shape differ from the same shape written inline. And the copy
            // severs the alias to the caller's map, which the registry outlives by the whole join.
            var ownedDatatypes = withoutNulls(datatypes);
            var ownedFormulations = withoutNulls(formulations);
            return new Schema(
                    Collections.unmodifiableMap(ownedDatatypes),
                    Collections.unmodifiableMap(ownedFormulations),
                    Map.copyOf(ownedDatatypes),
                    Map.copyOf(ownedFormulations));
        }

        private static <V> LinkedHashMap<String, V> withoutNulls(Map<String, V> entries) {
            var result = new LinkedHashMap<String, V>();
            for (var entry : entries.entrySet()) {
                if (entry.getKey() != null && entry.getValue() != null) {
                    result.put(entry.getKey(), entry.getValue());
                }
            }
            return result;
        }
    }

    /**
     * Content key for a shape. Built from the datatype IRI strings and the reference formulations'
     * ids rather than from the objects themselves, for two reasons: {@code IRI.stringValue()} and
     * {@code Resource.getId()} are field reads where {@code getAsResource()} is two IRI parses, and
     * {@code CarmlResource}'s generated {@code hashCode} folds in its {@code modelCache} — a
     * {@code Map<Resource, Model>} whose hash is neither cheap nor obviously acyclic.
     */
    private record SchemaKey(Map<String, String> datatypeIris, Map<String, String> formulationIds) {}

    /** Remembers the last shape looked up, by map identity. Immutable, so a volatile field is enough. */
    private record IdentityMemo(Map<String, IRI> datatypes, Map<String, ReferenceFormulation> formulations, int id) {}

    private final int maxSchemas;

    private final Map<SchemaKey, Integer> idsByKey = new ConcurrentHashMap<>();

    private final Map<Integer, Schema> schemasById = new ConcurrentHashMap<>();

    private volatile IdentityMemo memo;

    /** Next id to hand out. Only ever read or written inside {@link #intern}, which is synchronized. */
    private int nextId;

    JoinSchemaRegistry() {
        this(DEFAULT_MAX_SCHEMAS);
    }

    JoinSchemaRegistry(int maxSchemas) {
        this.maxSchemas = maxSchemas;
    }

    /**
     * Returns the id to write for this shape, interning it if it is new, or {@link #INLINE_SCHEMA} if
     * it cannot be interned — either the registry is full or a reference formulation has no id, which
     * would make two distinct blank-node formulations indistinguishable in the key.
     */
    int idFor(Map<String, IRI> datatypes, Map<String, ReferenceFormulation> formulations) {
        var seen = memo;
        if (seen != null && seen.datatypes() == datatypes && seen.formulations() == formulations) {
            return seen.id();
        }

        var key = keyFor(datatypes, formulations);
        if (key == null) {
            return INLINE_SCHEMA;
        }

        var id = idsByKey.get(key);
        if (id == null) {
            id = intern(key, datatypes, formulations);
            if (id == INLINE_SCHEMA) {
                return INLINE_SCHEMA;
            }
        }

        // Only memoize instances that resolved to a real id — an inline result must be re-derived,
        // since the registry may have room again for a different shape by the next row.
        memo = new IdentityMemo(datatypes, formulations, id);
        return id;
    }

    /** Returns the interned shape for an id, or null if the id was never interned by this registry. */
    Schema schemaFor(int id) {
        return schemasById.get(id);
    }

    /** Distinct shapes interned so far. Exposed for tests and for the cap's own guard test. */
    int size() {
        return idsByKey.size();
    }

    private synchronized int intern(
            SchemaKey key, Map<String, IRI> datatypes, Map<String, ReferenceFormulation> formulations) {
        // Re-check under the lock: two threads can miss the lock-free get for the same new shape.
        var existing = idsByKey.get(key);
        if (existing != null) {
            return existing;
        }
        if (nextId >= maxSchemas) {
            return INLINE_SCHEMA;
        }
        var id = nextId++;
        // Publish the schema before the id becomes discoverable. A decoder only ever learns an id by
        // reading a blob, and a blob is only written after idFor returned — so ordering the two puts
        // this way means the lookup on the far side can never find an id whose schema is missing.
        schemasById.put(id, Schema.of(datatypes, formulations));
        idsByKey.put(key, id);
        return id;
    }

    private static SchemaKey keyFor(Map<String, IRI> datatypes, Map<String, ReferenceFormulation> formulations) {
        var datatypeIris = new LinkedHashMap<String, String>();
        for (var entry : datatypes.entrySet()) {
            if (entry.getKey() != null && entry.getValue() != null) {
                datatypeIris.put(entry.getKey(), entry.getValue().stringValue());
            }
        }

        var formulationIds = new LinkedHashMap<String, String>();
        for (var entry : formulations.entrySet()) {
            if (entry.getKey() == null || entry.getValue() == null) {
                continue;
            }
            var id = entry.getValue().getId();
            if (id == null) {
                // A formulation with no id renders as a freshly generated blank node, unique per
                // instance, so its identity is not expressible in a content key. Rare enough to be
                // worth declining rather than special-casing.
                return null;
            }
            formulationIds.put(entry.getKey(), id);
        }

        return new SchemaKey(datatypeIris, formulationIds);
    }
}
