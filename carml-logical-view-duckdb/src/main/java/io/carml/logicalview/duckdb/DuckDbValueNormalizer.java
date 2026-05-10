package io.carml.logicalview.duckdb;

import java.sql.Date;
import java.sql.Time;
import java.sql.Timestamp;

/**
 * Normalizes raw values returned by DuckDB to types the engine's term-generator pipeline already
 * knows how to render canonically.
 *
 * <p>The DuckDB JDBC driver returns legacy {@code java.sql.*} temporal types ({@link Timestamp},
 * {@link Date}, {@link Time}) for SQL DATE / TIMESTAMP / TIME columns. None of these implement
 * {@link java.time.temporal.TemporalAccessor}, so {@code CanonicalRdfLexicalForm} falls through to
 * {@code Object.toString()} — which produces lexical forms incompatible with their natural xsd
 * datatype (e.g. {@code Timestamp.toString()} returns {@code "2009-10-10 12:12:22.0"}, missing the
 * ISO-8601 {@code 'T'} separator required by xsd:dateTime). The reactive Vert.x SQL clients
 * already hand back {@code java.time.*} values, so converting here keeps the term generator
 * evaluator-agnostic.
 *
 * <p>Both the JDBC row-by-row path and the Arrow batch path funnel through {@link #normalize}; the
 * Arrow path may already return {@code java.time.*} values, in which case this is a no-op.
 */
final class DuckDbValueNormalizer {

    private DuckDbValueNormalizer() {}

    static Object normalize(Object value) {
        if (value instanceof Timestamp timestamp) {
            return timestamp.toLocalDateTime();
        }
        if (value instanceof Date date) {
            return date.toLocalDate();
        }
        if (value instanceof Time time) {
            return time.toLocalTime();
        }

        return value;
    }
}
