package io.carml.logicalview.sql;

import io.carml.model.DatabaseSource;
import io.vertx.core.Future;
import io.vertx.core.Vertx;
import io.vertx.sqlclient.Pool;
import io.vertx.sqlclient.SqlConnection;
import java.sql.JDBCType;
import java.util.Optional;
import org.eclipse.rdf4j.model.IRI;
import org.jooq.SQLDialect;

/**
 * SPI for database-specific Vert.x SQL client creation. Each supported database type (MySQL,
 * PostgreSQL, etc.) provides an implementation discovered via {@link java.util.ServiceLoader}.
 *
 * <p>Implementations supply:
 * <ul>
 *   <li>Database detection via JDBC driver class name</li>
 *   <li>Vert.x connection pool creation from {@link DatabaseSource} credentials</li>
 *   <li>jOOQ {@link SQLDialect} for SQL query construction</li>
 *   <li>SQL column type to XSD datatype mapping for natural datatype inference</li>
 * </ul>
 */
public interface SqlClientProvider {

    /**
     * Returns whether this provider supports the given database source, typically by inspecting the
     * JDBC driver class name.
     *
     * @param source the database source to check
     * @return {@code true} if this provider can create a pool for the source
     */
    boolean supports(DatabaseSource source);

    /**
     * Creates a Vert.x SQL connection pool for the given database source with the default pool size.
     *
     * @param vertx the Vert.x instance to use for the pool
     * @param source the database source containing connection parameters
     * @return a configured connection pool
     */
    Pool createPool(Vertx vertx, DatabaseSource source);

    /**
     * Creates a Vert.x SQL connection pool with an explicit maximum pool size.
     *
     * @param vertx the Vert.x instance to use for the pool
     * @param source the database source containing connection parameters
     * @param maxPoolSize the maximum number of connections in the pool
     * @return a configured connection pool
     */
    default Pool createPool(Vertx vertx, DatabaseSource source, int maxPoolSize) {
        return createPool(vertx, source);
    }

    /**
     * Returns the jOOQ SQL dialect for this database type.
     *
     * @return the SQL dialect
     */
    SQLDialect dialect();

    /**
     * Maps a SQL column type to its natural XSD datatype IRI using the JDBC type and
     * database-native type name from the result set column descriptor. This is the preferred mapping
     * method because it has access to the full column type information (e.g., MySQL
     * {@code TINYINT(1)} vs {@code TINYINT}, unsigned variants, etc.).
     *
     * <p>Returns empty for types that have no natural RDF datatype (e.g., {@code VARCHAR}).
     *
     * @param jdbcType the JDBC type from the column descriptor
     * @param typeName the database-native type name (e.g., {@code "TINYINT"}, {@code "BIGINT
     *     UNSIGNED"}, {@code "BOOL"})
     * @return an optional XSD datatype IRI
     */
    Optional<IRI> mapNaturalDatatype(JDBCType jdbcType, String typeName);

    /**
     * Column-aware overload that lets providers apply schema-introspection promotions (e.g.
     * MySQL {@code BOOLEAN}). Default delegates to {@link #mapNaturalDatatype(JDBCType, String)}.
     */
    default Optional<IRI> mapNaturalDatatype(
            JDBCType jdbcType, String typeName, String columnName, DatabaseSchema schema) {
        return mapNaturalDatatype(jdbcType, typeName);
    }

    /**
     * Opt-in flag for {@link #introspectSchema(SqlConnection)}. Override paired — providers that
     * override one must override the other, otherwise the introspection method is unreachable.
     */
    default boolean providesSchemaIntrospection() {
        return false;
    }

    /**
     * Returns schema-level metadata to disambiguate per-row type signals. Best-effort: failures
     * are folded to {@link DatabaseSchemas#EMPTY} by the caller.
     */
    default Future<DatabaseSchema> introspectSchema(SqlConnection connection) {
        return Future.succeededFuture(DatabaseSchemas.EMPTY);
    }

    /**
     * Converts a JDBC URL to a Vert.x connection URI by stripping the {@code jdbc:} prefix. Vert.x
     * SQL clients accept native connection URIs (e.g., {@code mysql://host:port/db},
     * {@code postgresql://host:port/db}) which share the same format as JDBC URLs minus the
     * {@code jdbc:} prefix.
     *
     * @param jdbcUrl the JDBC URL (e.g., {@code jdbc:mysql://host:3306/db})
     * @return the connection URI (e.g., {@code mysql://host:3306/db})
     * @throws IllegalArgumentException if the URL does not start with {@code jdbc:}
     */
    static String toConnectionUri(String jdbcUrl) {
        if (jdbcUrl == null || !jdbcUrl.startsWith("jdbc:")) {
            throw new IllegalArgumentException("Not a JDBC URL: %s".formatted(jdbcUrl));
        }
        return jdbcUrl.substring(5);
    }
}
