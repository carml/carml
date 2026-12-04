package io.carml.logicalview.sql.mysql;

import com.google.auto.service.AutoService;
import io.carml.logicalview.sql.DatabaseSchema;
import io.carml.logicalview.sql.SqlClientProvider;
import io.carml.model.DatabaseSource;
import io.vertx.core.Future;
import io.vertx.core.Vertx;
import io.vertx.mysqlclient.MySQLConnectOptions;
import io.vertx.sqlclient.Pool;
import io.vertx.sqlclient.PoolOptions;
import io.vertx.sqlclient.SqlConnection;
import java.sql.JDBCType;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Locale;
import java.util.Optional;
import java.util.Set;
import lombok.extern.slf4j.Slf4j;
import org.eclipse.rdf4j.model.IRI;
import org.eclipse.rdf4j.model.vocabulary.XSD;
import org.jooq.SQLDialect;

/**
 * {@link SqlClientProvider} for MySQL databases. Supports JDBC driver class names
 * {@code com.mysql.cj.jdbc.Driver} and {@code com.mysql.jdbc.Driver}.
 *
 * <p>Natural datatype mapping follows the MySQL type system:
 * <ul>
 *   <li>TINYINT(1) / BOOL → xsd:boolean (resolved via schema introspection — see below)</li>
 *   <li>TINYINT (non-boolean) → xsd:byte</li>
 *   <li>SMALLINT, MEDIUMINT, INT, BIGINT → xsd:integer</li>
 *   <li>TINYINT UNSIGNED → xsd:unsignedByte</li>
 *   <li>SMALLINT UNSIGNED → xsd:unsignedShort</li>
 *   <li>MEDIUMINT UNSIGNED, INT UNSIGNED → xsd:unsignedInt</li>
 *   <li>BIGINT UNSIGNED → xsd:unsignedLong</li>
 *   <li>DECIMAL → xsd:decimal</li>
 *   <li>FLOAT, DOUBLE → xsd:double</li>
 *   <li>DATE → xsd:date</li>
 *   <li>TIME → xsd:time</li>
 *   <li>YEAR → xsd:gYear</li>
 *   <li>TIMESTAMP, DATETIME → xsd:dateTime</li>
 *   <li>BINARY, VARBINARY, BLOB variants → xsd:hexBinary</li>
 * </ul>
 *
 * <p>BOOLEAN detection: the Vert.x 4.5 reactive MySQL client collapses {@code TINYINT(1)} into
 * plain {@code TINYINT} in per-row metadata, so {@link #introspectSchema(SqlConnection)} queries
 * {@code INFORMATION_SCHEMA.COLUMNS} for {@code COLUMN_TYPE = 'tinyint(1)'} (the canonical
 * {@code BOOL}/{@code BOOLEAN} alias MySQL preserves through the 8.0.17 display-width
 * deprecation) and feeds the result into per-row coercion via {@link MySqlSchema}.
 */
@Slf4j
@AutoService(SqlClientProvider.class)
public class MySqlClientProvider implements SqlClientProvider {

    private static final Set<String> SUPPORTED_DRIVERS = Set.of("com.mysql.cj.jdbc.Driver", "com.mysql.jdbc.Driver");

    private static final int DEFAULT_POOL_SIZE = 4;

    /** MySQL's canonical {@code BOOL}/{@code BOOLEAN} marker in {@code COLUMN_TYPE}. */
    private static final String TINYINT_ONE_COLUMN_TYPE = "tinyint(1)";

    private static final String SCHEMA_QUERY =
            "SELECT COLUMN_NAME, COLUMN_TYPE FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_SCHEMA = DATABASE()";

    @Override
    public boolean supports(DatabaseSource source) {
        return source.getJdbcDriver() != null && SUPPORTED_DRIVERS.contains(source.getJdbcDriver());
    }

    @Override
    public Pool createPool(Vertx vertx, DatabaseSource source) {
        return createPool(vertx, source, DEFAULT_POOL_SIZE);
    }

    @Override
    public Pool createPool(Vertx vertx, DatabaseSource source, int maxPoolSize) {
        var connectOptions = MySQLConnectOptions.fromUri(SqlClientProvider.toConnectionUri(source.getJdbcDsn()));

        if (source.getUsername() != null) {
            connectOptions.setUser(source.getUsername());
        }
        if (source.getPassword() != null) {
            connectOptions.setPassword(source.getPassword().toString());
        }

        LOG.debug(
                "Creating MySQL pool (size={}) for {}:{}/{}",
                maxPoolSize,
                connectOptions.getHost(),
                connectOptions.getPort(),
                connectOptions.getDatabase());

        return Pool.pool(vertx, connectOptions, new PoolOptions().setMaxSize(maxPoolSize));
    }

    @Override
    public SQLDialect dialect() {
        return SQLDialect.MYSQL;
    }

    @Override
    public Optional<IRI> mapNaturalDatatype(
            JDBCType jdbcType, String typeName, String columnName, DatabaseSchema schema) {
        // Vert.x 4.5 collapses TINYINT(1) into plain TINYINT in per-row metadata; recover the
        // BOOLEAN signal from the schema cache populated by introspectSchema().
        if (jdbcType == JDBCType.TINYINT
                && schema instanceof MySqlSchema mySqlSchema
                && mySqlSchema.isBooleanColumn(columnName)) {
            return Optional.of(XSD.BOOLEAN);
        }
        return mapNaturalDatatype(jdbcType, typeName);
    }

    @Override
    public Optional<IRI> mapNaturalDatatype(JDBCType jdbcType, String typeName) {
        var upperTypeName = typeName != null ? typeName.toUpperCase(Locale.ROOT) : "";
        var isUnsigned = upperTypeName.contains("UNSIGNED");

        return switch (jdbcType) {
            case TINYINT -> mapTinyInt(upperTypeName, isUnsigned);
            case SMALLINT -> Optional.of(isUnsigned ? XSD.UNSIGNED_SHORT : XSD.INTEGER);
            case INTEGER -> Optional.of(isUnsigned ? XSD.UNSIGNED_INT : XSD.INTEGER);
            case BIGINT -> Optional.of(isUnsigned ? XSD.UNSIGNED_LONG : XSD.INTEGER);
            case DECIMAL, NUMERIC -> Optional.of(XSD.DECIMAL);
            case FLOAT, REAL, DOUBLE -> Optional.of(XSD.DOUBLE);
            case BIT, BOOLEAN -> Optional.of(XSD.BOOLEAN);
            case DATE -> Optional.of(XSD.DATE);
            case TIME, TIME_WITH_TIMEZONE -> Optional.of(XSD.TIME);
            case TIMESTAMP, TIMESTAMP_WITH_TIMEZONE -> Optional.of(XSD.DATETIME);
            case BINARY, VARBINARY, LONGVARBINARY, BLOB -> Optional.of(XSD.HEXBINARY);
            default -> mapByTypeName(upperTypeName);
        };
    }

    /**
     * Vert.x 4.5 reports {@code typeName="INT8"} for every {@code TINYINT(*)} so the BOOL/BOOLEAN
     * string checks below never match against that driver — boolean detection runs through
     * {@link #introspectSchema(SqlConnection)}. Heuristics retained for future drivers.
     */
    private static Optional<IRI> mapTinyInt(String upperTypeName, boolean isUnsigned) {
        if (upperTypeName.contains("BOOL") || upperTypeName.contains("TINYINT(1)")) {
            return Optional.of(XSD.BOOLEAN);
        }
        return Optional.of(isUnsigned ? XSD.UNSIGNED_BYTE : XSD.BYTE);
    }

    @Override
    public boolean providesSchemaIntrospection() {
        return true;
    }

    @Override
    public Future<DatabaseSchema> introspectSchema(SqlConnection connection) {
        return connection.query(SCHEMA_QUERY).execute().map(rows -> {
            var occurrencesByName = new HashMap<String, ColumnTypeOccurrences>();
            for (var row : rows) {
                var name = row.getString("COLUMN_NAME");
                var columnType = row.getString("COLUMN_TYPE");
                if (name == null || columnType == null) {
                    continue;
                }
                var lowerColumnType = columnType.toLowerCase(Locale.ROOT);
                occurrencesByName
                        .computeIfAbsent(name, n -> new ColumnTypeOccurrences())
                        .addOccurrence(lowerColumnType);
            }
            var booleanColumnNames = new HashSet<String>();
            for (var entry : occurrencesByName.entrySet()) {
                if (entry.getValue().isUnambiguouslyBoolean()) {
                    booleanColumnNames.add(entry.getKey());
                }
            }
            LOG.debug(
                    "MySQL schema introspection: {} distinct column names scanned, {} unambiguously-boolean",
                    occurrencesByName.size(),
                    booleanColumnNames.size());

            return MySqlSchema.ofBooleanColumns(booleanColumnNames);
        });
    }

    /** "Unambiguously boolean" iff every schema occurrence of the column name is {@code tinyint(1)}. */
    private static final class ColumnTypeOccurrences {
        private boolean sawTinyIntOne;
        private boolean sawOther;

        void addOccurrence(String lowerColumnType) {
            if (TINYINT_ONE_COLUMN_TYPE.equals(lowerColumnType)) {
                sawTinyIntOne = true;
            } else {
                sawOther = true;
            }
        }

        boolean isUnambiguouslyBoolean() {
            return sawTinyIntOne && !sawOther;
        }
    }

    /**
     * Fallback mapping for MySQL-specific types not covered by standard JDBC types.
     */
    private static Optional<IRI> mapByTypeName(String upperTypeName) {
        if (upperTypeName.contains("MEDIUMINT")) {
            return Optional.of(upperTypeName.contains("UNSIGNED") ? XSD.UNSIGNED_INT : XSD.INTEGER);
        }
        if (upperTypeName.equals("YEAR")) {
            return Optional.of(XSD.GYEAR);
        }
        if (upperTypeName.equals("DATETIME")) {
            return Optional.of(XSD.DATETIME);
        }
        if (upperTypeName.contains("BLOB") || upperTypeName.equals("VARBINARY")) {
            return Optional.of(XSD.HEXBINARY);
        }
        return Optional.empty();
    }
}
