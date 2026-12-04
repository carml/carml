package io.carml.logicalview.sql.mysql;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.carml.logicalview.sql.DatabaseSchemas;
import io.carml.model.DatabaseSource;
import io.vertx.core.Future;
import io.vertx.sqlclient.Query;
import io.vertx.sqlclient.Row;
import io.vertx.sqlclient.RowIterator;
import io.vertx.sqlclient.RowSet;
import io.vertx.sqlclient.SqlConnection;
import java.sql.JDBCType;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import org.eclipse.rdf4j.model.vocabulary.XSD;
import org.jooq.SQLDialect;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

class MySqlClientProviderTest {

    private final MySqlClientProvider provider = new MySqlClientProvider();

    // --- supports() tests ---

    @Nested
    class Supports {

        @ParameterizedTest(name = "[{index}] driver=''{0}'' supported={1}")
        @MethodSource("driverCases")
        void supports_returnsExpected(String jdbcDriver, boolean expected) {
            var source = mock(DatabaseSource.class);
            when(source.getJdbcDriver()).thenReturn(jdbcDriver);

            assertThat(provider.supports(source)).isEqualTo(expected);
        }

        static java.util.stream.Stream<Arguments> driverCases() {
            return java.util.stream.Stream.of(
                    Arguments.of("com.mysql.cj.jdbc.Driver", true),
                    Arguments.of("com.mysql.jdbc.Driver", true),
                    Arguments.of("org.postgresql.Driver", false),
                    Arguments.of("com.oracle.jdbc.OracleDriver", false),
                    Arguments.of(null, false));
        }
    }

    // --- dialect() tests ---

    @Nested
    class Dialect {

        @Test
        void dialect_returnsMysql() {
            assertThat(provider.dialect()).isEqualTo(SQLDialect.MYSQL);
        }
    }

    // --- mapNaturalDatatype() tests ---

    @Nested
    class MapNaturalDatatype {

        @Test
        void mapNaturalDatatype_tinyint_returnsXsdByte() {
            assertThat(provider.mapNaturalDatatype(JDBCType.TINYINT, "TINYINT")).isEqualTo(Optional.of(XSD.BYTE));
        }

        @Test
        void mapNaturalDatatype_tinyint1_returnsXsdBoolean() {
            assertThat(provider.mapNaturalDatatype(JDBCType.TINYINT, "TINYINT(1)"))
                    .isEqualTo(Optional.of(XSD.BOOLEAN));
        }

        @Test
        void mapNaturalDatatype_tinyintUnsigned_returnsXsdUnsignedByte() {
            assertThat(provider.mapNaturalDatatype(JDBCType.TINYINT, "TINYINT UNSIGNED"))
                    .isEqualTo(Optional.of(XSD.UNSIGNED_BYTE));
        }

        @Test
        void mapNaturalDatatype_bit_returnsXsdBoolean() {
            assertThat(provider.mapNaturalDatatype(JDBCType.BIT, "BIT")).isEqualTo(Optional.of(XSD.BOOLEAN));
        }

        @Test
        void mapNaturalDatatype_boolean_returnsXsdBoolean() {
            assertThat(provider.mapNaturalDatatype(JDBCType.BOOLEAN, "BOOL")).isEqualTo(Optional.of(XSD.BOOLEAN));
        }

        @Test
        void mapNaturalDatatype_smallint_returnsXsdInteger() {
            assertThat(provider.mapNaturalDatatype(JDBCType.SMALLINT, "SMALLINT"))
                    .isEqualTo(Optional.of(XSD.INTEGER));
        }

        @Test
        void mapNaturalDatatype_smallintUnsigned_returnsXsdUnsignedShort() {
            assertThat(provider.mapNaturalDatatype(JDBCType.SMALLINT, "SMALLINT UNSIGNED"))
                    .isEqualTo(Optional.of(XSD.UNSIGNED_SHORT));
        }

        @Test
        void mapNaturalDatatype_int_returnsXsdInteger() {
            assertThat(provider.mapNaturalDatatype(JDBCType.INTEGER, "INT")).isEqualTo(Optional.of(XSD.INTEGER));
        }

        @Test
        void mapNaturalDatatype_intUnsigned_returnsXsdUnsignedInt() {
            assertThat(provider.mapNaturalDatatype(JDBCType.INTEGER, "INT UNSIGNED"))
                    .isEqualTo(Optional.of(XSD.UNSIGNED_INT));
        }

        @Test
        void mapNaturalDatatype_mediumint_returnsXsdInteger() {
            assertThat(provider.mapNaturalDatatype(JDBCType.INTEGER, "MEDIUMINT"))
                    .isEqualTo(Optional.of(XSD.INTEGER));
        }

        @Test
        void mapNaturalDatatype_mediumintUnsigned_returnsXsdUnsignedInt() {
            assertThat(provider.mapNaturalDatatype(JDBCType.INTEGER, "MEDIUMINT UNSIGNED"))
                    .isEqualTo(Optional.of(XSD.UNSIGNED_INT));
        }

        @Test
        void mapNaturalDatatype_bigint_returnsXsdInteger() {
            assertThat(provider.mapNaturalDatatype(JDBCType.BIGINT, "BIGINT")).isEqualTo(Optional.of(XSD.INTEGER));
        }

        @Test
        void mapNaturalDatatype_bigintUnsigned_returnsXsdUnsignedLong() {
            assertThat(provider.mapNaturalDatatype(JDBCType.BIGINT, "BIGINT UNSIGNED"))
                    .isEqualTo(Optional.of(XSD.UNSIGNED_LONG));
        }

        @Test
        void mapNaturalDatatype_decimal_returnsXsdDecimal() {
            assertThat(provider.mapNaturalDatatype(JDBCType.DECIMAL, "DECIMAL")).isEqualTo(Optional.of(XSD.DECIMAL));
        }

        @Test
        void mapNaturalDatatype_float_returnsXsdDouble() {
            assertThat(provider.mapNaturalDatatype(JDBCType.FLOAT, "FLOAT")).isEqualTo(Optional.of(XSD.DOUBLE));
        }

        @Test
        void mapNaturalDatatype_double_returnsXsdDouble() {
            assertThat(provider.mapNaturalDatatype(JDBCType.DOUBLE, "DOUBLE")).isEqualTo(Optional.of(XSD.DOUBLE));
        }

        @Test
        void mapNaturalDatatype_date_returnsXsdDate() {
            assertThat(provider.mapNaturalDatatype(JDBCType.DATE, "DATE")).isEqualTo(Optional.of(XSD.DATE));
        }

        @Test
        void mapNaturalDatatype_time_returnsXsdTime() {
            assertThat(provider.mapNaturalDatatype(JDBCType.TIME, "TIME")).isEqualTo(Optional.of(XSD.TIME));
        }

        @Test
        void mapNaturalDatatype_timestamp_returnsXsdDatetime() {
            assertThat(provider.mapNaturalDatatype(JDBCType.TIMESTAMP, "TIMESTAMP"))
                    .isEqualTo(Optional.of(XSD.DATETIME));
        }

        @Test
        void mapNaturalDatatype_datetime_returnsXsdDatetime() {
            assertThat(provider.mapNaturalDatatype(JDBCType.TIMESTAMP, "DATETIME"))
                    .isEqualTo(Optional.of(XSD.DATETIME));
        }

        @Test
        void mapNaturalDatatype_year_returnsXsdGYear() {
            assertThat(provider.mapNaturalDatatype(JDBCType.VARCHAR, "YEAR")).isEqualTo(Optional.of(XSD.GYEAR));
        }

        @Test
        void mapNaturalDatatype_blob_returnsXsdHexBinary() {
            assertThat(provider.mapNaturalDatatype(JDBCType.BLOB, "BLOB")).isEqualTo(Optional.of(XSD.HEXBINARY));
        }

        @Test
        void mapNaturalDatatype_varbinary_returnsXsdHexBinary() {
            assertThat(provider.mapNaturalDatatype(JDBCType.VARBINARY, "VARBINARY"))
                    .isEqualTo(Optional.of(XSD.HEXBINARY));
        }

        @Test
        void mapNaturalDatatype_varchar_returnsEmpty() {
            assertThat(provider.mapNaturalDatatype(JDBCType.VARCHAR, "VARCHAR")).isEmpty();
        }
    }

    @Nested
    class ProvidesSchemaIntrospection {

        @Test
        void providesSchemaIntrospection_returnsTrue() {
            assertThat(provider.providesSchemaIntrospection()).isTrue();
        }
    }

    @Nested
    class MapNaturalDatatypeFourArg {

        @Test
        void tinyintWithBooleanColumnInSchema_returnsXsdBoolean() {
            var schema = MySqlSchema.ofBooleanColumns(Set.of("active"));

            assertThat(provider.mapNaturalDatatype(JDBCType.TINYINT, "INT8", "active", schema))
                    .isEqualTo(Optional.of(XSD.BOOLEAN));
        }

        @Test
        void tinyintWithBooleanColumn_lookupCaseInsensitive_returnsXsdBoolean() {
            var schema = MySqlSchema.ofBooleanColumns(Set.of("IsActive"));

            assertThat(provider.mapNaturalDatatype(JDBCType.TINYINT, "INT8", "isactive", schema))
                    .isEqualTo(Optional.of(XSD.BOOLEAN));
        }

        @Test
        void tinyintWithEmptySchema_fallsThroughToXsdByte() {
            assertThat(provider.mapNaturalDatatype(JDBCType.TINYINT, "INT8", "active", DatabaseSchemas.EMPTY))
                    .isEqualTo(Optional.of(XSD.BYTE));
        }

        @Test
        void tinyintWithUnknownColumn_fallsThroughToXsdByte() {
            var schema = MySqlSchema.ofBooleanColumns(Set.of("other"));

            assertThat(provider.mapNaturalDatatype(JDBCType.TINYINT, "INT8", "active", schema))
                    .isEqualTo(Optional.of(XSD.BYTE));
        }

        @Test
        void integerColumnIgnoresSchema_returnsXsdInteger() {
            var schema = MySqlSchema.ofBooleanColumns(Set.of("count"));

            assertThat(provider.mapNaturalDatatype(JDBCType.INTEGER, "INT32", "count", schema))
                    .isEqualTo(Optional.of(XSD.INTEGER));
        }

        @Test
        void varcharColumnIgnoresSchema_returnsEmpty() {
            var schema = MySqlSchema.ofBooleanColumns(Set.of("name"));

            assertThat(provider.mapNaturalDatatype(JDBCType.VARCHAR, "VARSTRING", "name", schema))
                    .isEmpty();
        }
    }

    @Nested
    class IntrospectSchema {

        @Test
        void allTinyint1_columnsMarkedBoolean() {
            var schema =
                    mySqlSchemaFrom(mockConnection(rows(row("active", "tinyint(1)"), row("enabled", "tinyint(1)"))));

            assertThat(schema.isBooleanColumn("active")).isTrue();
            assertThat(schema.isBooleanColumn("enabled")).isTrue();
        }

        @Test
        void mixedTinyint1AndWiderTinyint_sameName_notBoolean() {
            var schema = mySqlSchemaFrom(mockConnection(rows(row("flag", "tinyint(1)"), row("flag", "tinyint(4)"))));

            assertThat(schema.isBooleanColumn("flag")).isFalse();
        }

        @Test
        void onlyWiderTinyint_notBoolean() {
            var schema = mySqlSchemaFrom(mockConnection(rows(row("count", "tinyint(4)"))));

            assertThat(schema.isBooleanColumn("count")).isFalse();
        }

        @Test
        void emptyResultSet_returnsEmptySchema() {
            var schema = mySqlSchemaFrom(mockConnection(rows()));

            assertThat(schema.isBooleanColumn("anything")).isFalse();
        }

        @Test
        void rowWithNullColumnName_skipped() {
            var schema = mySqlSchemaFrom(mockConnection(rows(row(null, "tinyint(1)"), row("active", "tinyint(1)"))));

            assertThat(schema.isBooleanColumn("active")).isTrue();
        }

        @Test
        void rowWithNullColumnType_skipped() {
            var schema = mySqlSchemaFrom(mockConnection(rows(row("active", null))));

            // The column was seen but with no type info, so it cannot be classified as boolean.
            assertThat(schema.isBooleanColumn("active")).isFalse();
        }

        @Test
        void mixedCaseColumnName_lookupCaseInsensitive() {
            var schema = mySqlSchemaFrom(mockConnection(rows(row("IsActive", "tinyint(1)"))));

            assertThat(schema.isBooleanColumn("isactive")).isTrue();
            assertThat(schema.isBooleanColumn("ISACTIVE")).isTrue();
        }

        // --- mock helpers ---

        private MySqlSchema mySqlSchemaFrom(SqlConnection connection) {
            var schemaFuture = provider.introspectSchema(connection);
            assertThat(schemaFuture.succeeded()).isTrue();
            assertThat(schemaFuture.result()).isInstanceOf(MySqlSchema.class);
            return (MySqlSchema) schemaFuture.result();
        }

        @SuppressWarnings("unchecked")
        private static SqlConnection mockConnection(RowSet<Row> rowSet) {
            var connection = mock(SqlConnection.class);
            var query = (Query<RowSet<Row>>) mock(Query.class);
            when(connection.query(anyString())).thenReturn(query);
            when(query.execute()).thenReturn(Future.succeededFuture(rowSet));
            return connection;
        }

        @SuppressWarnings("unchecked")
        private static RowSet<Row> rows(Row... rows) {
            var rowSet = (RowSet<Row>) mock(RowSet.class);
            var rowIterator = (RowIterator<Row>) mock(RowIterator.class);
            var delegate = List.of(rows).iterator();
            when(rowIterator.hasNext()).thenAnswer(inv -> delegate.hasNext());
            when(rowIterator.next()).thenAnswer(inv -> delegate.next());
            when(rowSet.iterator()).thenReturn(rowIterator);
            return rowSet;
        }

        private static Row row(String columnName, String columnType) {
            var row = mock(Row.class);
            when(row.getString("COLUMN_NAME")).thenReturn(columnName);
            when(row.getString("COLUMN_TYPE")).thenReturn(columnType);
            return row;
        }
    }
}
