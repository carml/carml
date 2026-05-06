package io.carml.logicalview.sql.mysql;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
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

            assertThat(provider.supports(source), is(expected));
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
            assertThat(provider.dialect(), is(SQLDialect.MYSQL));
        }
    }

    // --- mapNaturalDatatype() tests ---

    @Nested
    class MapNaturalDatatype {

        @Test
        void mapNaturalDatatype_tinyint_returnsXsdByte() {
            assertThat(provider.mapNaturalDatatype(JDBCType.TINYINT, "TINYINT"), is(Optional.of(XSD.BYTE)));
        }

        @Test
        void mapNaturalDatatype_tinyint1_returnsXsdBoolean() {
            assertThat(provider.mapNaturalDatatype(JDBCType.TINYINT, "TINYINT(1)"), is(Optional.of(XSD.BOOLEAN)));
        }

        @Test
        void mapNaturalDatatype_tinyintUnsigned_returnsXsdUnsignedByte() {
            assertThat(
                    provider.mapNaturalDatatype(JDBCType.TINYINT, "TINYINT UNSIGNED"),
                    is(Optional.of(XSD.UNSIGNED_BYTE)));
        }

        @Test
        void mapNaturalDatatype_bit_returnsXsdBoolean() {
            assertThat(provider.mapNaturalDatatype(JDBCType.BIT, "BIT"), is(Optional.of(XSD.BOOLEAN)));
        }

        @Test
        void mapNaturalDatatype_boolean_returnsXsdBoolean() {
            assertThat(provider.mapNaturalDatatype(JDBCType.BOOLEAN, "BOOL"), is(Optional.of(XSD.BOOLEAN)));
        }

        @Test
        void mapNaturalDatatype_smallint_returnsXsdInteger() {
            assertThat(provider.mapNaturalDatatype(JDBCType.SMALLINT, "SMALLINT"), is(Optional.of(XSD.INTEGER)));
        }

        @Test
        void mapNaturalDatatype_smallintUnsigned_returnsXsdUnsignedShort() {
            assertThat(
                    provider.mapNaturalDatatype(JDBCType.SMALLINT, "SMALLINT UNSIGNED"),
                    is(Optional.of(XSD.UNSIGNED_SHORT)));
        }

        @Test
        void mapNaturalDatatype_int_returnsXsdInteger() {
            assertThat(provider.mapNaturalDatatype(JDBCType.INTEGER, "INT"), is(Optional.of(XSD.INTEGER)));
        }

        @Test
        void mapNaturalDatatype_intUnsigned_returnsXsdUnsignedInt() {
            assertThat(
                    provider.mapNaturalDatatype(JDBCType.INTEGER, "INT UNSIGNED"), is(Optional.of(XSD.UNSIGNED_INT)));
        }

        @Test
        void mapNaturalDatatype_mediumint_returnsXsdInteger() {
            assertThat(provider.mapNaturalDatatype(JDBCType.INTEGER, "MEDIUMINT"), is(Optional.of(XSD.INTEGER)));
        }

        @Test
        void mapNaturalDatatype_mediumintUnsigned_returnsXsdUnsignedInt() {
            assertThat(
                    provider.mapNaturalDatatype(JDBCType.INTEGER, "MEDIUMINT UNSIGNED"),
                    is(Optional.of(XSD.UNSIGNED_INT)));
        }

        @Test
        void mapNaturalDatatype_bigint_returnsXsdInteger() {
            assertThat(provider.mapNaturalDatatype(JDBCType.BIGINT, "BIGINT"), is(Optional.of(XSD.INTEGER)));
        }

        @Test
        void mapNaturalDatatype_bigintUnsigned_returnsXsdUnsignedLong() {
            assertThat(
                    provider.mapNaturalDatatype(JDBCType.BIGINT, "BIGINT UNSIGNED"),
                    is(Optional.of(XSD.UNSIGNED_LONG)));
        }

        @Test
        void mapNaturalDatatype_decimal_returnsXsdDecimal() {
            assertThat(provider.mapNaturalDatatype(JDBCType.DECIMAL, "DECIMAL"), is(Optional.of(XSD.DECIMAL)));
        }

        @Test
        void mapNaturalDatatype_float_returnsXsdDouble() {
            assertThat(provider.mapNaturalDatatype(JDBCType.FLOAT, "FLOAT"), is(Optional.of(XSD.DOUBLE)));
        }

        @Test
        void mapNaturalDatatype_double_returnsXsdDouble() {
            assertThat(provider.mapNaturalDatatype(JDBCType.DOUBLE, "DOUBLE"), is(Optional.of(XSD.DOUBLE)));
        }

        @Test
        void mapNaturalDatatype_date_returnsXsdDate() {
            assertThat(provider.mapNaturalDatatype(JDBCType.DATE, "DATE"), is(Optional.of(XSD.DATE)));
        }

        @Test
        void mapNaturalDatatype_time_returnsXsdTime() {
            assertThat(provider.mapNaturalDatatype(JDBCType.TIME, "TIME"), is(Optional.of(XSD.TIME)));
        }

        @Test
        void mapNaturalDatatype_timestamp_returnsXsdDatetime() {
            assertThat(provider.mapNaturalDatatype(JDBCType.TIMESTAMP, "TIMESTAMP"), is(Optional.of(XSD.DATETIME)));
        }

        @Test
        void mapNaturalDatatype_datetime_returnsXsdDatetime() {
            assertThat(provider.mapNaturalDatatype(JDBCType.TIMESTAMP, "DATETIME"), is(Optional.of(XSD.DATETIME)));
        }

        @Test
        void mapNaturalDatatype_year_returnsXsdGYear() {
            assertThat(provider.mapNaturalDatatype(JDBCType.VARCHAR, "YEAR"), is(Optional.of(XSD.GYEAR)));
        }

        @Test
        void mapNaturalDatatype_blob_returnsXsdHexBinary() {
            assertThat(provider.mapNaturalDatatype(JDBCType.BLOB, "BLOB"), is(Optional.of(XSD.HEXBINARY)));
        }

        @Test
        void mapNaturalDatatype_varbinary_returnsXsdHexBinary() {
            assertThat(provider.mapNaturalDatatype(JDBCType.VARBINARY, "VARBINARY"), is(Optional.of(XSD.HEXBINARY)));
        }

        @Test
        void mapNaturalDatatype_varchar_returnsEmpty() {
            assertThat(provider.mapNaturalDatatype(JDBCType.VARCHAR, "VARCHAR").isEmpty(), is(true));
        }
    }

    @Nested
    class ProvidesSchemaIntrospection {

        @Test
        void providesSchemaIntrospection_returnsTrue() {
            assertThat(provider.providesSchemaIntrospection(), is(true));
        }
    }

    @Nested
    class MapNaturalDatatypeFourArg {

        @Test
        void tinyintWithBooleanColumnInSchema_returnsXsdBoolean() {
            var schema = MySqlSchema.ofBooleanColumns(Set.of("active"));

            assertThat(
                    provider.mapNaturalDatatype(JDBCType.TINYINT, "INT8", "active", schema),
                    is(Optional.of(XSD.BOOLEAN)));
        }

        @Test
        void tinyintWithBooleanColumn_lookupCaseInsensitive_returnsXsdBoolean() {
            var schema = MySqlSchema.ofBooleanColumns(Set.of("IsActive"));

            assertThat(
                    provider.mapNaturalDatatype(JDBCType.TINYINT, "INT8", "isactive", schema),
                    is(Optional.of(XSD.BOOLEAN)));
        }

        @Test
        void tinyintWithEmptySchema_fallsThroughToXsdByte() {
            assertThat(
                    provider.mapNaturalDatatype(JDBCType.TINYINT, "INT8", "active", DatabaseSchemas.EMPTY),
                    is(Optional.of(XSD.BYTE)));
        }

        @Test
        void tinyintWithUnknownColumn_fallsThroughToXsdByte() {
            var schema = MySqlSchema.ofBooleanColumns(Set.of("other"));

            assertThat(
                    provider.mapNaturalDatatype(JDBCType.TINYINT, "INT8", "active", schema), is(Optional.of(XSD.BYTE)));
        }

        @Test
        void integerColumnIgnoresSchema_returnsXsdInteger() {
            var schema = MySqlSchema.ofBooleanColumns(Set.of("count"));

            assertThat(
                    provider.mapNaturalDatatype(JDBCType.INTEGER, "INT32", "count", schema),
                    is(Optional.of(XSD.INTEGER)));
        }

        @Test
        void varcharColumnIgnoresSchema_returnsEmpty() {
            var schema = MySqlSchema.ofBooleanColumns(Set.of("name"));

            assertThat(
                    provider.mapNaturalDatatype(JDBCType.VARCHAR, "VARSTRING", "name", schema)
                            .isEmpty(),
                    is(true));
        }
    }

    @Nested
    class IntrospectSchema {

        @Test
        void allTinyint1_columnsMarkedBoolean() {
            var schema =
                    mySqlSchemaFrom(mockConnection(rows(row("active", "tinyint(1)"), row("enabled", "tinyint(1)"))));

            assertThat(schema.isBooleanColumn("active"), is(true));
            assertThat(schema.isBooleanColumn("enabled"), is(true));
        }

        @Test
        void mixedTinyint1AndWiderTinyint_sameName_notBoolean() {
            var schema = mySqlSchemaFrom(mockConnection(rows(row("flag", "tinyint(1)"), row("flag", "tinyint(4)"))));

            assertThat(schema.isBooleanColumn("flag"), is(false));
        }

        @Test
        void onlyWiderTinyint_notBoolean() {
            var schema = mySqlSchemaFrom(mockConnection(rows(row("count", "tinyint(4)"))));

            assertThat(schema.isBooleanColumn("count"), is(false));
        }

        @Test
        void emptyResultSet_returnsEmptySchema() {
            var schema = mySqlSchemaFrom(mockConnection(rows()));

            assertThat(schema.isBooleanColumn("anything"), is(false));
        }

        @Test
        void rowWithNullColumnName_skipped() {
            var schema = mySqlSchemaFrom(mockConnection(rows(row(null, "tinyint(1)"), row("active", "tinyint(1)"))));

            assertThat(schema.isBooleanColumn("active"), is(true));
        }

        @Test
        void rowWithNullColumnType_skipped() {
            var schema = mySqlSchemaFrom(mockConnection(rows(row("active", null))));

            // The column was seen but with no type info, so it cannot be classified as boolean.
            assertThat(schema.isBooleanColumn("active"), is(false));
        }

        @Test
        void mixedCaseColumnName_lookupCaseInsensitive() {
            var schema = mySqlSchemaFrom(mockConnection(rows(row("IsActive", "tinyint(1)"))));

            assertThat(schema.isBooleanColumn("isactive"), is(true));
            assertThat(schema.isBooleanColumn("ISACTIVE"), is(true));
        }

        // --- mock helpers ---

        private MySqlSchema mySqlSchemaFrom(SqlConnection connection) {
            var schemaFuture = provider.introspectSchema(connection);
            assertThat(schemaFuture.succeeded(), is(true));
            assertThat(schemaFuture.result(), is(instanceOf(MySqlSchema.class)));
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
