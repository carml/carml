package io.carml.logicalview.sql.postgresql;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.carml.model.DatabaseSource;
import java.sql.JDBCType;
import java.util.Optional;
import org.eclipse.rdf4j.model.vocabulary.XSD;
import org.jooq.SQLDialect;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;

class PostgreSqlClientProviderTest {

    private final PostgreSqlClientProvider provider = new PostgreSqlClientProvider();

    // --- createConnectOptions() tests ---

    @Nested
    class CreateConnectOptions {

        @Test
        void createConnectOptions_jdbcDriverParameter_isNotSentToServer() {
            var source = mock(DatabaseSource.class);
            when(source.getJdbcDsn()).thenReturn("jdbc:postgresql://localhost:5432/db?loggerLevel=OFF");

            var options = PostgreSqlClientProvider.createConnectOptions(source);

            assertThat(options.getHost()).isEqualTo("localhost");
            assertThat(options.getPort()).isEqualTo(5432);
            assertThat(options.getDatabase()).isEqualTo("db");
            assertThat(options.getProperties()).doesNotContainKey("loggerlevel");
        }

        @Test
        void createConnectOptions_serverParameter_isKept() {
            var source = mock(DatabaseSource.class);
            when(source.getJdbcDsn()).thenReturn("jdbc:postgresql://localhost/db?search_path=sales&loggerLevel=OFF");

            var options = PostgreSqlClientProvider.createConnectOptions(source);

            assertThat(options.getProperties())
                    .containsEntry("search_path", "sales")
                    .containsKey("client_encoding")
                    .doesNotContainKey("loggerlevel");
        }

        @Test
        void createConnectOptions_sourceCredentials_replaceUrlCredentials() {
            var source = mock(DatabaseSource.class);
            when(source.getJdbcDsn()).thenReturn("jdbc:postgresql://localhost/db?user=urlUser");
            when(source.getUsername()).thenReturn("sourceUser");
            when(source.getPassword()).thenReturn("secret");

            var options = PostgreSqlClientProvider.createConnectOptions(source);

            assertThat(options.getUser()).isEqualTo("sourceUser");
            assertThat(options.getPassword()).isEqualTo("secret");
        }
    }

    // --- supports() tests ---

    @Nested
    class Supports {

        @Test
        void supports_postgresqlDriver_returnsTrue() {
            var source = mock(DatabaseSource.class);
            when(source.getJdbcDriver()).thenReturn("org.postgresql.Driver");

            assertThat(provider.supports(source)).isTrue();
        }

        @ParameterizedTest
        @NullSource
        @ValueSource(strings = {"com.mysql.cj.jdbc.Driver", "com.oracle.jdbc.OracleDriver"})
        void supports_nonPostgresqlDriver_returnsFalse(String driver) {
            var source = mock(DatabaseSource.class);
            when(source.getJdbcDriver()).thenReturn(driver);

            assertThat(provider.supports(source)).isFalse();
        }
    }

    // --- dialect() tests ---

    @Nested
    class Dialect {

        @Test
        void dialect_returnsPostgres() {
            assertThat(provider.dialect()).isEqualTo(SQLDialect.POSTGRES);
        }
    }

    // --- mapNaturalDatatype() tests ---

    @Nested
    class MapNaturalDatatype {

        @Test
        void mapNaturalDatatype_smallint_returnsXsdInteger() {
            assertThat(provider.mapNaturalDatatype(JDBCType.SMALLINT, "int2")).isEqualTo(Optional.of(XSD.INTEGER));
        }

        @Test
        void mapNaturalDatatype_integer_returnsXsdInteger() {
            assertThat(provider.mapNaturalDatatype(JDBCType.INTEGER, "int4")).isEqualTo(Optional.of(XSD.INTEGER));
        }

        @Test
        void mapNaturalDatatype_bigint_returnsXsdInteger() {
            assertThat(provider.mapNaturalDatatype(JDBCType.BIGINT, "int8")).isEqualTo(Optional.of(XSD.INTEGER));
        }

        @Test
        void mapNaturalDatatype_decimal_returnsXsdDecimal() {
            assertThat(provider.mapNaturalDatatype(JDBCType.DECIMAL, "numeric")).isEqualTo(Optional.of(XSD.DECIMAL));
        }

        @Test
        void mapNaturalDatatype_float_returnsXsdDouble() {
            assertThat(provider.mapNaturalDatatype(JDBCType.FLOAT, "float4")).isEqualTo(Optional.of(XSD.DOUBLE));
        }

        @Test
        void mapNaturalDatatype_double_returnsXsdDouble() {
            assertThat(provider.mapNaturalDatatype(JDBCType.DOUBLE, "float8")).isEqualTo(Optional.of(XSD.DOUBLE));
        }

        @Test
        void mapNaturalDatatype_boolean_returnsXsdBoolean() {
            assertThat(provider.mapNaturalDatatype(JDBCType.BOOLEAN, "bool")).isEqualTo(Optional.of(XSD.BOOLEAN));
        }

        @Test
        void mapNaturalDatatype_date_returnsXsdDate() {
            assertThat(provider.mapNaturalDatatype(JDBCType.DATE, "date")).isEqualTo(Optional.of(XSD.DATE));
        }

        @Test
        void mapNaturalDatatype_time_returnsXsdTime() {
            assertThat(provider.mapNaturalDatatype(JDBCType.TIME, "time")).isEqualTo(Optional.of(XSD.TIME));
        }

        @Test
        void mapNaturalDatatype_timeWithTimezone_returnsXsdTime() {
            assertThat(provider.mapNaturalDatatype(JDBCType.TIME_WITH_TIMEZONE, "timetz"))
                    .isEqualTo(Optional.of(XSD.TIME));
        }

        @Test
        void mapNaturalDatatype_timestamp_returnsXsdDatetime() {
            assertThat(provider.mapNaturalDatatype(JDBCType.TIMESTAMP, "timestamp"))
                    .isEqualTo(Optional.of(XSD.DATETIME));
        }

        @Test
        void mapNaturalDatatype_timestampWithTimezone_returnsXsdDatetime() {
            assertThat(provider.mapNaturalDatatype(JDBCType.TIMESTAMP_WITH_TIMEZONE, "timestamptz"))
                    .isEqualTo(Optional.of(XSD.DATETIME));
        }

        @Test
        void mapNaturalDatatype_binary_returnsXsdHexBinary() {
            assertThat(provider.mapNaturalDatatype(JDBCType.BINARY, "bytea")).isEqualTo(Optional.of(XSD.HEXBINARY));
        }

        @Test
        void mapNaturalDatatype_serial_returnsXsdInteger() {
            assertThat(provider.mapNaturalDatatype(JDBCType.VARCHAR, "SERIAL")).isEqualTo(Optional.of(XSD.INTEGER));
        }

        @Test
        void mapNaturalDatatype_bigserial_returnsXsdInteger() {
            assertThat(provider.mapNaturalDatatype(JDBCType.VARCHAR, "BIGSERIAL"))
                    .isEqualTo(Optional.of(XSD.INTEGER));
        }

        @Test
        void mapNaturalDatatype_varchar_returnsEmpty() {
            assertThat(provider.mapNaturalDatatype(JDBCType.VARCHAR, "varchar")).isEmpty();
        }

        @Test
        void mapNaturalDatatype_uuid_returnsEmpty() {
            assertThat(provider.mapNaturalDatatype(JDBCType.VARCHAR, "uuid")).isEmpty();
        }
    }
}
