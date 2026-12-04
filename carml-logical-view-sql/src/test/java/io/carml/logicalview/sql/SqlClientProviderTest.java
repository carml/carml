package io.carml.logicalview.sql;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;

import io.carml.model.DatabaseSource;
import io.vertx.core.Vertx;
import io.vertx.sqlclient.Pool;
import io.vertx.sqlclient.SqlConnection;
import java.sql.JDBCType;
import java.util.Optional;
import org.eclipse.rdf4j.model.IRI;
import org.jooq.SQLDialect;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

class SqlClientProviderTest {

    @Nested
    class ToConnectionUri {

        @Test
        void toConnectionUri_mysqlJdbcUrl_stripsJdbcPrefix() {
            assertThat(SqlClientProvider.toConnectionUri("jdbc:mysql://host:3306/db"))
                    .isEqualTo("mysql://host:3306/db");
        }

        @Test
        void toConnectionUri_postgresqlJdbcUrl_stripsJdbcPrefix() {
            assertThat(SqlClientProvider.toConnectionUri("jdbc:postgresql://host:5432/db"))
                    .isEqualTo("postgresql://host:5432/db");
        }

        @Test
        void toConnectionUri_urlWithQueryParams_preservesParams() {
            assertThat(SqlClientProvider.toConnectionUri("jdbc:mysql://host/db?useSSL=false"))
                    .isEqualTo("mysql://host/db?useSSL=false");
        }

        @Test
        void toConnectionUri_nullUrl_throwsIllegalArgumentException() {
            assertThrows(IllegalArgumentException.class, () -> SqlClientProvider.toConnectionUri(null));
        }

        @Test
        void toConnectionUri_nonJdbcUrl_throwsIllegalArgumentException() {
            assertThrows(IllegalArgumentException.class, () -> SqlClientProvider.toConnectionUri("mysql://host/db"));
        }
    }

    @Nested
    class Defaults {

        /**
         * Anonymous SPI impl that overrides only the mandatory members. The factory's graceful-
         * fallback path relies on the defaults declared on {@link SqlClientProvider}.
         */
        private final SqlClientProvider minimalProvider = new SqlClientProvider() {
            @Override
            public boolean supports(DatabaseSource source) {
                return false;
            }

            @Override
            public Pool createPool(Vertx vertx, DatabaseSource source) {
                throw new UnsupportedOperationException();
            }

            @Override
            public SQLDialect dialect() {
                return SQLDialect.DEFAULT;
            }

            @Override
            public Optional<IRI> mapNaturalDatatype(JDBCType jdbcType, String typeName) {
                return Optional.empty();
            }
        };

        @Test
        void providesSchemaIntrospection_default_returnsFalse() {
            assertThat(minimalProvider.providesSchemaIntrospection()).isFalse();
        }

        @Test
        void introspectSchema_default_resolvesToEmpty() {
            var future = minimalProvider.introspectSchema(mock(SqlConnection.class));

            assertThat(future.succeeded()).isTrue();
            assertThat(future.result()).isSameAs(DatabaseSchemas.EMPTY);
        }
    }
}
