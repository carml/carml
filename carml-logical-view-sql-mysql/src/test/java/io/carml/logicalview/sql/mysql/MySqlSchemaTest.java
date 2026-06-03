package io.carml.logicalview.sql.mysql;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.HashSet;
import java.util.Set;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

class MySqlSchemaTest {

    @Nested
    class Empty {

        @Test
        void empty_isBooleanColumn_returnsFalse() {
            assertThat(MySqlSchema.empty().isBooleanColumn("active")).isFalse();
        }
    }

    @Nested
    class OfBooleanColumns {

        @Test
        void null_returnsEmptySingleton() {
            assertThat(MySqlSchema.ofBooleanColumns(null)).isSameAs(MySqlSchema.empty());
        }

        @Test
        void emptySet_returnsEmptySingleton() {
            assertThat(MySqlSchema.ofBooleanColumns(Set.of())).isSameAs(MySqlSchema.empty());
        }

        @Test
        void setWithSingleColumn_lookupExactCase_returnsTrue() {
            var schema = MySqlSchema.ofBooleanColumns(Set.of("active"));
            assertThat(schema.isBooleanColumn("active")).isTrue();
        }

        @Test
        void setWithOnlyNullElements_returnsEmptySingleton() {
            var src = new HashSet<String>();
            src.add(null);
            assertThat(MySqlSchema.ofBooleanColumns(src)).isSameAs(MySqlSchema.empty());
        }

        @Test
        void setWithNullAndRealElement_skipsNullKeepsReal() {
            var src = new HashSet<String>();
            src.add("active");
            src.add(null);
            var schema = MySqlSchema.ofBooleanColumns(src);
            assertThat(schema.isBooleanColumn("active")).isTrue();
        }
    }

    @Nested
    class IsBooleanColumn {

        @Test
        void unknownColumn_returnsFalse() {
            var schema = MySqlSchema.ofBooleanColumns(Set.of("active"));
            assertThat(schema.isBooleanColumn("missing")).isFalse();
        }

        @Test
        void nullColumn_returnsFalse() {
            var schema = MySqlSchema.ofBooleanColumns(Set.of("active"));
            assertThat(schema.isBooleanColumn(null)).isFalse();
        }

        @Test
        void storedLowerLookupUpper_returnsTrue() {
            var schema = MySqlSchema.ofBooleanColumns(Set.of("active"));
            assertThat(schema.isBooleanColumn("Active")).isTrue();
            assertThat(schema.isBooleanColumn("ACTIVE")).isTrue();
        }

        @Test
        void storedUpperLookupLower_returnsTrue() {
            var schema = MySqlSchema.ofBooleanColumns(Set.of("IsActive"));
            assertThat(schema.isBooleanColumn("isactive")).isTrue();
            assertThat(schema.isBooleanColumn("ISACTIVE")).isTrue();
        }

        @Test
        void storedMixedLookupMixed_returnsTrue() {
            var schema = MySqlSchema.ofBooleanColumns(Set.of("Is_Active"));
            assertThat(schema.isBooleanColumn("iS_aCtIvE")).isTrue();
        }
    }
}
