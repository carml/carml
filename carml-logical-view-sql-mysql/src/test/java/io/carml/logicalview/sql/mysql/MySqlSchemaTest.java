package io.carml.logicalview.sql.mysql;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.sameInstance;

import java.util.HashSet;
import java.util.Set;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

class MySqlSchemaTest {

    @Nested
    class Empty {

        @Test
        void empty_returnsSingleton() {
            assertThat(MySqlSchema.empty(), is(sameInstance(MySqlSchema.empty())));
        }

        @Test
        void empty_isBooleanColumn_returnsFalse() {
            assertThat(MySqlSchema.empty().isBooleanColumn("active"), is(false));
        }
    }

    @Nested
    class OfBooleanColumns {

        @Test
        void null_returnsEmptySingleton() {
            assertThat(MySqlSchema.ofBooleanColumns(null), is(sameInstance(MySqlSchema.empty())));
        }

        @Test
        void emptySet_returnsEmptySingleton() {
            assertThat(MySqlSchema.ofBooleanColumns(Set.of()), is(sameInstance(MySqlSchema.empty())));
        }

        @Test
        void setWithSingleColumn_lookupExactCase_returnsTrue() {
            var schema = MySqlSchema.ofBooleanColumns(Set.of("active"));
            assertThat(schema.isBooleanColumn("active"), is(true));
        }

        @Test
        void setWithOnlyNullElements_returnsEmptySingleton() {
            var src = new HashSet<String>();
            src.add(null);
            assertThat(MySqlSchema.ofBooleanColumns(src), is(sameInstance(MySqlSchema.empty())));
        }

        @Test
        void setWithNullAndRealElement_skipsNullKeepsReal() {
            var src = new HashSet<String>();
            src.add("active");
            src.add(null);
            var schema = MySqlSchema.ofBooleanColumns(src);
            assertThat(schema.isBooleanColumn("active"), is(true));
        }
    }

    @Nested
    class IsBooleanColumn {

        @Test
        void unknownColumn_returnsFalse() {
            var schema = MySqlSchema.ofBooleanColumns(Set.of("active"));
            assertThat(schema.isBooleanColumn("missing"), is(false));
        }

        @Test
        void nullColumn_returnsFalse() {
            var schema = MySqlSchema.ofBooleanColumns(Set.of("active"));
            assertThat(schema.isBooleanColumn(null), is(false));
        }

        @Test
        void storedLowerLookupUpper_returnsTrue() {
            var schema = MySqlSchema.ofBooleanColumns(Set.of("active"));
            assertThat(schema.isBooleanColumn("Active"), is(true));
            assertThat(schema.isBooleanColumn("ACTIVE"), is(true));
        }

        @Test
        void storedUpperLookupLower_returnsTrue() {
            var schema = MySqlSchema.ofBooleanColumns(Set.of("IsActive"));
            assertThat(schema.isBooleanColumn("isactive"), is(true));
            assertThat(schema.isBooleanColumn("ISACTIVE"), is(true));
        }

        @Test
        void storedMixedLookupMixed_returnsTrue() {
            var schema = MySqlSchema.ofBooleanColumns(Set.of("Is_Active"));
            assertThat(schema.isBooleanColumn("iS_aCtIvE"), is(true));
        }
    }
}
