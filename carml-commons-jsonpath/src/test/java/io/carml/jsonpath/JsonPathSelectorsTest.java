package io.carml.jsonpath;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullAndEmptySource;
import org.junit.jupiter.params.provider.ValueSource;

class JsonPathSelectorsTest {

    @Nested
    class IsMultiValuedSelectorTests {

        @ParameterizedTest
        @ValueSource(strings = {"$.items[*]", "$.items[*].name", "$.departments[*].employees[*].name"})
        void isMultiValuedSelector_withArrayWildcard_returnsTrue(String expression) {
            assertThat(JsonPathSelectors.isMultiValuedSelector(expression)).isTrue();
        }

        @ParameterizedTest
        @ValueSource(strings = {"$.*", "$.obj.*", "$.obj.*.label"})
        void isMultiValuedSelector_withChildWildcard_returnsTrue(String expression) {
            assertThat(JsonPathSelectors.isMultiValuedSelector(expression)).isTrue();
        }

        @ParameterizedTest
        @ValueSource(strings = {"$..name", "$.items..value"})
        void isMultiValuedSelector_withDeepScan_returnsTrue(String expression) {
            assertThat(JsonPathSelectors.isMultiValuedSelector(expression)).isTrue();
        }

        @ParameterizedTest
        @ValueSource(strings = {"$.name", "name", "$.items[0]", "$.a.b.c"})
        void isMultiValuedSelector_withDefinitePath_returnsFalse(String expression) {
            assertThat(JsonPathSelectors.isMultiValuedSelector(expression)).isFalse();
        }

        @ParameterizedTest
        @NullAndEmptySource
        void isMultiValuedSelector_withNullOrEmpty_returnsFalse(String expression) {
            assertThat(JsonPathSelectors.isMultiValuedSelector(expression)).isFalse();
        }
    }

    @Nested
    class IsDefinitePathTests {

        @Test
        void isDefinitePath_withDefinitePath_returnsTrue() {
            assertThat(JsonPathSelectors.isDefinitePath("$.name")).isTrue();
        }

        @Test
        void isDefinitePath_withArrayIndex_returnsTrue() {
            assertThat(JsonPathSelectors.isDefinitePath("$.items[0]")).isTrue();
        }

        @Test
        void isDefinitePath_withWildcard_returnsFalse() {
            assertThat(JsonPathSelectors.isDefinitePath("$.items[*]")).isFalse();
        }

        @Test
        void isDefinitePath_withDeepScan_returnsFalse() {
            assertThat(JsonPathSelectors.isDefinitePath("$..name")).isFalse();
        }

        @Test
        void isDefinitePath_withFilter_returnsFalse() {
            assertThat(JsonPathSelectors.isDefinitePath("$.items[?(@.active==true)]"))
                    .isFalse();
        }
    }
}
