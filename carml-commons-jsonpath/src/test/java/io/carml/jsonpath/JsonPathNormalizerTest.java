package io.carml.jsonpath;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

class JsonPathNormalizerTest {

    @Test
    void normalizeBracketNotation_simpleBracket_convertsToQuotedDot() {
        assertThat(JsonPathNormalizer.normalizeBracketNotation("$['Country Code']"))
                .isEqualTo("$.\"Country Code\"");
    }

    @Test
    void normalizeBracketNotation_chainedBrackets_convertsAll() {
        assertThat(JsonPathNormalizer.normalizeBracketNotation("$['key1']['key2']"))
                .isEqualTo("$.\"key1\".\"key2\"");
    }

    @Test
    void normalizeBracketNotation_mixedDotAndBracket_convertsBracketOnly() {
        assertThat(JsonPathNormalizer.normalizeBracketNotation("$.foo['bar']")).isEqualTo("$.foo.\"bar\"");
    }

    @Test
    void normalizeBracketNotation_escapedBraces_unescapesRmlSequences() {
        assertThat(JsonPathNormalizer.normalizeBracketNotation("$['\\{Name\\}']"))
                .isEqualTo("$.\"{Name}\"");
    }

    @Test
    void normalizeBracketNotation_noBrackets_passesThrough() {
        assertThat(JsonPathNormalizer.normalizeBracketNotation("$.simple")).isEqualTo("$.simple");
    }

    @Test
    void normalizeBracketNotation_mixedBracketAndDotWithSpaces_convertsCorrectly() {
        assertThat(JsonPathNormalizer.normalizeBracketNotation("$['ISO 3166']")).isEqualTo("$.\"ISO 3166\"");
    }

    @Test
    void normalizeBracketNotation_nestedBracketInDotPath_convertsCorrectly() {
        assertThat(JsonPathNormalizer.normalizeBracketNotation("$.data['my field'].value"))
                .isEqualTo("$.data.\"my field\".value");
    }
}
