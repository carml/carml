package io.carml.csv;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

class CsvDialectConfigTest {

    @Test
    void defaults_hasAllEmptyOptionals() {
        var defaults = CsvDialectConfig.DEFAULTS;

        assertThat(defaults.delimiter()).isEmpty();
        assertThat(defaults.quoteChar()).isEmpty();
        assertThat(defaults.commentPrefix()).isEmpty();
        assertThat(defaults.encoding()).isEmpty();
        assertThat(defaults.skipRows()).isZero();
        assertThat(defaults.useDoubleQuoteEscaping()).isTrue();
        assertThat(defaults.trim()).isFalse();
    }
}
