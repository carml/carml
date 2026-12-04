package io.carml.logicalview.sql;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

class DatabaseSchemasTest {

    @Test
    void empty_isNotNull() {
        assertThat(DatabaseSchemas.EMPTY).isNotNull();
    }
}
