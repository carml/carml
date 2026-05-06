package io.carml.logicalview.sql;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;

import org.junit.jupiter.api.Test;

class DatabaseSchemasTest {

    @Test
    void empty_isNotNull() {
        assertThat(DatabaseSchemas.EMPTY, is(notNullValue()));
    }
}
