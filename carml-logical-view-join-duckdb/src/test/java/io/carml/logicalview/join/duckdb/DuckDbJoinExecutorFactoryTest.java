package io.carml.logicalview.join.duckdb;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.carml.functions.FunctionRegistry;
import io.carml.logicalview.DefaultExpressionMapEvaluator;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class DuckDbJoinExecutorFactoryTest {

    @Test
    void create_returnsFreshInstancePerCall(@TempDir Path spillDir) {
        var factory = new DuckDbJoinExecutorFactory(1000, true, spillDir);
        try (var first = factory.create(new DefaultExpressionMapEvaluator(FunctionRegistry.create()));
                var second = factory.create(new DefaultExpressionMapEvaluator(FunctionRegistry.create()))) {
            assertThat(first).isNotSameAs(second);
        }
    }

    @Test
    void constructor_negativeThreshold_throws(@TempDir Path spillDir) {
        var ex = assertThrows(IllegalArgumentException.class, () -> new DuckDbJoinExecutorFactory(-1, true, spillDir));
        assertThat(ex.getMessage()).contains("spillThreshold");
    }

    @Test
    void constructor_fileBackedNullSpillDir_throws() {
        var ex = assertThrows(IllegalArgumentException.class, () -> new DuckDbJoinExecutorFactory(100, true, null));
        assertThat(ex.getMessage()).contains("spillDir");
    }

    @Test
    void constructor_inMemoryMode_acceptsNullSpillDir() {
        var factory = new DuckDbJoinExecutorFactory(100, false, null);
        try (var executor = factory.create(new DefaultExpressionMapEvaluator(FunctionRegistry.create()))) {
            assertThat(executor).isNotNull();
        }
    }
}
