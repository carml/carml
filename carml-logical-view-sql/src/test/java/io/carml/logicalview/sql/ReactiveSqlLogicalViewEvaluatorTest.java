package io.carml.logicalview.sql;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.nullValue;
import static org.hamcrest.Matchers.sameInstance;

import io.carml.logicalview.sql.ReactiveSqlLogicalViewEvaluator.ColumnMetadata;
import io.vertx.core.buffer.Buffer;
import java.util.Map;
import java.util.Set;
import org.eclipse.rdf4j.model.vocabulary.XSD;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

class ReactiveSqlLogicalViewEvaluatorTest {

    private static final ColumnMetadata EMPTY_METADATA = new ColumnMetadata(Map.of(), Set.of());

    @Nested
    class CoerceValue {

        @Test
        void coerceValue_givenNumberAndBooleanColumn_thenCoercesToBoolean() {
            var metadata = new ColumnMetadata(Map.of("flag", XSD.BOOLEAN), Set.of("flag"));

            assertThat(ReactiveSqlLogicalViewEvaluator.coerceValue(1, "flag", metadata), is(true));
            assertThat(ReactiveSqlLogicalViewEvaluator.coerceValue(0, "flag", metadata), is(false));
        }

        @Test
        void coerceValue_givenNumberAndNonBooleanColumn_thenReturnsNumberUnchanged() {
            var value = Integer.valueOf(42);

            assertThat(ReactiveSqlLogicalViewEvaluator.coerceValue(value, "id", EMPTY_METADATA), sameInstance(value));
        }

        @Test
        void coerceValue_givenVertxBuffer_thenUnwrapsToByteArray() {
            var bytes = new byte[] {(byte) 0x89, 0x50, 0x4E, 0x47};
            var buffer = Buffer.buffer(bytes);

            var coerced = ReactiveSqlLogicalViewEvaluator.coerceValue(buffer, "photo", EMPTY_METADATA);

            assertThat(coerced, is(equalTo(bytes)));
        }

        @Test
        void coerceValue_givenEmptyVertxBuffer_thenUnwrapsToEmptyByteArray() {
            var buffer = Buffer.buffer(new byte[0]);

            var coerced = ReactiveSqlLogicalViewEvaluator.coerceValue(buffer, "photo", EMPTY_METADATA);

            assertThat(coerced, is(equalTo(new byte[0])));
        }

        @Test
        void coerceValue_givenNullValue_thenReturnsNull() {
            assertThat(ReactiveSqlLogicalViewEvaluator.coerceValue(null, "any", EMPTY_METADATA), is(nullValue()));
        }

        @Test
        void coerceValue_givenStringValue_thenReturnsValueUnchanged() {
            var value = "hello";

            assertThat(ReactiveSqlLogicalViewEvaluator.coerceValue(value, "name", EMPTY_METADATA), sameInstance(value));
        }

        @Test
        void coerceValue_givenByteArray_thenReturnsArrayUnchanged() {
            // Hex encoding is owned by the engine (CanonicalRdfLexicalForm), not the evaluator —
            // raw byte[] passes through untouched so the engine's xsd:hexBinary path applies.
            var value = new byte[] {(byte) 0x89, 0x50, 0x4E, 0x47};

            assertThat(
                    ReactiveSqlLogicalViewEvaluator.coerceValue(value, "photo", EMPTY_METADATA), sameInstance(value));
        }
    }
}
