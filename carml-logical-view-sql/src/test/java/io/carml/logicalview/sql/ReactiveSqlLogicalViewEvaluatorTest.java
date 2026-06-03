package io.carml.logicalview.sql;

import static org.assertj.core.api.Assertions.assertThat;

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

            assertThat(ReactiveSqlLogicalViewEvaluator.coerceValue(1, "flag", metadata))
                    .isEqualTo(true);
            assertThat(ReactiveSqlLogicalViewEvaluator.coerceValue(0, "flag", metadata))
                    .isEqualTo(false);
        }

        @Test
        void coerceValue_givenNumberAndNonBooleanColumn_thenReturnsNumberUnchanged() {
            var value = Integer.valueOf(42);

            assertThat(ReactiveSqlLogicalViewEvaluator.coerceValue(value, "id", EMPTY_METADATA))
                    .isSameAs(value);
        }

        @Test
        void coerceValue_givenVertxBuffer_thenUnwrapsToByteArray() {
            var bytes = new byte[] {(byte) 0x89, 0x50, 0x4E, 0x47};
            var buffer = Buffer.buffer(bytes);

            var coerced = ReactiveSqlLogicalViewEvaluator.coerceValue(buffer, "photo", EMPTY_METADATA);

            assertThat(coerced).isEqualTo(bytes);
        }

        @Test
        void coerceValue_givenEmptyVertxBuffer_thenUnwrapsToEmptyByteArray() {
            var buffer = Buffer.buffer(new byte[0]);

            var coerced = ReactiveSqlLogicalViewEvaluator.coerceValue(buffer, "photo", EMPTY_METADATA);

            assertThat(coerced).isEqualTo(new byte[0]);
        }

        @Test
        void coerceValue_givenNullValue_thenReturnsNull() {
            assertThat(ReactiveSqlLogicalViewEvaluator.coerceValue(null, "any", EMPTY_METADATA))
                    .isNull();
        }

        @Test
        void coerceValue_givenStringValue_thenReturnsValueUnchanged() {
            var value = "hello";

            assertThat(ReactiveSqlLogicalViewEvaluator.coerceValue(value, "name", EMPTY_METADATA))
                    .isSameAs(value);
        }

        @Test
        void coerceValue_givenByteArray_thenReturnsArrayUnchanged() {
            // Hex encoding is owned by the engine (CanonicalRdfLexicalForm), not the evaluator —
            // raw byte[] passes through untouched so the engine's xsd:hexBinary path applies.
            var value = new byte[] {(byte) 0x89, 0x50, 0x4E, 0x47};

            assertThat(ReactiveSqlLogicalViewEvaluator.coerceValue(value, "photo", EMPTY_METADATA))
                    .isSameAs(value);
        }
    }
}
