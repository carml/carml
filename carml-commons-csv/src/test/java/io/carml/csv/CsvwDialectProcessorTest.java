package io.carml.csv;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.when;

import io.carml.model.source.csvw.CsvwDialect;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
class CsvwDialectProcessorTest {

    @Mock
    private CsvwDialect dialect;

    @Test
    void process_returnsDefaults_whenDialectHasNoOverrides() {
        // Given
        when(dialect.getDelimiter()).thenReturn(null);
        when(dialect.getQuoteChar()).thenReturn(null);
        when(dialect.getCommentPrefix()).thenReturn(null);
        when(dialect.getEncoding()).thenReturn(null);
        when(dialect.getSkipRows()).thenReturn(0);
        when(dialect.getDoubleQuote()).thenReturn(null);
        when(dialect.trim()).thenReturn(false);

        // When
        var config = CsvwDialectProcessor.process(dialect);

        // Then
        assertThat(config.delimiter()).isEmpty();
        assertThat(config.quoteChar()).isEmpty();
        assertThat(config.commentPrefix()).isEmpty();
        assertThat(config.encoding()).isEmpty();
        assertThat(config.skipRows()).isZero();
        assertThat(config.useDoubleQuoteEscaping()).isTrue();
        assertThat(config.trim()).isFalse();
    }

    @Test
    void process_extractsAllProperties_whenDialectIsFullyConfigured() {
        // Given
        when(dialect.getDelimiter()).thenReturn(";");
        when(dialect.getQuoteChar()).thenReturn("'");
        when(dialect.getCommentPrefix()).thenReturn("#");
        when(dialect.getEncoding()).thenReturn("UTF-16");
        when(dialect.getSkipRows()).thenReturn(2);
        when(dialect.getDoubleQuote()).thenReturn("false");
        when(dialect.trim()).thenReturn(true);

        // When
        var config = CsvwDialectProcessor.process(dialect);

        // Then
        assertThat(config.delimiter()).isEqualTo(Optional.of(';'));
        assertThat(config.quoteChar()).isEqualTo(Optional.of('\''));
        assertThat(config.commentPrefix()).isEqualTo(Optional.of('#'));
        assertThat(config.encoding()).isEqualTo(Optional.of("UTF-16"));
        assertThat(config.skipRows()).isEqualTo(2);
        assertThat(config.useDoubleQuoteEscaping()).isFalse();
        assertThat(config.trim()).isTrue();
    }

    @Test
    void process_throwsCsvProcessingException_whenDelimiterIsMultiChar() {
        // Given
        when(dialect.getDelimiter()).thenReturn(";;");

        // When / Then
        var exception = assertThrows(CsvProcessingException.class, () -> CsvwDialectProcessor.process(dialect));
        assertThat(exception.getMessage()).isEqualTo("CSVW delimiter must be a single character, but was ';;'");
    }

    @Test
    void process_throwsCsvProcessingException_whenQuoteCharIsMultiChar() {
        // Given
        when(dialect.getDelimiter()).thenReturn(null);
        when(dialect.getQuoteChar()).thenReturn("''");

        // When / Then
        var exception = assertThrows(CsvProcessingException.class, () -> CsvwDialectProcessor.process(dialect));
        assertThat(exception.getMessage()).isEqualTo("CSVW quote character must be a single character, but was ''''");
    }

    @Test
    void process_throwsCsvProcessingException_whenCommentPrefixIsMultiChar() {
        // Given
        when(dialect.getDelimiter()).thenReturn(null);
        when(dialect.getQuoteChar()).thenReturn(null);
        when(dialect.getCommentPrefix()).thenReturn("##");

        // When / Then
        var exception = assertThrows(CsvProcessingException.class, () -> CsvwDialectProcessor.process(dialect));
        assertThat(exception.getMessage()).isEqualTo("CSVW comment prefix must be a single character, but was '##'");
    }

    @Test
    void process_handlesEmptyStrings_asEmptyOptionals() {
        // Given
        when(dialect.getDelimiter()).thenReturn("");
        when(dialect.getQuoteChar()).thenReturn("");
        when(dialect.getCommentPrefix()).thenReturn("");
        when(dialect.getEncoding()).thenReturn(null);
        when(dialect.getSkipRows()).thenReturn(0);
        when(dialect.getDoubleQuote()).thenReturn(null);
        when(dialect.trim()).thenReturn(false);

        // When
        var config = CsvwDialectProcessor.process(dialect);

        // Then
        assertThat(config.delimiter()).isEmpty();
        assertThat(config.quoteChar()).isEmpty();
        assertThat(config.commentPrefix()).isEmpty();
    }

    @Test
    void process_doubleQuoteTrue_enablesDoubleQuoteEscaping() {
        // Given
        when(dialect.getDelimiter()).thenReturn(null);
        when(dialect.getQuoteChar()).thenReturn(null);
        when(dialect.getCommentPrefix()).thenReturn(null);
        when(dialect.getEncoding()).thenReturn(null);
        when(dialect.getSkipRows()).thenReturn(0);
        when(dialect.getDoubleQuote()).thenReturn("true");
        when(dialect.trim()).thenReturn(false);

        // When
        var config = CsvwDialectProcessor.process(dialect);

        // Then
        assertThat(config.useDoubleQuoteEscaping()).isTrue();
    }

    @Test
    void toChar_returnsEmpty_whenInputIsNull() {
        assertThat(CsvwDialectProcessor.toChar(null, "test")).isEmpty();
    }

    @Test
    void toChar_returnsEmpty_whenInputIsEmpty() {
        assertThat(CsvwDialectProcessor.toChar("", "test")).isEmpty();
    }

    @Test
    void toChar_returnsCharacter_whenInputIsSingleChar() {
        assertThat(CsvwDialectProcessor.toChar(",", "test")).isEqualTo(Optional.of(','));
    }

    @Test
    void toChar_throwsCsvProcessingException_whenInputIsMultiChar() {
        var exception = assertThrows(CsvProcessingException.class, () -> CsvwDialectProcessor.toChar("ab", "test"));
        assertThat(exception.getMessage()).isEqualTo("test must be a single character, but was 'ab'");
    }
}
