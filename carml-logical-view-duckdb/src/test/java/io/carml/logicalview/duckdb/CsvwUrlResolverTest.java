package io.carml.logicalview.duckdb;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.carml.model.Mapping;
import io.carml.model.source.csvw.CsvwTable;
import java.nio.file.Path;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class CsvwUrlResolverTest {

    @Nested
    class ResolveCsvwUrl {

        @Test
        void relativeUrlWithMappingBound_anchorsAgainstMappingDirectory(@TempDir Path tempDir) {
            var csvwTable = mock(CsvwTable.class);
            when(csvwTable.getUrl()).thenReturn("data.csv");
            var mapping = Mapping.builder()
                    .mappingFilePath(tempDir.resolve("mapping.ttl"))
                    .build();

            var resolved = CsvwUrlResolver.resolveCsvwUrl(csvwTable, mapping);

            assertThat(resolved).isEqualTo(tempDir.resolve("data.csv").toString());
        }

        @ParameterizedTest
        @ValueSource(
                strings = {
                    // No Mapping context bound (e.g. introspector or test harness): a bare relative URL
                    // falls back to the raw value so DuckDB's file_search_path / CWD takes over. Mirrors
                    // the FilePath fallback in DuckDbFileSourceUtils.
                    "data.csv",
                    // Any URL carrying a scheme bypasses anchoring, including non-http schemes that DuckDB
                    // knows about (s3://, gs://, az://, hf://, ...).
                    "http://example.com/data.csv",
                    "file:///tmp/data.csv",
                    "s3://bucket/data.csv"
                })
        void urlWithoutMappingContext_returnsVerbatim(String url) {
            var csvwTable = mock(CsvwTable.class);
            when(csvwTable.getUrl()).thenReturn(url);

            assertThat(CsvwUrlResolver.resolveCsvwUrl(csvwTable, null)).isEqualTo(url);
        }

        @Test
        void absoluteHttpsUrl_returnsVerbatim(@TempDir Path tempDir) {
            // The mapping context is irrelevant when the URL already carries a scheme.
            var csvwTable = mock(CsvwTable.class);
            when(csvwTable.getUrl()).thenReturn("https://example.com/data.csv");
            var mapping = Mapping.builder()
                    .mappingFilePath(tempDir.resolve("mapping.ttl"))
                    .build();

            assertThat(CsvwUrlResolver.resolveCsvwUrl(csvwTable, mapping)).isEqualTo("https://example.com/data.csv");
        }

        @Test
        void nullUrl_throws() {
            var csvwTable = mock(CsvwTable.class);
            when(csvwTable.getUrl()).thenReturn(null);

            assertThrows(IllegalArgumentException.class, () -> CsvwUrlResolver.resolveCsvwUrl(csvwTable, null));
        }

        @Test
        void blankUrl_throws() {
            var csvwTable = mock(CsvwTable.class);
            when(csvwTable.getUrl()).thenReturn("  ");

            assertThrows(IllegalArgumentException.class, () -> CsvwUrlResolver.resolveCsvwUrl(csvwTable, null));
        }
    }
}
