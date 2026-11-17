package io.carml.logicalview.duckdb;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.carml.model.DcatDistribution;
import io.carml.model.FilePath;
import io.carml.model.FileSource;
import io.carml.model.Mapping;
import io.carml.model.Source;
import io.carml.model.impl.CarmlFilePath;
import io.carml.model.source.csvw.CsvwTable;
import io.carml.vocab.Rdf.Rml;
import java.nio.file.Path;
import org.eclipse.rdf4j.model.impl.SimpleValueFactory;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class DuckDbFileSourceUtilsTest {

    @Nested
    class ResolveFilePath {

        @Test
        void fileSource_returnsUrl() {
            var fileSource = mock(FileSource.class);
            when(fileSource.getUrl()).thenReturn("data.json");

            assertThat(DuckDbFileSourceUtils.resolveFilePath(fileSource, null)).isEqualTo("data.json");
        }

        @Test
        void filePath_returnsPath() {
            var filePath = mock(FilePath.class);
            when(filePath.getPath()).thenReturn("/tmp/data.csv");

            assertThat(DuckDbFileSourceUtils.resolveFilePath(filePath, null)).isEqualTo("/tmp/data.csv");
        }

        @Test
        void fileSourceWithNullUrl_throws() {
            var fileSource = mock(FileSource.class);
            when(fileSource.getUrl()).thenReturn(null);

            assertThrows(IllegalArgumentException.class, () -> DuckDbFileSourceUtils.resolveFilePath(fileSource, null));
        }

        @Test
        void fileSourceWithBlankUrl_throws() {
            var fileSource = mock(FileSource.class);
            when(fileSource.getUrl()).thenReturn("  ");

            assertThrows(IllegalArgumentException.class, () -> DuckDbFileSourceUtils.resolveFilePath(fileSource, null));
        }

        @Test
        void filePathWithNullPath_throws() {
            var filePath = mock(FilePath.class);
            when(filePath.getPath()).thenReturn(null);

            assertThrows(IllegalArgumentException.class, () -> DuckDbFileSourceUtils.resolveFilePath(filePath, null));
        }

        @Test
        void filePathWithBlankPath_throws() {
            var filePath = mock(FilePath.class);
            when(filePath.getPath()).thenReturn("   ");

            assertThrows(IllegalArgumentException.class, () -> DuckDbFileSourceUtils.resolveFilePath(filePath, null));
        }

        @Test
        void nullSource_throws() {
            assertThrows(IllegalArgumentException.class, () -> DuckDbFileSourceUtils.resolveFilePath(null, null));
        }

        @Test
        void unsupportedSourceType_throws() {
            var source = mock(Source.class);

            assertThrows(IllegalArgumentException.class, () -> DuckDbFileSourceUtils.resolveFilePath(source, null));
        }

        @Test
        void csvwTable_throws() {
            // The util only handles formulation-agnostic file shapes. CsvwTable carries CSVW
            // semantics that belong to the CSV source handler; passing it here signals a layering
            // bug, so the util refuses loudly instead of silently doing the wrong thing.
            // Passing a CsvwTable without a URL (the default mock) bypasses the URL-resolving
            // branch — CsvwSourceAspects only produces a URL for absolute-URL CsvwTables — so the
            // util still throws the original IllegalArgumentException.
            var csvwTable = mock(CsvwTable.class);

            var exception = assertThrows(
                    IllegalArgumentException.class, () -> DuckDbFileSourceUtils.resolveFilePath(csvwTable, null));
            assertThat(exception.getMessage()).contains("Unsupported source type");
        }

        @Test
        void dcatDistributionWithoutHttpCache_throws() {
            // DCAT distributions are URL-resolvable, but the actual fetch only happens when a
            // DuckDbHttpSourceCache is bound on the compile thread. With no cache bound (this
            // test runs outside the compile path), the URL branch is silently skipped and the
            // util surfaces the original "unsupported" error — same behavior as before this
            // task added the URL branch, so the introspector and other non-compile callers are
            // not affected.
            var distribution = mock(DcatDistribution.class);
            when(distribution.getDownloadUrl())
                    .thenReturn(SimpleValueFactory.getInstance().createIRI("http://example.com/data.json"));

            var exception = assertThrows(
                    IllegalArgumentException.class, () -> DuckDbFileSourceUtils.resolveFilePath(distribution, null));
            assertThat(exception.getMessage()).contains("Unsupported source type");
        }
    }

    @Nested
    class AnchorToFileBasePath {

        @Test
        void relativePath_resolvesAgainstBoundBasePath(@TempDir Path basePath) {
            var filePath = mock(FilePath.class);
            when(filePath.getPath()).thenReturn("data/people.csv");

            var resolved = DuckDbViewCompiler.withFileBasePath(
                    basePath, () -> DuckDbFileSourceUtils.resolveFilePath(filePath, null));

            assertThat(resolved).isEqualTo(basePath.resolve("data/people.csv").toString());
        }

        @Test
        void relativePathAnchoredOnMappingDirectory_resolvesAgainstBoundBasePath(
                @TempDir Path basePath, @TempDir Path mappingDir) {
            var filePath = CarmlFilePath.builder()
                    .path("people.csv")
                    .root(Rml.MappingDirectory)
                    .build();
            var mapping = Mapping.builder()
                    .mappingFilePath(mappingDir.resolve("mapping.ttl"))
                    .build();

            var resolved = DuckDbViewCompiler.withFileBasePath(
                    basePath, () -> DuckDbFileSourceUtils.resolveFilePath(filePath, mapping));

            assertThat(resolved).isEqualTo(basePath.resolve("people.csv").toString());
        }

        @Test
        void relativeFileSourceUrl_resolvesAgainstBoundBasePath(@TempDir Path basePath) {
            var fileSource = mock(FileSource.class);
            when(fileSource.getUrl()).thenReturn("data.json");

            var resolved = DuckDbViewCompiler.withFileBasePath(
                    basePath, () -> DuckDbFileSourceUtils.resolveFilePath(fileSource, null));

            assertThat(resolved).isEqualTo(basePath.resolve("data.json").toString());
        }

        @ParameterizedTest
        @ValueSource(strings = {"/abs/data.csv", "https://example.com/data.csv", "file:///abs/data.csv", "s3://b/k"})
        void absolutePathOrUrl_isLeftAsDeclared(String declared, @TempDir Path basePath) {
            var resolved = DuckDbViewCompiler.withFileBasePath(
                    basePath, () -> DuckDbFileSourceUtils.anchorToFileBasePath(declared));

            assertThat(resolved).isEqualTo(declared);
        }

        @Test
        void relativePath_withoutBasePath_isLeftAsDeclared() {
            assertThat(DuckDbFileSourceUtils.anchorToFileBasePath("data.csv")).isEqualTo("data.csv");
        }
    }

    @Nested
    class CanResolve {

        @Test
        void filePath_returnsTrue() {
            assertThat(DuckDbFileSourceUtils.canResolve(mock(FilePath.class))).isTrue();
        }

        @Test
        void fileSource_returnsTrue() {
            assertThat(DuckDbFileSourceUtils.canResolve(mock(FileSource.class))).isTrue();
        }

        @Test
        void dcatDistributionWithDownloadUrl_returnsTrue() {
            // DcatDistributionFileSourceAspects (registered via SPI) reads dcat:downloadURL and
            // returns a URL; canResolve must surface that as compatibility for the source handlers.
            var distribution = mock(DcatDistribution.class);
            when(distribution.getDownloadUrl())
                    .thenReturn(SimpleValueFactory.getInstance().createIRI("http://example.com/data.json"));

            assertThat(DuckDbFileSourceUtils.canResolve(distribution)).isTrue();
        }

        @Test
        void dcatDistributionWithAccessUrl_returnsTrue() {
            var distribution = mock(DcatDistribution.class);
            when(distribution.getAccessUrl())
                    .thenReturn(SimpleValueFactory.getInstance().createIRI("http://example.com/data.json"));

            assertThat(DuckDbFileSourceUtils.canResolve(distribution)).isTrue();
        }

        @Test
        void dcatDistributionWithoutAnyUrl_returnsFalse() {
            // No URL means no aspects produce one; canResolve should not signal compatibility.
            assertThat(DuckDbFileSourceUtils.canResolve(mock(DcatDistribution.class)))
                    .isFalse();
        }

        @Test
        void unknownSource_returnsFalse() {
            assertThat(DuckDbFileSourceUtils.canResolve(mock(Source.class))).isFalse();
        }

        @Test
        void csvwTableWithoutUrl_returnsFalse() {
            // CsvwTable carries its URL through CsvwSourceAspects which only emits a URL when the
            // table URL is absolute — a default-mocked table has none, so canResolve says no.
            assertThat(DuckDbFileSourceUtils.canResolve(mock(CsvwTable.class))).isFalse();
        }
    }

    @Nested
    class IsParquetFile {

        @Test
        void parquetExtension_returnsTrue() {
            assertThat(DuckDbFileSourceUtils.isParquetFile("data.parquet")).isTrue();
        }

        @Test
        void parqExtension_returnsTrue() {
            assertThat(DuckDbFileSourceUtils.isParquetFile("data.parq")).isTrue();
        }

        @Test
        void uppercaseParquet_returnsTrue() {
            assertThat(DuckDbFileSourceUtils.isParquetFile("DATA.PARQUET")).isTrue();
        }

        @Test
        void csvExtension_returnsFalse() {
            assertThat(DuckDbFileSourceUtils.isParquetFile("data.csv")).isFalse();
        }

        @Test
        void jsonExtension_returnsFalse() {
            assertThat(DuckDbFileSourceUtils.isParquetFile("data.json")).isFalse();
        }
    }
}
