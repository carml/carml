package io.carml.logicalsourceresolver.sourceresolver.aspects;

import static org.assertj.core.api.Assertions.assertThat;

import io.carml.logicalsourceresolver.sourceresolver.PathRelativeTo;
import io.carml.model.impl.CarmlFilePath;
import io.carml.model.impl.source.csvw.CarmlCsvwTable;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class CsvwSourceAspectsTest {

    private CsvwSourceAspects aspects;

    @BeforeEach
    void init() {
        aspects = new CsvwSourceAspects();
    }

    @Test
    void givenCsvwTable_whenSupportsSourceCalled_thenReturnTrue() {
        var csvwTable = CarmlCsvwTable.builder().build();
        assertThat(aspects.supportsSource(csvwTable)).isTrue();
    }

    @Test
    void givenNonCsvwSource_whenSupportsSourceCalled_thenReturnFalse() {
        var filePath = CarmlFilePath.of("foo.csv");
        assertThat(aspects.supportsSource(filePath)).isFalse();
    }

    @Test
    void givenAbsoluteUrl_whenGetUrlCalled_thenReturnUrl() {
        var csvwTable =
                CarmlCsvwTable.builder().url("http://example.org/data.csv").build();
        var urlFunction = aspects.getUrl().orElseThrow();
        var result = urlFunction.apply(csvwTable);

        assertThat(result).isPresent();
        assertThat(result.get()).hasToString("http://example.org/data.csv");
    }

    @Test
    void givenAbsoluteUrl_whenGetPathStringCalled_thenReturnEmpty() {
        var csvwTable =
                CarmlCsvwTable.builder().url("http://example.org/data.csv").build();
        var pathStringFunction = aspects.getPathString().orElseThrow();
        var result = pathStringFunction.apply(csvwTable);

        assertThat(result).isNotPresent();
    }

    @Test
    void givenRelativeUrl_whenGetUrlCalled_thenReturnEmpty() {
        var csvwTable = CarmlCsvwTable.builder().url("data.csv").build();
        var urlFunction = aspects.getUrl().orElseThrow();
        var result = urlFunction.apply(csvwTable);

        assertThat(result).isNotPresent();
    }

    @Test
    void givenRelativeUrl_whenGetPathStringCalled_thenReturnPathString() {
        var csvwTable = CarmlCsvwTable.builder().url("data.csv").build();
        var pathStringFunction = aspects.getPathString().orElseThrow();
        var result = pathStringFunction.apply(csvwTable);

        assertThat(result).isPresent().contains("data.csv");
    }

    @Test
    void givenCsvwTable_whenGetPathRelativeToCalled_thenReturnMappingDirectory() {
        var csvwTable = CarmlCsvwTable.builder().build();
        var pathRelativeToFunction = aspects.getPathRelativeTo().orElseThrow();
        var result = pathRelativeToFunction.apply(csvwTable);

        assertThat(result).isPresent().contains(PathRelativeTo.MAPPING_DIRECTORY);
    }

    @Test
    void givenNullUrl_whenGetUrlCalled_thenReturnEmpty() {
        var csvwTable = CarmlCsvwTable.builder().build();
        var urlFunction = aspects.getUrl().orElseThrow();
        var result = urlFunction.apply(csvwTable);

        assertThat(result).isNotPresent();
    }

    @Test
    void givenNullUrl_whenGetPathStringCalled_thenReturnEmpty() {
        var csvwTable = CarmlCsvwTable.builder().build();
        var pathStringFunction = aspects.getPathString().orElseThrow();
        var result = pathStringFunction.apply(csvwTable);

        assertThat(result).isNotPresent();
    }

    @Test
    void givenNonCsvwSource_whenGetPathRelativeToCalled_thenReturnEmpty() {
        var filePath = CarmlFilePath.of("foo.csv");
        var pathRelativeToFunction = aspects.getPathRelativeTo().orElseThrow();
        var result = pathRelativeToFunction.apply(filePath);

        assertThat(result).isNotPresent();
    }
}
