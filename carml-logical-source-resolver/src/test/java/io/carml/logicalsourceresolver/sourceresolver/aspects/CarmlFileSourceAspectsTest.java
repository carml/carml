package io.carml.logicalsourceresolver.sourceresolver.aspects;

import static org.assertj.core.api.Assertions.assertThat;

import io.carml.logicalsourceresolver.sourceresolver.FileResolver;
import io.carml.model.impl.CarmlFilePath;
import io.carml.model.impl.CarmlFileSource;
import io.carml.vocab.Rdf;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.zip.GZIPOutputStream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class CarmlFileSourceAspectsTest {

    private final CarmlFileSourceAspects aspects = new CarmlFileSourceAspects();

    @TempDir
    Path tempDir;

    @Test
    void givenFileSource_whenSupportsSourceCalled_thenReturnTrue() {
        assertThat(aspects.supportsSource(
                        CarmlFileSource.builder().url("data.xml").build()))
                .isTrue();
        assertThat(aspects.supportsSource(CarmlFilePath.of("data.xml"))).isFalse();
    }

    @Test
    void givenHttpUrl_whenAspectsApplied_thenUrlAndNoPath() {
        var source =
                CarmlFileSource.builder().url("https://example.org/data.xml").build();

        assertThat(aspects.getUrl().orElseThrow().apply(source))
                .hasValueSatisfying(url -> assertThat(url).hasToString("https://example.org/data.xml"));
        assertThat(aspects.getPathString().orElseThrow().apply(source)).isEmpty();
    }

    @Test
    void givenOtherUrlScheme_whenAspectsApplied_thenUrlAndNoPath() {
        var source = CarmlFileSource.builder().url("ftp://example.org/data.xml").build();

        assertThat(aspects.getUrl().orElseThrow().apply(source)).isPresent();
        assertThat(aspects.getPathString().orElseThrow().apply(source)).isEmpty();
    }

    @Test
    void givenPlainPath_whenAspectsApplied_thenPathAndNoUrl() {
        var source = CarmlFileSource.builder().url("data/data.xml").build();

        assertThat(aspects.getUrl().orElseThrow().apply(source)).isEmpty();
        assertThat(aspects.getPathString().orElseThrow().apply(source)).hasValue("data/data.xml");
    }

    @Test
    void givenAbsolutePath_whenResolved_thenReadsFileAtThatPath() throws IOException {
        var file = Files.writeString(tempDir.resolve("abs.xml"), "<d/>");
        var source = CarmlFileSource.builder().url(file.toString()).build();

        var resolver = FileResolver.builder().build();

        assertThat(read(resolver, source)).isEqualTo("<d/>");
    }

    @Test
    void givenRelativeUrlAndBasePath_whenResolved_thenReadsFileUnderBasePath() throws IOException {
        Files.writeString(tempDir.resolve("data.xml"), "<a/>");
        var source = CarmlFileSource.builder().url("data.xml").build();

        var resolver = FileResolver.builder().basePath(tempDir).build();

        assertThat(read(resolver, source)).isEqualTo("<a/>");
    }

    @Test
    void givenFileUrl_whenResolved_thenReadsFile() throws IOException {
        var file = Files.writeString(tempDir.resolve("data.xml"), "<b/>");
        var source = CarmlFileSource.builder().url(file.toUri().toString()).build();

        var resolver = FileResolver.builder().build();

        assertThat(read(resolver, source)).isEqualTo("<b/>");
    }

    @Test
    void givenGzipCompression_whenResolved_thenReadsDecompressedContent() throws IOException {
        var file = tempDir.resolve("data.xml.gz");
        try (var out = new GZIPOutputStream(Files.newOutputStream(file))) {
            out.write("<c/>".getBytes(StandardCharsets.UTF_8));
        }
        var source = CarmlFileSource.builder()
                .url(file.toString())
                .compression(Rdf.Rml.gzip)
                .build();

        var resolver = FileResolver.builder().build();

        assertThat(read(resolver, source)).isEqualTo("<c/>");
    }

    private static String read(FileResolver resolver, CarmlFileSource source) {
        var inputStream =
                resolver.apply(source).orElseThrow().getResolved().orElseThrow().block();
        try (InputStream in = inputStream) {
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
