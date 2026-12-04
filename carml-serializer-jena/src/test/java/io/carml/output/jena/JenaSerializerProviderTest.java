package io.carml.output.jena;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.carml.output.FastSerializerProvider;
import io.carml.output.RdfSerializerFactory;
import io.carml.output.RdfSerializerProvider;
import io.carml.output.RioSerializerProvider;
import io.carml.output.SerializerMode;
import java.util.List;
import java.util.ServiceLoader;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

class JenaSerializerProviderTest {

    private final JenaSerializerProvider provider = new JenaSerializerProvider();

    // ---- supports() ----

    static Stream<Arguments> supportedCombinations() {
        return Stream.of(
                Arguments.of("nt", SerializerMode.STREAMING),
                Arguments.of("nt", SerializerMode.PRETTY),
                Arguments.of("ntriples", SerializerMode.STREAMING),
                Arguments.of("nq", SerializerMode.STREAMING),
                Arguments.of("nq", SerializerMode.PRETTY),
                Arguments.of("nquads", SerializerMode.STREAMING),
                Arguments.of("ttl", SerializerMode.STREAMING),
                Arguments.of("ttl", SerializerMode.PRETTY),
                Arguments.of("turtle", SerializerMode.PRETTY),
                Arguments.of("trig", SerializerMode.STREAMING),
                Arguments.of("trig", SerializerMode.PRETTY),
                Arguments.of("rdf", SerializerMode.PRETTY),
                Arguments.of("rdfxml", SerializerMode.PRETTY),
                Arguments.of("jsonld", SerializerMode.PRETTY),
                Arguments.of("n3", SerializerMode.PRETTY),
                Arguments.of("trix", SerializerMode.STREAMING),
                Arguments.of("trix", SerializerMode.PRETTY),
                Arguments.of("rj", SerializerMode.PRETTY));
    }

    @ParameterizedTest(name = "supports({0}, {1}) = true")
    @MethodSource("supportedCombinations")
    void supports_supportedCombinations_returnsTrue(String format, SerializerMode mode) {
        assertThat(provider.supports(format, mode)).isTrue();
    }

    @ParameterizedTest(name = "supports({0}, BYTE_LEVEL) = false")
    @ValueSource(strings = {"nt", "nq", "ttl", "trig", "rdf", "rdfxml", "jsonld", "n3", "trix", "rj"})
    void supports_byteLevelMode_returnsFalse(String format) {
        assertThat(provider.supports(format, SerializerMode.BYTE_LEVEL)).isFalse();
    }

    @ParameterizedTest(name = "supports({0}, STREAMING) = false (pretty-only format)")
    @ValueSource(strings = {"rdf", "rdfxml", "jsonld", "n3", "rj"})
    void supports_prettyOnlyFormat_returnsFalseForStreaming(String format) {
        assertThat(provider.supports(format, SerializerMode.STREAMING)).isFalse();
    }

    @ParameterizedTest(name = "supports({0}, PRETTY) = true (pretty-only format)")
    @ValueSource(strings = {"rdf", "rdfxml", "jsonld", "n3", "rj"})
    void supports_prettyOnlyFormat_returnsTrueForPretty(String format) {
        assertThat(provider.supports(format, SerializerMode.PRETTY)).isTrue();
    }

    @Test
    void supports_unknownFormat_returnsFalse() {
        assertThat(provider.supports("bogus", SerializerMode.STREAMING)).isFalse();
        assertThat(provider.supports("bogus", SerializerMode.PRETTY)).isFalse();
    }

    @Test
    void supports_nullFormatOrMode_returnsFalse() {
        assertThat(provider.supports(null, SerializerMode.STREAMING)).isFalse();
        assertThat(provider.supports("ttl", null)).isFalse();
    }

    // ---- priority() ----

    @Test
    void priority_returns50() {
        assertThat(provider.priority()).isEqualTo(50);
    }

    // ---- createSerializer() ----

    static Stream<Arguments> streamingFormats() {
        return Stream.of(
                Arguments.of("nt"),
                Arguments.of("ntriples"),
                Arguments.of("nq"),
                Arguments.of("nquads"),
                Arguments.of("ttl"),
                Arguments.of("turtle"),
                Arguments.of("trig"),
                Arguments.of("trix"));
    }

    @ParameterizedTest(name = "createSerializer({0}, STREAMING) returns JenaStreamingSerializer")
    @MethodSource("streamingFormats")
    void createSerializer_streamingModes_returnsStreamingSerializer(String format) {
        try (var serializer = provider.createSerializer(format, SerializerMode.STREAMING)) {
            assertThat(serializer).isInstanceOf(JenaStreamingSerializer.class);
        }
    }

    static Stream<Arguments> allFormats() {
        return Stream.of(
                Arguments.of("nt"),
                Arguments.of("ntriples"),
                Arguments.of("nq"),
                Arguments.of("nquads"),
                Arguments.of("ttl"),
                Arguments.of("turtle"),
                Arguments.of("trig"),
                Arguments.of("rdf"),
                Arguments.of("rdfxml"),
                Arguments.of("jsonld"),
                Arguments.of("n3"),
                Arguments.of("trix"),
                Arguments.of("rj"));
    }

    @ParameterizedTest(name = "createSerializer({0}, PRETTY) returns JenaModelSerializer")
    @MethodSource("allFormats")
    void createSerializer_prettyModes_returnsModelSerializer(String format) {
        try (var serializer = provider.createSerializer(format, SerializerMode.PRETTY)) {
            assertThat(serializer).isInstanceOf(JenaModelSerializer.class);
        }
    }

    @Test
    @SuppressWarnings("resource")
    void createSerializer_byteLevelMode_throwsIllegalArgumentException() {
        var thrown = assertThrows(
                IllegalArgumentException.class, () -> provider.createSerializer("nt", SerializerMode.BYTE_LEVEL));
        assertThat(thrown.getMessage()).isEqualTo("Unsupported format/mode combination: nt/BYTE_LEVEL");
    }

    @Test
    @SuppressWarnings("resource")
    void createSerializer_unknownFormat_throwsIllegalArgumentException() {
        var thrown = assertThrows(
                IllegalArgumentException.class, () -> provider.createSerializer("bogus", SerializerMode.STREAMING));
        assertThat(thrown.getMessage()).isEqualTo("Unsupported format/mode combination: bogus/STREAMING");
    }

    // ---- ServiceLoader discovery ----

    @Test
    void serviceLoader_discoversJenaSerializerProvider() {
        var providers = ServiceLoader.load(RdfSerializerProvider.class).stream()
                .map(ServiceLoader.Provider::get)
                .filter(JenaSerializerProvider.class::isInstance)
                .toList();

        assertThat(providers).hasSize(1);
    }

    @Test
    void serviceLoader_discoversJenaFastAndRioProviders() {
        var providers = ServiceLoader.load(RdfSerializerProvider.class).stream()
                .map(ServiceLoader.Provider::get)
                .toList();

        assertThat(providers.stream().anyMatch(JenaSerializerProvider.class::isInstance))
                .isTrue();
        assertThat(providers.stream().anyMatch(FastSerializerProvider.class::isInstance))
                .isTrue();
        assertThat(providers.stream().anyMatch(RioSerializerProvider.class::isInstance))
                .isTrue();
    }

    // ---- Rio fallback for formats Jena does not support ----

    /**
     * CLI aliases Jena does not natively support. The {@link JenaSerializerProvider} must decline
     * these (so the factory falls back to {@link RioSerializerProvider}); the combined factory must
     * still produce a usable serializer for them in PRETTY mode.
     */
    static Stream<Arguments> jenaUnsupportedAliases() {
        return Stream.of(Arguments.of("ttls"), Arguments.of("trigs"), Arguments.of("ndjsonld"), Arguments.of("brf"));
    }

    @ParameterizedTest(name = "Jena provider declines {0} in PRETTY mode (Rio fallback path)")
    @MethodSource("jenaUnsupportedAliases")
    void supports_jenaUnsupportedAlias_returnsFalse(String format) {
        assertThat(provider.supports(format, SerializerMode.PRETTY)).isFalse();
        assertThat(provider.supports(format, SerializerMode.STREAMING)).isFalse();
    }

    @ParameterizedTest(name = "combined factory produces Rio serializer for Jena-unsupported alias {0}")
    @MethodSource("jenaUnsupportedAliases")
    void combinedFactory_jenaUnsupportedAlias_fallsBackToRio(String format) {
        var factory = RdfSerializerFactory.of(
                List.of(new JenaSerializerProvider(), new RioSerializerProvider(), new FastSerializerProvider()));

        var selected = factory.selectProvider(format, SerializerMode.PRETTY);

        assertThat(selected).isInstanceOf(RioSerializerProvider.class);
        try (var serializer = factory.createSerializer(format, SerializerMode.PRETTY)) {
            assertThat(serializer).isNotNull();
        }
    }
}
