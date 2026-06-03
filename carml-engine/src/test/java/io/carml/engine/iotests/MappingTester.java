package io.carml.engine.iotests;

import io.carml.engine.rdf.RdfRmlMapper;
import io.carml.model.Mapping;
import io.carml.testing.assertion.ModelAssert;
import io.carml.util.Models;
import java.io.InputStream;
import java.util.Map;
import java.util.Objects;
import java.util.function.Consumer;
import org.eclipse.rdf4j.model.Model;
import org.eclipse.rdf4j.model.util.ModelCollector;
import org.eclipse.rdf4j.rio.RDFFormat;
import org.eclipse.rdf4j.rio.Rio;

class MappingTester {

    void testMapping(String contextPath, String rmlPath, String outputPath) {
        testMapping(contextPath, rmlPath, outputPath, m -> {}, Map.of());
    }

    void testMapping(
            String contextPath, String rmlPath, String outputPath, Consumer<RdfRmlMapper.Builder> configureMapper) {
        testMapping(contextPath, rmlPath, outputPath, configureMapper, Map.of());
    }

    void testMapping(
            String contextPath,
            String rmlPath,
            String outputPath,
            Consumer<RdfRmlMapper.Builder> configureMapper,
            Map<String, InputStream> namedInputStreams) {
        var mapping = Mapping.of(RDFFormat.TURTLE, MappingTester.class.getResourceAsStream(rmlPath));

        var builder = RdfRmlMapper.builder().classPathResolver(contextPath).mapping(mapping);
        configureMapper.accept(builder);
        var mapper = builder.build();

        Model result;
        if (namedInputStreams.isEmpty()) {
            result = mapper.map().collect(ModelCollector.toTreeModel()).block();
        } else {
            result = mapper.map(namedInputStreams)
                    .collect(ModelCollector.toTreeModel())
                    .block();
        }

        // exit for tests without expected output, such as exception tests
        if (outputPath == null) {
            return;
        }

        var expectedModel = MappingTester.class.getResourceAsStream(outputPath);

        var expected = Models.parse(Objects.requireNonNull(expectedModel), determineRdfFormat(outputPath)).stream()
                .collect(ModelCollector.toTreeModel());

        ModelAssert.assertThat(result).isStrictlyEqualTo(expected);
    }

    RDFFormat determineRdfFormat(String path) {
        return Rio.getParserFormatForFileName(path)
                .orElseThrow(() ->
                        new RuntimeException(String.format("could not determine RDF format from file [%s]", path)));
    }
}
