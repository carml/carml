package io.carml.engine.rdf;

import static org.assertj.core.api.Assertions.assertThat;

import io.carml.util.RmlMappingLoader;
import java.io.InputStream;
import java.util.Objects;
import org.eclipse.rdf4j.model.util.ModelCollector;
import org.eclipse.rdf4j.model.util.Values;
import org.eclipse.rdf4j.model.vocabulary.XSD;
import org.eclipse.rdf4j.rio.RDFFormat;
import org.junit.jupiter.api.Test;

class NestedFieldNaturalDatatypeTest {

    @Test
    void givenJsonNumberInIterableField_whenMap_thenLiteralHasNaturalDatatype() {
        var mapping = RmlMappingLoader.build().load(RDFFormat.TURTLE, resource("nested-field-datatype.rml.ttl"));
        var rmlMapper = RdfRmlMapper.builder().triplesMaps(mapping).build();

        var model = rmlMapper
                .map(resource("nested-field-datatype.json"))
                .collect(ModelCollector.toTreeModel())
                .block();

        var line = Values.iri("http://example.com/order/o1/line/A");
        assertThat(model)
                .isNotNull()
                .anyMatch(statement -> statement.getSubject().equals(line)
                        && statement.getPredicate().equals(Values.iri("http://example.com/ns#total"))
                        && statement.getObject().equals(Values.literal("7", XSD.INTEGER)))
                // A field nested in an iterable field is evaluated against the nested record, so its
                // datatype has to come from that record too.
                .anyMatch(statement -> statement.getSubject().equals(line)
                        && statement.getPredicate().equals(Values.iri("http://example.com/ns#qty"))
                        && statement.getObject().equals(Values.literal("2", XSD.INTEGER)));
    }

    private static InputStream resource(String name) {
        return Objects.requireNonNull(NestedFieldNaturalDatatypeTest.class.getResourceAsStream(name));
    }
}
