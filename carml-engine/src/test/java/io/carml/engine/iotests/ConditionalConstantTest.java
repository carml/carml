package io.carml.engine.iotests;

import static org.assertj.core.api.Assertions.assertThat;

import io.carml.engine.rdf.RdfRmlMapper;
import io.carml.model.Mapping;
import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import org.eclipse.rdf4j.model.Model;
import org.eclipse.rdf4j.model.util.Values;
import org.eclipse.rdf4j.model.vocabulary.RDFS;
import org.eclipse.rdf4j.model.vocabulary.XSD;
import org.eclipse.rdf4j.rio.RDFFormat;
import org.junit.jupiter.api.Test;

class ConditionalConstantTest {

    private static final String MAPPING = """
            @prefix rml: <http://w3id.org/rml/> .
            @prefix rdfs: <http://www.w3.org/2000/01/rdf-schema#> .
            @prefix xsd: <http://www.w3.org/2001/XMLSchema#> .
            @prefix carml: <http://carml.taxonic.com/carml/> .
            @prefix ex: <http://example.com/> .

            ex:TriplesMap a rml:TriplesMap ;
              rml:logicalSource [
                rml:source [ a carml:Stream ; carml:streamName "input" ] ;
                rml:referenceFormulation rml:JSONPath ;
                rml:iterator "$[*]" ;
              ] ;
              rml:subjectMap [ rml:template "http://example.com/{$.name}" ] ;
              rml:predicateObjectMap [
                rml:predicate rdfs:comment ;
                rml:objectMap [ rml:constant "plain" ; rml:condition [ rml:isNotNull "$.nick" ] ] ;
              ] ;
              rml:predicateObjectMap [
                rml:predicate rdfs:label ;
                rml:objectMap [ rml:constant "typed"^^xsd:token ; rml:condition [ rml:isNotNull "$.nick" ] ] ;
              ] ;
              rml:predicateObjectMap [
                rml:predicate rdfs:seeAlso ;
                rml:objectMap [ rml:constant ex:iri ; rml:condition [ rml:isNotNull "$.nick" ] ] ;
              ] ;
              rml:predicateObjectMap [
                rml:predicate rdfs:isDefinedBy ;
                rml:objectMap [
                  rml:constant "tagged" ;
                  rml:languageMap [ rml:constant "en" ] ;
                  rml:condition [ rml:isNotNull "$.nick" ] ;
                ] ;
              ] .
            """;

    private static final String INPUT = """
            [{"name": "Fantasio", "nick": "Fan"}, {"name": "Spirou", "nick": null}]
            """;

    private static InputStream stream(String content) {
        return new ByteArrayInputStream(content.getBytes(StandardCharsets.UTF_8));
    }

    private static Model map() {
        var mapper = RdfRmlMapper.builder()
                .mapping(Mapping.of(RDFFormat.TURTLE, stream(MAPPING)))
                .build();
        return mapper.mapToModel(Map.of("input", stream(INPUT)));
    }

    @Test
    void map_givenConditionThatHolds_producesConstantUnchanged() {
        var subject = Values.iri("http://example.com/Fantasio");

        var model = map();

        assertThat(model.contains(subject, RDFS.COMMENT, Values.literal("plain")))
                .isTrue();
        assertThat(model.contains(subject, RDFS.LABEL, Values.literal("typed", XSD.TOKEN)))
                .isTrue();
        assertThat(model.contains(subject, RDFS.SEEALSO, Values.iri("http://example.com/iri")))
                .isTrue();
        assertThat(model.contains(subject, RDFS.ISDEFINEDBY, Values.literal("tagged", "en")))
                .isTrue();
    }

    @Test
    void map_givenConditionThatFails_producesNoStatement() {
        var model = map();

        assertThat(model).hasSize(4);
        assertThat(model.filter(Values.iri("http://example.com/Spirou"), null, null))
                .isEmpty();
    }
}
