package io.carml.engine.iotests;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.carml.engine.RmlMapperException;
import io.carml.engine.rdf.RdfRmlMapper;
import io.carml.model.Mapping;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.stream.Collectors;
import org.eclipse.rdf4j.model.BNode;
import org.eclipse.rdf4j.model.util.Values;
import org.eclipse.rdf4j.model.vocabulary.RDFS;
import org.eclipse.rdf4j.model.vocabulary.XSD;
import org.eclipse.rdf4j.rio.RDFFormat;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class SourcelessTriplesMapTest {

    private static final String PREFIXES = """
            @prefix rml: <http://w3id.org/rml/> .
            @prefix rdfs: <http://www.w3.org/2000/01/rdf-schema#> .
            @prefix xsd: <http://www.w3.org/2001/XMLSchema#> .
            @prefix ex: <http://example.com/> .
            """;

    private static final String SUBJECT = "http://example.com/Gaston";

    private static RdfRmlMapper mapperFor(String triplesMap) {
        var turtle = PREFIXES + triplesMap;
        try (var mappingStream = new ByteArrayInputStream(turtle.getBytes(StandardCharsets.UTF_8))) {
            return RdfRmlMapper.builder()
                    .mapping(Mapping.of(RDFFormat.TURTLE, mappingStream))
                    .build();
        } catch (IOException ioException) {
            throw new UncheckedIOException(ioException);
        }
    }

    @Test
    void map_givenConstantTermMaps_producesOneStatement() {
        var mapper = mapperFor("""
                ex:TriplesMap a rml:TriplesMap ;
                  rml:subjectMap [ rml:constant ex:Gaston ] ;
                  rml:predicateObjectMap [
                    rml:predicate rdfs:label ;
                    rml:objectMap [ rml:constant "Gaston Lagaffe" ] ;
                  ] .
                """);

        var model = mapper.mapToModel();

        assertThat(model).hasSize(1);
        assertThat(model.contains(Values.iri(SUBJECT), RDFS.LABEL, Values.literal("Gaston Lagaffe")))
                .isTrue();
    }

    @Test
    void map_givenNoTriplesMapType_identifiesTriplesMapBySubjectMap() {
        var mapper = mapperFor("""
                ex:TriplesMap rml:subject ex:Gaston ;
                  rml:predicateObjectMap [ rml:predicate rdfs:label ; rml:object "Gaston Lagaffe" ] .
                """);

        assertThat(mapper.mapToModel()).hasSize(1);
    }

    @Test
    void map_givenBlankNodeSubjectWithoutExpression_producesOneBlankNode() {
        var mapper = mapperFor("""
                ex:TriplesMap a rml:TriplesMap ;
                  rml:subjectMap [ rml:termType rml:BlankNode ] ;
                  rml:predicateObjectMap [ rml:predicate rdfs:label ; rml:object "Gaston Lagaffe" ] .
                """);

        var model = mapper.mapToModel();

        assertThat(model).hasSize(1);
        assertThat(model.subjects()).allMatch(BNode.class::isInstance);
    }

    @Test
    void map_givenConstantWithLanguageMap_producesLanguageTaggedLiteral() {
        var mapper = mapperFor("""
                ex:TriplesMap a rml:TriplesMap ;
                  rml:subjectMap [ rml:constant ex:Gaston ] ;
                  rml:predicateObjectMap [
                    rml:predicate rdfs:label ;
                    rml:objectMap [
                      rml:constant "Gaston Lagaffe" ;
                      rml:languageMap [ rml:constant "fr-BE" ] ;
                    ] ;
                  ] .
                """);

        var model = mapper.mapToModel();

        assertThat(model.contains(Values.iri(SUBJECT), RDFS.LABEL, Values.literal("Gaston Lagaffe", "fr-BE")))
                .isTrue();
    }

    @Test
    void map_givenConstantWithDatatypeMap_producesDatatypedLiteral() {
        var mapper = mapperFor("""
                ex:TriplesMap a rml:TriplesMap ;
                  rml:subjectMap [ rml:constant ex:Gaston ] ;
                  rml:predicateObjectMap [
                    rml:predicate ex:age ;
                    rml:objectMap [ rml:constant "42" ; rml:datatype xsd:integer ] ;
                  ] .
                """);

        var model = mapper.mapToModel();

        assertThat(model.contains(
                        Values.iri(SUBJECT), Values.iri("http://example.com/age"), Values.literal("42", XSD.INTEGER)))
                .isTrue();
    }

    @Test
    void mapToNTriplesBytes_givenConstantTermMaps_producesOneLine() {
        var mapper = mapperFor("""
                ex:TriplesMap a rml:TriplesMap ;
                  rml:subjectMap [ rml:constant ex:Gaston ] ;
                  rml:predicateObjectMap [ rml:predicate rdfs:label ; rml:object "Gaston Lagaffe" ] .
                """);

        var output = mapper.mapToNTriplesBytes()
                .map(bytes -> new String(bytes, StandardCharsets.UTF_8))
                .collect(Collectors.joining())
                .block();

        assertThat(output)
                .isEqualTo(
                        "<http://example.com/Gaston> <http://www.w3.org/2000/01/rdf-schema#label> \"Gaston Lagaffe\" .\n");
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                // A template is not constant-valued, with or without a reference.
                "rml:subjectMap [ rml:template \"http://example.com/Gaston\" ] ;"
                        + " rml:predicateObjectMap [ rml:predicate rdfs:label ; rml:object \"Gaston\" ]",
                "rml:subjectMap [ rml:constant ex:Gaston ] ;"
                        + " rml:predicateObjectMap [ rml:predicate rdfs:label ; rml:objectMap [ rml:reference \"name\" ] ]",
                "rml:subjectMap [ rml:constant ex:Gaston ] ;"
                        + " rml:predicateObjectMap [ rml:predicate rdfs:label ; rml:objectMap ["
                        + " rml:constant \"Gaston\" ; rml:languageMap [ rml:reference \"lang\" ] ] ]",
                "rml:subjectMap [ rml:constant ex:Gaston ] ;"
                        + " rml:predicateObjectMap [ rml:predicate rdfs:label ; rml:objectMap ["
                        + " rml:functionExecution [ rml:functionMap [ rml:reference \"fn\" ] ] ] ]",
                "rml:subjectMap [ rml:constant ex:Gaston ; rml:graphMap [ rml:template \"http://example.com/{g}\" ] ] ;"
                        + " rml:predicateObjectMap [ rml:predicate rdfs:label ; rml:object \"Gaston\" ]"
            })
    void build_givenTermMapThatNeedsSourceData_throwsException(String triplesMapBody) {
        var triplesMap = "ex:TriplesMap a rml:TriplesMap ; %s .".formatted(triplesMapBody);

        var exception = assertThrows(
                RmlMapperException.class, () -> mapperFor(triplesMap).mapToModel());

        assertThat(exception).hasMessageContaining("A triples map without a logical source");
    }

    @ParameterizedTest
    @ValueSource(strings = {"", " ; rml:joinCondition [ rml:child \"name\" ; rml:parent \"name\" ]"})
    void build_givenParentTriplesMapWithoutLogicalSource_throwsException(String joinCondition) {
        var triplesMaps = """
                ex:Parent a rml:TriplesMap ;
                  rml:subjectMap [ rml:constant ex:Gaston ] ;
                  rml:predicateObjectMap [ rml:predicate rdfs:label ; rml:object "Gaston Lagaffe" ] .

                ex:Child a rml:TriplesMap ;
                  rml:logicalSource [
                    rml:referenceFormulation rml:CSV ;
                    rml:source [ a rml:RelativePathSource ; rml:path "people.csv" ] ;
                  ] ;
                  rml:subjectMap [ rml:template "http://example.com/{name}" ] ;
                  rml:predicateObjectMap [
                    rml:predicate rdfs:seeAlso ;
                    rml:objectMap [ rml:parentTriplesMap ex:Parent%s ] ;
                  ] .
                """.formatted(joinCondition);

        var exception = assertThrows(
                RmlMapperException.class, () -> mapperFor(triplesMaps).mapToModel());

        assertThat(exception).hasMessageContaining("has no logical source");
    }

    @Test
    void map_givenTwoBlankNodeSubjects_producesDistinctBlankNodes() {
        var mapper = mapperFor("""
                ex:A a rml:TriplesMap ;
                  rml:subjectMap [ rml:termType rml:BlankNode ] ;
                  rml:predicateObjectMap [ rml:predicate rdfs:label ; rml:object "a" ] .

                ex:B a rml:TriplesMap ;
                  rml:subjectMap [ rml:termType rml:BlankNode ] ;
                  rml:predicateObjectMap [ rml:predicate rdfs:label ; rml:object "b" ] .
                """);

        assertThat(mapper.mapToModel().subjects()).hasSize(2);
    }

    @Test
    void build_givenReferencingObjectMapToParentWithLogicalSource_throwsException() {
        var triplesMaps = """
                ex:Parent a rml:TriplesMap ;
                  rml:logicalSource [
                    rml:referenceFormulation rml:CSV ;
                    rml:source [ a rml:RelativePathSource ; rml:path "people.csv" ] ;
                  ] ;
                  rml:subjectMap [ rml:template "http://example.com/{name}" ] .

                ex:Child a rml:TriplesMap ;
                  rml:subjectMap [ rml:constant ex:Gaston ] ;
                  rml:predicateObjectMap [
                    rml:predicate rdfs:seeAlso ;
                    rml:objectMap [ rml:parentTriplesMap ex:Parent ] ;
                  ] .
                """;

        var exception = assertThrows(
                RmlMapperException.class, () -> mapperFor(triplesMaps).mapToModel());

        assertThat(exception).hasMessageContaining("A triples map without a logical source");
    }

    @Test
    void map_givenBlankNodeObjectWithoutExpression_producesBlankNodeObject() {
        var mapper = mapperFor("""
                ex:TriplesMap a rml:TriplesMap ;
                  rml:subjectMap [ rml:constant ex:Gaston ] ;
                  rml:predicateObjectMap [
                    rml:predicate rdfs:seeAlso ;
                    rml:objectMap [ rml:termType rml:BlankNode ] ;
                  ] ;
                  rml:predicateObjectMap [
                    rml:predicate rdfs:isDefinedBy ;
                    rml:objectMap [ rml:termType rml:BlankNode ] ;
                  ] .
                """);

        var model = mapper.mapToModel();

        assertThat(model).hasSize(2);
        assertThat(model.objects()).hasSize(2).allMatch(BNode.class::isInstance);
    }

    @Test
    void build_givenLogicalViewWithoutViewOn_throwsException() {
        var triplesMaps = """
                ex:View a rml:LogicalView ;
                  rml:field [ rml:fieldName "name" ; rml:reference "name" ] .

                ex:TriplesMap a rml:TriplesMap ;
                  rml:logicalSource ex:View ;
                  rml:subjectMap [ rml:constant ex:Gaston ] ;
                  rml:predicateObjectMap [ rml:predicate rdfs:label ; rml:object "Gaston Lagaffe" ] .
                """;

        var exception = assertThrows(
                RmlMapperException.class, () -> mapperFor(triplesMaps).mapToModel());

        assertThat(exception).hasMessageContaining("Logical view has no rml:viewOn");
    }
}
