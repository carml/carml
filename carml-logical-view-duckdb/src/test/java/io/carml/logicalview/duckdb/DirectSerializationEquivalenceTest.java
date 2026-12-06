package io.carml.logicalview.duckdb;

import static org.assertj.core.api.Assertions.assertThat;

import io.carml.engine.MappingResolver;
import io.carml.engine.ResolvedMapping;
import io.carml.engine.rdf.RdfRmlMapper;
import io.carml.logicalview.directserialization.*;
import io.carml.model.TriplesMap;
import io.carml.util.RmlMappingLoader;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.eclipse.rdf4j.model.Model;
import org.eclipse.rdf4j.model.Value;
import org.eclipse.rdf4j.model.util.Models;
import org.eclipse.rdf4j.rio.RDFFormat;
import org.eclipse.rdf4j.rio.Rio;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * The gate that licenses the direct path: for a mapping the planner accepts, the statements DuckDB
 * writes on its own must be the same RDF the Java pipeline produces.
 *
 * <p>Both arms run over the DuckDB evaluator, so the source data reaches them identically and the
 * only difference under test is where the terms are built. Comparison is as RDF rather than as bytes,
 * because the Java encoder escapes non-ASCII to {@code &#92;uXXXX} where DuckDB writes raw UTF-8 —
 * both legal N-Triples for the same term, a divergence
 * {@link DuckDbDirectSerializerEquivalenceTest} pins deliberately.
 *
 * <p>The planner is given an oracle that asserts every field is a plain string column, which is a
 * claim about these fixtures and not a fact about any source. The executor no longer takes that claim
 * on trust: it checks the compiled view's own schema and refuses a plan whose fields are typed, so a
 * wrong oracle costs a fallback rather than wrong output. Both are exercised below.
 */
class DirectSerializationEquivalenceTest {

    private static final AtomicInteger OUTPUT_SEQUENCE = new AtomicInteger();

    /** Asserts every field is a plain string column — true of the CSV fixtures, and checked by the executor. */
    private static final FieldTypeOracle ALL_VARCHAR = fieldName -> FieldKind.VARCHAR;

    @TempDir
    Path tempDir;

    // --- Fixtures ---

    private static final String KROWN_FLAT_MAPPING = """
            @prefix rml: <http://w3id.org/rml/> .
            @prefix ex: <http://example.org/> .
            @prefix xsd: <http://www.w3.org/2001/XMLSchema#> .

            ex:PersonMapping a rml:TriplesMap ;
              rml:logicalSource [
                rml:source [ a rml:RelativePathSource ; rml:root rml:MappingDirectory ; rml:path "people.csv" ] ;
                rml:referenceFormulation rml:CSV ] ;
              rml:subjectMap [ rml:template "http://example.org/person/{id}" ; rml:class ex:Person ] ;
              rml:predicateObjectMap [
                rml:predicate ex:name ;
                rml:objectMap [ rml:reference "name" ] ] ;
              rml:predicateObjectMap [
                rml:predicate ex:label ;
                rml:objectMap [ rml:reference "name" ; rml:language "en" ] ] ;
              rml:predicateObjectMap [
                rml:predicate ex:nick ;
                rml:objectMap [ rml:template "{name} the {id}" ; rml:termType rml:Literal ] ] ;
              rml:predicateObjectMap [
                rml:predicate ex:age ;
                rml:objectMap [ rml:reference "age" ; rml:datatype xsd:integer ] ] ;
              rml:predicateObjectMap [
                rml:predicate ex:homepage ;
                rml:objectMap [ rml:template "http://example.org/home/{id}" ; rml:termType rml:IRI ] ] .
            """;

    private static final String NAMED_GRAPH_MAPPING = """
            @prefix rml: <http://w3id.org/rml/> .
            @prefix ex: <http://example.org/> .

            ex:PersonMapping a rml:TriplesMap ;
              rml:logicalSource [
                rml:source [ a rml:RelativePathSource ; rml:root rml:MappingDirectory ; rml:path "people.csv" ] ;
                rml:referenceFormulation rml:CSV ] ;
              rml:subjectMap [
                rml:template "http://example.org/person/{id}" ;
                rml:class ex:Person ;
                rml:graphMap [ rml:template "http://example.org/graph/{id}" ] ] ;
              rml:predicateObjectMap [
                rml:predicate ex:name ;
                rml:objectMap [ rml:reference "name" ] ] .
            """;

    /**
     * A CSV source reaches NULL through a declared {@code rml:null} token: the compiler passes the
     * declared tokens to {@code read_csv}'s {@code nullstr}, and only substitutes a sentinel that
     * suppresses NULL entirely when no token is declared.
     */
    private static final String NULL_TOKEN_MAPPING = """
            @prefix rml: <http://w3id.org/rml/> .
            @prefix ex: <http://example.org/> .

            ex:PersonMapping a rml:TriplesMap ;
              rml:logicalSource [
                rml:source [ a rml:RelativePathSource ; rml:root rml:MappingDirectory ; rml:path "people.csv" ;
                  rml:null "NULL" ] ;
                rml:referenceFormulation rml:CSV ] ;
              rml:subjectMap [ rml:template "http://example.org/person/{id}" ; rml:class ex:Person ] ;
              rml:predicateObjectMap [
                rml:predicate ex:name ;
                rml:objectMap [ rml:reference "name" ] ] .
            """;

    /** The declared token lands on the field a guard covers, so the two filters have to agree. */
    private static final String NULL_TOKEN_GUARDED_MAPPING = """
            @prefix rml: <http://w3id.org/rml/> .
            @prefix ex: <http://example.org/> .
            @prefix xsd: <http://www.w3.org/2001/XMLSchema#> .

            ex:PersonMapping a rml:TriplesMap ;
              rml:logicalSource [
                rml:source [ a rml:RelativePathSource ; rml:root rml:MappingDirectory ; rml:path "people.csv" ;
                  rml:null "NA" ] ;
                rml:referenceFormulation rml:CSV ] ;
              rml:subjectMap [ rml:template "http://example.org/person/{id}" ; rml:class ex:Person ] ;
              rml:predicateObjectMap [
                rml:predicate ex:age ;
                rml:objectMap [ rml:reference "age" ; rml:datatype xsd:integer ] ] .
            """;

    /**
     * A JSON source projects a per-row type companion for every field, so the executor refuses it
     * whatever the values happen to be.
     */
    private static final String TYPED_JSON_MAPPING = """
            @prefix rml: <http://w3id.org/rml/> .
            @prefix ql: <http://semweb.mmlab.be/ns/ql#> .
            @prefix ex: <http://example.org/> .

            ex:PersonSource a rml:LogicalSource ;
              rml:source [ a rml:RelativePathSource ; rml:root rml:MappingDirectory ; rml:path "people.json" ] ;
              rml:referenceFormulation ql:JSONPath ;
              rml:iterator "$.people[*]" .

            ex:PersonView a rml:LogicalView ;
              rml:viewOn ex:PersonSource ;
              rml:field [ rml:fieldName "id" ; rml:reference "$.id" ] ;
              rml:field [ rml:fieldName "name" ; rml:reference "$.name" ] .

            ex:PersonMapping a rml:TriplesMap ;
              rml:logicalSource ex:PersonView ;
              rml:subjectMap [ rml:template "http://example.org/person/{id}" ] ;
              rml:predicateObjectMap [
                rml:predicate ex:name ;
                rml:objectMap [ rml:reference "name" ] ] .
            """;

    /**
     * Constant literal objects, which reach the compiler by a branch nothing else here exercises. A
     * plain Turtle string carries an explicit {@code xsd:string} datatype by the time RDF4J is done with
     * it, so the plain case also covers the serializer's suppression of that datatype.
     */
    private static final String CONSTANT_LITERAL_MAPPING = """
            @prefix rml: <http://w3id.org/rml/> .
            @prefix ex: <http://example.org/> .

            ex:PersonMapping a rml:TriplesMap ;
              rml:logicalSource [
                rml:source [ a rml:RelativePathSource ; rml:root rml:MappingDirectory ; rml:path "people.csv" ] ;
                rml:referenceFormulation rml:CSV ] ;
              rml:subjectMap [ rml:template "http://example.org/person/{id}" ] ;
              rml:predicateObjectMap [
                rml:predicate ex:kind ;
                rml:objectMap [ rml:constant "a person" ] ] ;
              rml:predicateObjectMap [
                rml:predicate ex:greeting ;
                rml:objectMap [ rml:constant "hello"@en ] ] ;
              rml:predicateObjectMap [
                rml:predicate ex:awkward ;
                rml:objectMap [ rml:constant "it's \\"quoted\\" and \\\\ backslashed" ] ] .
            """;

    /**
     * Two object maps under one predicate, which the planner expands to two branches. Two <em>predicate</em>
     * maps are refused instead: the engine collects a row's predicates into a set, so two rendering the
     * same IRI would give it one statement and the union two.
     */
    private static final String CARTESIAN_POM_MAPPING = """
            @prefix rml: <http://w3id.org/rml/> .
            @prefix ex: <http://example.org/> .

            ex:PersonMapping a rml:TriplesMap ;
              rml:logicalSource [
                rml:source [ a rml:RelativePathSource ; rml:root rml:MappingDirectory ; rml:path "people.csv" ] ;
                rml:referenceFormulation rml:CSV ] ;
              rml:subjectMap [ rml:template "http://example.org/person/{id}" ] ;
              rml:predicateObjectMap [
                rml:predicate ex:name ;
                rml:objectMap [ rml:reference "name" ] ;
                rml:objectMap [ rml:reference "age" ] ] .
            """;

    /** Two predicate maps in one POM — refused, because the engine dedups a row's predicates by value. */
    private static final String MULTI_PREDICATE_MAPPING = """
            @prefix rml: <http://w3id.org/rml/> .
            @prefix ex: <http://example.org/> .

            ex:PersonMapping a rml:TriplesMap ;
              rml:logicalSource [
                rml:source [ a rml:RelativePathSource ; rml:root rml:MappingDirectory ; rml:path "people.csv" ] ;
                rml:referenceFormulation rml:CSV ] ;
              rml:subjectMap [ rml:template "http://example.org/person/{id}" ] ;
              rml:predicateObjectMap [
                rml:predicate ex:name , ex:label ;
                rml:objectMap [ rml:reference "name" ] ] .
            """;

    /**
     * A nullable graph map: when its field is absent the engine still emits the statement, into the
     * default graph. The direct path needs a second branch for exactly those rows.
     */
    private static final String NULLABLE_GRAPH_MAPPING = """
            @prefix rml: <http://w3id.org/rml/> .
            @prefix ex: <http://example.org/> .

            ex:PersonMapping a rml:TriplesMap ;
              rml:logicalSource [
                rml:source [ a rml:RelativePathSource ; rml:root rml:MappingDirectory ; rml:path "people.csv" ;
                  rml:null "NULL" ] ;
                rml:referenceFormulation rml:CSV ] ;
              rml:subjectMap [
                rml:template "http://example.org/person/{id}" ;
                rml:graphMap [ rml:template "http://example.org/graph/{region}" ] ] ;
              rml:predicateObjectMap [
                rml:predicate ex:name ;
                rml:objectMap [ rml:reference "name" ] ] .
            """;

    /** A language map on an IRI-typed object map — evaluated by the engine whatever the term type is. */
    private static final String IRI_WITH_LANGUAGE_MAP_MAPPING = """
            @prefix rml: <http://w3id.org/rml/> .
            @prefix ex: <http://example.org/> .

            ex:PersonMapping a rml:TriplesMap ;
              rml:logicalSource [
                rml:source [ a rml:RelativePathSource ; rml:root rml:MappingDirectory ; rml:path "people.csv" ] ;
                rml:referenceFormulation rml:CSV ] ;
              rml:subjectMap [ rml:template "http://example.org/person/{id}" ] ;
              rml:predicateObjectMap [
                rml:predicate ex:homepage ;
                rml:objectMap [ rml:template "http://example.org/n/{name}" ; rml:termType rml:IRI ;
                  rml:languageMap [ rml:reference "region" ] ] ] .
            """;

    /** A datatype map on an IRI-typed object map — same mechanism, other property. */
    private static final String IRI_WITH_DATATYPE_MAP_MAPPING = """
            @prefix rml: <http://w3id.org/rml/> .
            @prefix ex: <http://example.org/> .

            ex:PersonMapping a rml:TriplesMap ;
              rml:logicalSource [
                rml:source [ a rml:RelativePathSource ; rml:root rml:MappingDirectory ; rml:path "people.csv" ] ;
                rml:referenceFormulation rml:CSV ] ;
              rml:subjectMap [ rml:template "http://example.org/person/{id}" ] ;
              rml:predicateObjectMap [
                rml:predicate ex:homepage ;
                rml:objectMap [ rml:template "http://example.org/n/{name}" ; rml:termType rml:IRI ;
                  rml:datatypeMap [ rml:reference "region" ] ] ] .
            """;

    /**
     * Graph maps at both levels, plus a POM that declares none. RML unions the two levels rather than
     * letting the POM's replace the subject's, so the first POM's statements land in three graphs.
     */
    private static final String GRAPH_UNION_MAPPING = """
            @prefix rml: <http://w3id.org/rml/> .
            @prefix ex: <http://example.org/> .

            ex:PersonMapping a rml:TriplesMap ;
              rml:logicalSource [
                rml:source [ a rml:RelativePathSource ; rml:root rml:MappingDirectory ; rml:path "people.csv" ] ;
                rml:referenceFormulation rml:CSV ] ;
              rml:subjectMap [
                rml:template "http://example.org/person/{id}" ;
                rml:graphMap [ rml:constant ex:subjectGraph ] ] ;
              rml:predicateObjectMap [
                rml:predicate ex:name ;
                rml:objectMap [ rml:reference "name" ] ;
                rml:graphMap [ rml:constant ex:pomGraphA ] ;
                rml:graphMap [ rml:constant ex:pomGraphB ] ] ;
              rml:predicateObjectMap [
                rml:predicate ex:age ;
                rml:objectMap [ rml:reference "age" ] ] .
            """;

    /** A constant IRI object, and an explicit xsd:string datatype on a reference. */
    private static final String CONSTANT_IRI_AND_XSD_STRING_MAPPING = """
            @prefix rml: <http://w3id.org/rml/> .
            @prefix ex: <http://example.org/> .
            @prefix xsd: <http://www.w3.org/2001/XMLSchema#> .

            ex:PersonMapping a rml:TriplesMap ;
              rml:logicalSource [
                rml:source [ a rml:RelativePathSource ; rml:root rml:MappingDirectory ; rml:path "people.csv" ] ;
                rml:referenceFormulation rml:CSV ] ;
              rml:subjectMap [ rml:template "http://example.org/person/{id}" ] ;
              rml:predicateObjectMap [
                rml:predicate ex:sameAs ;
                rml:objectMap [ rml:constant ex:TheOnePerson ] ] ;
              rml:predicateObjectMap [
                rml:predicate ex:name ;
                rml:objectMap [ rml:reference "name" ; rml:datatype xsd:string ] ] .
            """;

    /** A POM-level graph map with no subject-level one, so the union mixes graphed and ungraphed branches. */
    private static final String POM_ONLY_GRAPH_MAPPING = """
            @prefix rml: <http://w3id.org/rml/> .
            @prefix ex: <http://example.org/> .

            ex:PersonMapping a rml:TriplesMap ;
              rml:logicalSource [
                rml:source [ a rml:RelativePathSource ; rml:root rml:MappingDirectory ; rml:path "people.csv" ] ;
                rml:referenceFormulation rml:CSV ] ;
              rml:subjectMap [ rml:template "http://example.org/person/{id}" ; rml:class ex:Person ] ;
              rml:predicateObjectMap [
                rml:predicate ex:name ;
                rml:objectMap [ rml:reference "name" ] ;
                rml:graphMap [ rml:constant ex:nameGraph ] ] ;
              rml:predicateObjectMap [
                rml:predicate ex:age ;
                rml:objectMap [ rml:reference "age" ] ] .
            """;

    /**
     * The typed field sits <em>only</em> in the subject template, and the object is a constant, so it is
     * the one field the precondition has to look at. This is also where the divergence bites hardest:
     * measured, the Java path renders the subject as {@code .../person/1.5E0} and naive concatenation
     * would give {@code .../person/1.5} — not a lost datatype annotation but a different IRI, which
     * silently stops matching in any cross-mapping join.
     */
    private static final String TYPED_SUBJECT_ONLY_MAPPING = """
            @prefix rml: <http://w3id.org/rml/> .
            @prefix ql: <http://semweb.mmlab.be/ns/ql#> .
            @prefix ex: <http://example.org/> .

            ex:PersonSource a rml:LogicalSource ;
              rml:source [ a rml:RelativePathSource ; rml:root rml:MappingDirectory ; rml:path "people.json" ] ;
              rml:referenceFormulation ql:JSONPath ;
              rml:iterator "$.people[*]" .

            ex:PersonView a rml:LogicalView ;
              rml:viewOn ex:PersonSource ;
              rml:field [ rml:fieldName "id" ; rml:reference "$.id" ] .

            ex:PersonMapping a rml:TriplesMap ;
              rml:logicalSource ex:PersonView ;
              rml:subjectMap [ rml:template "http://example.org/person/{id}" ] ;
              rml:predicateObjectMap [
                rml:predicate ex:kind ;
                rml:objectMap [ rml:constant "a person" ] ] .
            """;

    /** A typed subject field whose column type, rather than a companion, is what gives it away. */
    private static final String TYPED_SUBJECT_ONLY_PARQUET_MAPPING = """
            @prefix rml: <http://w3id.org/rml/> .
            @prefix ex: <http://example.org/> .

            ex:PersonMapping a rml:TriplesMap ;
              rml:logicalSource [
                rml:source [ a rml:RelativePathSource ; rml:root rml:MappingDirectory ; rml:path "people.parquet" ] ;
                rml:referenceFormulation rml:CSV ] ;
              rml:subjectMap [ rml:template "http://example.org/person/{id}" ] ;
              rml:predicateObjectMap [
                rml:predicate ex:name ;
                rml:objectMap [ rml:reference "name" ] ] .
            """;

    /** A Parquet source keeps its column types, so the value column itself is not VARCHAR. */
    private static final String TYPED_PARQUET_MAPPING = """
            @prefix rml: <http://w3id.org/rml/> .
            @prefix ex: <http://example.org/> .

            ex:PersonMapping a rml:TriplesMap ;
              rml:logicalSource [
                rml:source [ a rml:RelativePathSource ; rml:root rml:MappingDirectory ; rml:path "people.parquet" ] ;
                rml:referenceFormulation rml:CSV ] ;
              rml:subjectMap [ rml:template "http://example.org/person/{id}" ] ;
              rml:predicateObjectMap [
                rml:predicate ex:age ;
                rml:objectMap [ rml:reference "age" ] ] .
            """;

    private static final String CONFORMING_CSV = "id,name,age\n1,Alice,30\n2,Bob,0\n3,Carol,-7\n";

    // --- The gate ---

    @Test
    @DisplayName("the KROWN flat-CSV shape produces the same RDF through both paths")
    void krownFlatShape_isEquivalentThroughBothPaths() throws Exception {
        writeSource("people.csv", CONFORMING_CSV);

        assertEquivalent(KROWN_FLAT_MAPPING, OutputFormat.NTRIPLES);
    }

    @Test
    @DisplayName("a nasty literal reaching a term through a VARCHAR column survives both paths")
    void nastyLiterals_areEquivalentThroughBothPaths() throws Exception {
        // What a CSV file can faithfully carry: quotes are doubled, a newline and a comma live inside a
        // quoted field, and everything else is written raw. The C0 controls a CSV cannot carry are
        // covered against the Java encoder directly by DuckDbDirectSerializerEquivalenceTest.
        var csv = new StringBuilder("id,name,age\n");
        var nastyValues = List.of(
                "she said \"\"hi\"\" and \\ too",
                "tab\there",
                "line1\nline2",
                "comma, separated",
                "café 中文 😀",
                "\\u0041 is not an A",
                "trailing backslash \\");
        for (var index = 0; index < nastyValues.size(); index++) {
            csv.append("id%d,\"%s\",%d%n".formatted(index, nastyValues.get(index), index));
        }
        writeSource("people.csv", csv.toString());

        assertEquivalent(KROWN_FLAT_MAPPING, OutputFormat.NTRIPLES);
    }

    @Test
    @DisplayName("N-Quads with a named graph produces the same RDF through both paths")
    void namedGraph_isEquivalentThroughBothPaths() throws Exception {
        writeSource("people.csv", CONFORMING_CSV);

        assertEquivalent(NAMED_GRAPH_MAPPING, OutputFormat.NQUADS);
    }

    @Test
    @DisplayName("constant literal objects survive both paths, and xsd:string is not written out")
    void constantLiteralObjects_areEquivalentThroughBothPaths() throws Exception {
        writeSource("people.csv", CONFORMING_CSV);

        var direct = assertEquivalent(CONSTANT_LITERAL_MAPPING, OutputFormat.NTRIPLES);

        // RDF4J gives a plain literal the xsd:string datatype, so the planner puts it in the recipe and
        // the compiler emits it; suppressing it again is the serializer's job, and this is the only test
        // that watches all three do it together.
        assertThat(direct.output()).doesNotContain("^^<http://www.w3.org/2001/XMLSchema#string>");
        assertThat(direct.output()).contains("\"a person\" .").contains("\"hello\"@en .");
    }

    @Test
    @DisplayName("two object maps under one predicate produce two branches, and the same RDF")
    void cartesianObjectMaps_areEquivalentThroughBothPaths() throws Exception {
        writeSource("people.csv", CONFORMING_CSV);

        var direct = assertEquivalent(CARTESIAN_POM_MAPPING, OutputFormat.NTRIPLES);

        assertThat(direct.branchCount()).isEqualTo(2);
        assertThat(direct.statementCount()).isEqualTo(6L);
    }

    @Test
    @DisplayName("two predicate maps in one POM are refused, because the engine dedups them by value")
    void multiplePredicateMaps_areRefused() throws Exception {
        writeSource("people.csv", CONFORMING_CSV);

        assertThat(planReasons(MULTI_PREDICATE_MAPPING, OutputFormat.NTRIPLES))
                .contains(IneligibilityReason.MULTIPLE_PREDICATE_MAPS);
    }

    @Test
    @DisplayName("more than one graph map applying to a statement is refused, for the same reason")
    void multipleGraphMaps_areRefused() throws Exception {
        writeSource("people.csv", CONFORMING_CSV);

        assertThat(planReasons(GRAPH_UNION_MAPPING, OutputFormat.NQUADS))
                .contains(IneligibilityReason.MULTIPLE_GRAPH_MAPS);
    }

    @Test
    @DisplayName("a nullable graph map emits into the default graph for the rows it does not cover")
    void nullableGraphMap_isEquivalentThroughBothPaths() throws Exception {
        // The divergence this closes: RML emits the statement whether or not the graph term is present,
        // so filtering the branch on the graph's fields dropped every uncovered row outright.
        writeSource("people.csv", "id,name,region\n1,Alice,eu\n2,Bob,NULL\n");

        var direct = assertEquivalent(NULLABLE_GRAPH_MAPPING, OutputFormat.NQUADS);

        // One branch carrying the graph, one companion for the rows whose graph term is absent.
        assertThat(direct.branchCount()).isEqualTo(2);
        assertThat(direct.statementCount()).isEqualTo(2L);
        assertThat(graphsIn(direct.output())).containsExactly("http://example.org/graph/eu");
        assertThat(direct.output()
                        .lines()
                        .filter(line -> line.endsWith("\"Bob\" ."))
                        .count())
                .isEqualTo(1L);
    }

    @Test
    @DisplayName("a constant graph map gets no companion branch, so nothing is emitted twice")
    void constantGraphMap_producesNoCompanionBranch() throws Exception {
        // A constant graph term is never absent. A companion guarded by nothing would fire on every row
        // and duplicate every statement into the default graph.
        writeSource("people.csv", CONFORMING_CSV);

        var direct = assertEquivalent(POM_ONLY_GRAPH_MAPPING, OutputFormat.NQUADS);

        // The class triple, the graphed name statement and the ungraphed age statement — three branches.
        // A companion for the constant graph would make it four, and duplicate every name statement.
        assertThat(direct.branchCount()).isEqualTo(3);
        assertThat(direct.statementCount()).isEqualTo(9L);
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("iriPositionMapsTheEngineStillEvaluates")
    @DisplayName("an IRI-position object map carrying a language or datatype map is refused")
    void iriPositionWithLanguageOrDatatypeMap_isRefused(String name, String mapping, IneligibilityReason reason)
            throws Exception {
        // The engine builds the datatype generator and passes the language map before it knows the term
        // type, and evaluates both per row — so an invalid tag aborts the mapping even though the emitted
        // IRI would have ignored it.
        writeSource("people.csv", "id,name,region\n1,Alice,a-english\n");

        assertThat(planReasons(mapping, OutputFormat.NTRIPLES)).contains(reason);
    }

    static Stream<Arguments> iriPositionMapsTheEngineStillEvaluates() {
        return Stream.of(
                Arguments.of(
                        "languageMap", IRI_WITH_LANGUAGE_MAP_MAPPING, IneligibilityReason.LANGUAGE_MAP_IN_IRI_POSITION),
                Arguments.of(
                        "datatypeMap",
                        IRI_WITH_DATATYPE_MAP_MAPPING,
                        IneligibilityReason.DATATYPE_MAP_IN_IRI_POSITION));
    }

    @Test
    @DisplayName("a constant IRI object and an explicit xsd:string datatype survive both paths")
    void constantIriAndExplicitXsdString_areEquivalentThroughBothPaths() throws Exception {
        writeSource("people.csv", CONFORMING_CSV);

        var direct = assertEquivalent(CONSTANT_IRI_AND_XSD_STRING_MAPPING, OutputFormat.NTRIPLES);

        // The constant IRI reaches the compiler outside a class triple for the first time here, and the
        // declared xsd:string reaches the serializer's suppression as an explicitly planned datatype
        // rather than as RDF4J's default for a plain literal.
        assertThat(direct.output()).contains("<http://example.org/sameAs> <http://example.org/TheOnePerson> .");
        assertThat(direct.output()).doesNotContain("^^<http://www.w3.org/2001/XMLSchema#string>");
    }

    @Test
    @DisplayName("a POM-level graph map leaves the other POM's statements ungraphed")
    void pomLevelGraphMapOnly_mixesGraphedAndUngraphedBranches() throws Exception {
        writeSource("people.csv", CONFORMING_CSV);

        var direct = assertEquivalent(POM_ONLY_GRAPH_MAPPING, OutputFormat.NQUADS);

        assertThat(graphsIn(direct.output())).containsExactly("http://example.org/nameGraph");
        // The class triple and the age statements carry no graph, so the union mixes both kinds.
        assertThat(direct.output()
                        .lines()
                        .filter(line -> line.contains("nameGraph"))
                        .count())
                .isEqualTo(3L);
        assertThat(direct.output()
                        .lines()
                        .filter(line -> !line.contains("nameGraph"))
                        .count())
                .isEqualTo(6L);
    }

    @Test
    @DisplayName("a Parquet source is refused, because its value column keeps its own type")
    void typedParquetSource_isRefused() throws Exception {
        writeParquetSource("SELECT '1' AS id, 30 AS age");

        var direct = runDirect(load(TYPED_PARQUET_MAPPING), OutputFormat.NTRIPLES);

        assertThat(direct.outcomes())
                .hasSize(1)
                .allSatisfy(outcome -> assertThat(outcome).isInstanceOf(DirectSerializationOutcome.Refused.class));
        assertThat(refusalReason(direct)).contains("not VARCHAR");
        assertThat(direct.files()).allSatisfy(file -> assertThat(file).doesNotExist());
    }

    @Test
    @DisplayName("a typed field in the subject alone is refused, with no object field to fall back on")
    void typedSubjectFieldAlone_isRefused() throws Exception {
        // The subject is the worst position for this: a wrong subject IRI is wrong on every statement of
        // the mapping. And with a constant object there is no second field whose refusal could mask an
        // unchecked subject.
        writeSource("people.json", "{\"people\":[{\"id\":1.5}]}");

        var direct = runDirect(load(TYPED_SUBJECT_ONLY_MAPPING), OutputFormat.NTRIPLES);

        assertThat(direct.outcomes())
                .hasSize(1)
                .allSatisfy(outcome -> assertThat(outcome).isInstanceOf(DirectSerializationOutcome.Refused.class));
        assertThat(refusalReason(direct)).contains("id");
        assertThat(direct.files()).allSatisfy(file -> assertThat(file).doesNotExist());

        // What the refusal is worth: the Java path canonicalizes the double into the subject IRI, so
        // proceeding would have written a different subject for every row.
        assertThat(runBytePipeline(load(TYPED_SUBJECT_ONLY_MAPPING), OutputFormat.NTRIPLES))
                .contains("<http://example.org/person/1.5E0>");
    }

    @Test
    @DisplayName("a non-VARCHAR subject field is refused on its column type alone")
    void typedSubjectFieldWithNoCompanion_isRefusedOnItsColumnType() throws Exception {
        // A Parquet column carries its type without a companion, so this is the subject-position twin of
        // the object-position Parquet case: the other half of the precondition is what catches it.
        writeParquetSource("SELECT CAST(1.5 AS DOUBLE) AS id, 'Alice' AS name");

        var direct = runDirect(load(TYPED_SUBJECT_ONLY_PARQUET_MAPPING), OutputFormat.NTRIPLES);

        assertThat(direct.outcomes())
                .hasSize(1)
                .allSatisfy(outcome -> assertThat(outcome).isInstanceOf(DirectSerializationOutcome.Refused.class));
        assertThat(refusalReason(direct)).contains("id").contains("DOUBLE").contains("not VARCHAR");
    }

    @Test
    @DisplayName("an empty CSV cell with no rml:null declared is an empty value, not a NULL")
    void emptyCsvCell_isAnEmptyValueThroughBothPaths() throws Exception {
        // The third NULL flavor, and the one a KROWN-shaped mapping actually produces: absent
        // rml:null the sentinel keeps an empty cell as '', which is a present value both paths must
        // treat identically. IRI_SAFE_ASCII accepts a zero-length string, so the row is not a guard
        // violation either.
        writeSource("people.csv", "id,name,age\n1,Alice,30\n2,,7\n");

        var direct = assertEquivalent(KROWN_FLAT_MAPPING, OutputFormat.NTRIPLES);

        assertThat(direct.outcomes())
                .allSatisfy(outcome -> assertThat(outcome).isInstanceOf(DirectSerializationOutcome.Written.class));
        assertThat(direct.output()).contains("<http://example.org/name> \"\" .");
    }

    @Test
    @DisplayName("a JSON source is refused, because every field carries a per-row type companion")
    void typedJsonSource_isRefusedRatherThanSilentlyDivergent() throws Exception {
        // Its values here are all strings, so this refusal is conservative rather than necessary — but
        // whether a JSON field carries a natural datatype is a property of the data, not the schema, and
        // no static check can tell the two apart. F45's end-to-end coverage lives on the CSV rml:null
        // fixtures below, which reach a real SQL NULL without a type companion.
        writeSource(
                "people.json",
                "{\"people\":[{\"id\":\"1\",\"name\":\"Alice\"},{\"id\":\"2\"},{\"id\":\"3\",\"name\":\"Carol\"}]}");

        var direct = runDirect(load(TYPED_JSON_MAPPING), OutputFormat.NTRIPLES);

        assertThat(direct.outcomes())
                .hasSize(1)
                .allSatisfy(outcome -> assertThat(outcome).isInstanceOf(DirectSerializationOutcome.Refused.class));
        assertThat(refusalReason(direct)).contains("type companion");
        assertThat(direct.files()).allSatisfy(file -> assertThat(file).doesNotExist());
    }

    @Test
    @DisplayName("a CSV cell matching a declared rml:null token emits no statement and no blank line")
    void declaredNullToken_emitsNoStatementAndNoBlankLine() throws Exception {
        // The token reaches both a subject field and an object field, so this covers the NULL-subject
        // half of F45 as well: with no subject the row contributes nothing at all, not even its class
        // triple.
        writeSource("people.csv", "id,name\n1,Alice\n2,NULL\nNULL,Carol\n");

        var direct = assertEquivalent(NULL_TOKEN_MAPPING, OutputFormat.NTRIPLES);

        // Alice's class + name triples, and the class triple of the row whose name is NULL.
        assertThat(direct.outcomes()).containsExactly(new DirectSerializationOutcome.Written(3L));
        assertThat(direct.output().lines()).noneMatch(String::isEmpty);
        assertThat(direct.output()).doesNotContain("\n\n");
        // Without the token taking effect the cells would be the literal string and both paths would
        // agree on four statements, testing nothing about NULL.
        assertThat(direct.output()).doesNotContain("NULL");
    }

    @Test
    @DisplayName("a declared null token on a guarded field excludes the row instead of failing the guard")
    void declaredNullTokenOnAGuardedField_excludesTheRowRatherThanFailingTheGuard() throws Exception {
        // The emission filter and the guard filter have to agree about which rows matter: both skip a
        // NULL, so a row the mapping would not emit cannot cost a fallback.
        writeSource("people.csv", "id,age\n1,30\n2,NA\n");

        var direct = assertEquivalent(NULL_TOKEN_GUARDED_MAPPING, OutputFormat.NTRIPLES);

        assertThat(direct.outcomes()).containsExactly(new DirectSerializationOutcome.Written(3L));
        assertThat(direct.output().lines()).noneMatch(String::isEmpty);
        assertThat(direct.output()).doesNotContain("NA");
    }

    @Test
    @DisplayName("data that breaks a guard is not written at all, and the same mapping over clean data is")
    void guardViolatingData_fallsBackWithoutWriting() throws Exception {
        writeSource("people.csv", "id,name,age\n1,Alice,30\nhas space,Bob,41\n");

        var refused = runDirect(load(KROWN_FLAT_MAPPING), OutputFormat.NTRIPLES);

        assertThat(refused.outcomes())
                .hasSize(1)
                .allSatisfy(
                        outcome -> assertThat(outcome).isInstanceOf(DirectSerializationOutcome.GuardViolated.class));
        assertThat(refused.files()).allSatisfy(file -> assertThat(file).doesNotExist());

        writeSource("people.csv", CONFORMING_CSV);
        var accepted = assertEquivalent(KROWN_FLAT_MAPPING, OutputFormat.NTRIPLES);

        assertThat(accepted.outcomes())
                .isNotEmpty()
                .allSatisfy(outcome -> assertThat(outcome).isInstanceOf(DirectSerializationOutcome.Written.class));
    }

    @Test
    @DisplayName("a value that breaks the integer guard also stops the direct path")
    void nonCanonicalIntegerData_fallsBackWithoutWriting() throws Exception {
        // 007 is a legal xsd:integer lexical form the engine normalizes to 7, which SQL concatenation
        // would not — so the guard has to refuse it even though nothing about it looks wrong.
        writeSource("people.csv", "id,name,age\n1,Alice,007\n");

        var refused = runDirect(load(KROWN_FLAT_MAPPING), OutputFormat.NTRIPLES);

        assertThat(refused.outcomes())
                .hasSize(1)
                .allSatisfy(
                        outcome -> assertThat(outcome).isInstanceOf(DirectSerializationOutcome.GuardViolated.class));
    }

    // --- Arms ---

    /** Runs both paths and asserts they denote the same RDF and the same number of statements. */
    private DirectRun assertEquivalent(String mappingTurtle, OutputFormat format) throws Exception {
        var triplesMaps = load(mappingTurtle);

        var fromJava = runBytePipeline(triplesMaps, format);
        var direct = runDirect(triplesMaps, format);

        var javaModel = parse(fromJava, rioFormat(format));
        var directModel = parse(direct.output(), rioFormat(format));

        assertThat(direct.outcomes())
                .as("the fixture must take the direct path, or the comparison below proves nothing")
                .isNotEmpty()
                .allSatisfy(outcome -> assertThat(outcome).isInstanceOf(DirectSerializationOutcome.Written.class));
        assertThat(Models.isomorphic(javaModel, directModel))
                .withFailMessage(
                        "The paths disagree.%nJava  : %s%nDuckDB: %s",
                        sortedLines(fromJava), sortedLines(direct.output()))
                .isTrue();
        assertThat(directModel).isNotEmpty().hasSameSizeAs(javaModel);
        assertThat(direct.output().lines().count()).isEqualTo(fromJava.lines().count());
        assertThat(direct.statementCount())
                .as("the reported count must agree with the file")
                .isEqualTo(direct.output().lines().count());
        return direct;
    }

    private Set<TriplesMap> load(String mappingTurtle) {
        return RmlMappingLoader.build()
                .load(RDFFormat.TURTLE, new ByteArrayInputStream(mappingTurtle.getBytes(StandardCharsets.UTF_8)));
    }

    private String runBytePipeline(Set<TriplesMap> triplesMaps, OutputFormat format) throws SQLException {
        try (var factory =
                new DuckDbLogicalViewEvaluatorFactory(DriverManager.getConnection("jdbc:duckdb:"), tempDir)) {
            // Without this the arm could silently fall back to the reactive evaluator — the CSV and JSON
            // resolvers are both on this module's test classpath — and the comparison would no longer
            // isolate term generation from data reading.
            MappingResolver.resolve(triplesMaps)
                    .forEach(resolvedMapping -> assertThat(factory.match(resolvedMapping.getEffectiveView()))
                            .as("the DuckDB evaluator must claim %s", resolvedMapping.getEffectiveView())
                            .isPresent());

            var mapper = RdfRmlMapper.builder()
                    .triplesMaps(triplesMaps)
                    .fileResolver(tempDir)
                    .logicalViewEvaluatorFactory(factory)
                    .build();

            var bytes = format == OutputFormat.NQUADS ? mapper.mapToNQuadsBytes() : mapper.mapToNTriplesBytes();
            var out = new ByteArrayOutputStream();
            bytes.toStream().forEach(out::writeBytes);
            return out.toString(StandardCharsets.UTF_8);
        }
    }

    /**
     * What the direct path did: one plan, one outcome and one file per resolved mapping, plus the
     * concatenated output.
     */
    private record DirectRun(
            List<DirectPlan> plans, List<DirectSerializationOutcome> outcomes, List<Path> files, String output) {

        long statementCount() {
            return outcomes.stream()
                    .filter(DirectSerializationOutcome.Written.class::isInstance)
                    .mapToLong(outcome -> ((DirectSerializationOutcome.Written) outcome).statementCount())
                    .sum();
        }

        /** The number of statement shapes planned, across every mapping in the run. */
        int branchCount() {
            return plans.stream().mapToInt(plan -> plan.branches().size()).sum();
        }
    }

    private DirectRun runDirect(Set<TriplesMap> triplesMaps, OutputFormat format) throws Exception {
        var plans = new ArrayList<DirectPlan>();
        var outcomes = new ArrayList<DirectSerializationOutcome>();
        var files = new ArrayList<Path>();
        var output = new StringBuilder();

        try (var connection = DriverManager.getConnection("jdbc:duckdb:")) {
            setFileSearchPath(connection);
            for (var resolvedMapping : MappingResolver.resolve(triplesMaps)) {
                var compiledView = DuckDbViewCompiler.compile(
                        resolvedMapping.getEffectiveView(), resolvedMapping.getEvaluationContext());
                var plan = plan(resolvedMapping, format);
                var file = tempDir.resolve("direct-%d.%s"
                        .formatted(OUTPUT_SEQUENCE.incrementAndGet(), format == OutputFormat.NQUADS ? "nq" : "nt"));

                plans.add(plan);
                files.add(file);
                outcomes.add(DuckDbDirectSerializationExecutor.execute(connection, plan, compiledView.sql(), file));
                if (Files.exists(file)) {
                    output.append(Files.readString(file, StandardCharsets.UTF_8));
                }
            }
        }
        return new DirectRun(List.copyOf(plans), List.copyOf(outcomes), List.copyOf(files), output.toString());
    }

    private static DirectPlanRequest planRequest(ResolvedMapping resolvedMapping, OutputFormat format) {
        var predicateObjectMaps = resolvedMapping.getActivePredicateObjectMaps().isEmpty()
                ? resolvedMapping.getOriginalTriplesMap().getPredicateObjectMaps()
                : resolvedMapping.getActivePredicateObjectMaps();

        return new DirectPlanRequest(
                resolvedMapping.getOriginalTriplesMap(),
                resolvedMapping.getEffectiveView(),
                resolvedMapping.getEvaluationContext(),
                predicateObjectMaps,
                format,
                ALL_VARCHAR,
                resolvedMapping.emitsClassTriples());
    }

    private static DirectPlan plan(ResolvedMapping resolvedMapping, OutputFormat format) {
        var result = DirectSerializationPlanner.create().plan(planRequest(resolvedMapping, format));

        assertThat(result.isEligible())
                .withFailMessage("The fixture must be eligible, but the planner said: %s", result.ineligibilities())
                .isTrue();
        return result.plan().orElseThrow();
    }

    // --- Helpers ---

    private void writeSource(String fileName, String content) throws IOException {
        Files.writeString(tempDir.resolve(fileName), content, StandardCharsets.UTF_8);
    }

    private void setFileSearchPath(Connection connection) throws SQLException {
        try (var statement = connection.createStatement()) {
            statement.execute("SET file_search_path = '%s'".formatted(tempDir.toAbsolutePath()));
        }
    }

    private static RDFFormat rioFormat(OutputFormat format) {
        return format == OutputFormat.NQUADS ? RDFFormat.NQUADS : RDFFormat.NTRIPLES;
    }

    private static Model parse(String output, RDFFormat rdfFormat) throws IOException {
        try (var in = new ByteArrayInputStream(output.getBytes(StandardCharsets.UTF_8))) {
            return Rio.parse(in, rdfFormat);
        }
    }

    private static List<String> sortedLines(String output) {
        return output.lines().sorted().toList();
    }

    /** The reasons the planner gives for refusing a mapping, across every resolved mapping. */
    private List<IneligibilityReason> planReasons(String mappingTurtle, OutputFormat format) {
        return MappingResolver.resolve(load(mappingTurtle)).stream()
                .flatMap(resolvedMapping ->
                        DirectSerializationPlanner.create()
                                .plan(planRequest(resolvedMapping, format))
                                .ineligibilities()
                                .stream())
                .map(Ineligibility::reason)
                .toList();
    }

    private static String refusalReason(DirectRun direct) {
        return direct.outcomes().stream()
                .filter(DirectSerializationOutcome.Refused.class::isInstance)
                .map(outcome -> ((DirectSerializationOutcome.Refused) outcome).reason())
                .collect(Collectors.joining("; "));
    }

    /** Writes a Parquet file from a DuckDB query, so its columns keep real types. */
    private void writeParquetSource(String selectSql) throws SQLException {
        try (var connection = DriverManager.getConnection("jdbc:duckdb:");
                var statement = connection.createStatement()) {
            statement.execute("COPY (%s) TO '%s' (FORMAT PARQUET)"
                    .formatted(selectSql, tempDir.resolve("people.parquet").toAbsolutePath()));
        }
    }

    /**
     * The distinct <em>named</em> graphs the N-Quads output puts statements in. {@code contexts()}
     * reports the default graph as a null element, so a mapping that graphs only some of its statements
     * yields one.
     */
    private static Set<String> graphsIn(String nQuads) throws IOException {
        return parse(nQuads, RDFFormat.NQUADS).contexts().stream()
                .filter(Objects::nonNull)
                .map(Value::stringValue)
                .collect(Collectors.toUnmodifiableSet());
    }
}
