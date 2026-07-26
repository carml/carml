package io.carml.engine.rdf;

import static org.assertj.core.api.Assertions.assertThat;
import static org.eclipse.rdf4j.model.util.Models.isomorphic;

import io.carml.model.TriplesMap;
import io.carml.output.FastNQuadsSerializer;
import io.carml.util.RmlMappingLoader;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Set;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import org.eclipse.rdf4j.model.Model;
import org.eclipse.rdf4j.rio.RDFFormat;
import org.eclipse.rdf4j.rio.Rio;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * Drives a corpus of mapping shapes through both output pipelines and asserts they agree. The
 * shapes are chosen to cover every branch the per-record POM / subject / triples-mapper evaluation
 * takes: no graphs at all (the short-circuit that aliases the caller's subject-graph map), subject
 * graph maps, POM graph maps, several predicates, multi-valued objects, collection objects
 * (rdf:List) and mergeable collection objects with graphs, and a TriplesMap with two subject maps.
 *
 * <p>Comparison is on <b>sorted line multisets</b>, not raw bytes: subject-map results iterate an
 * identity-ordered {@code Set}, so line order is not stable across builds for anything wider than a
 * single subject map with a single predicate-object map. Blank-node labels are masked before
 * comparison because the two arms run separate mappers and therefore mint different labels for the
 * same structure; label-sensitive equality is covered instead by the isomorphism assertion, which
 * matches blank nodes structurally.
 */
class MapperShapeEquivalenceTest {

    private static final String JSON_DATA = """
            [
              { "id": "1", "name": "Alice",   "age": "30", "tags": ["a", "b"], "g": "one" },
              { "id": "2", "name": "Bob",     "age": "25", "tags": ["c"],      "g": "two" },
              { "id": "1", "name": "Alicia",  "age": "31", "tags": ["d", "e"], "g": "one" }
            ]
            """;

    private static final String PREFIXES = """
            @prefix rml: <http://w3id.org/rml/> .
            @prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .
            @prefix ex: <http://example.org/> .
            @prefix xsd: <http://www.w3.org/2001/XMLSchema#> .
            """;

    private static final String LOGICAL_SOURCE = """
              rml:logicalSource [
                a rml:LogicalSource ;
                rml:source [
                  a rml:RelativePathSource ;
                  rml:root rml:MappingDirectory ;
                  rml:path "data.json" ;
                ] ;
                rml:referenceFormulation rml:JSONPath ;
                rml:iterator "$.*" ;
              ] ;
            """;

    /** Blank-node labels differ between two independent mapper runs; the structure must not. */
    private static final Pattern BLANK_NODE_LABEL = Pattern.compile("_:[A-Za-z0-9]+");

    @TempDir
    Path tempDir;

    @BeforeEach
    void setUp() throws IOException {
        Files.writeString(tempDir.resolve("data.json"), JSON_DATA, StandardCharsets.UTF_8);
    }

    static Stream<Shape> shapes() {
        return Stream.of(
                new Shape(
                        "no graphs",
                        """
                        <#TM> a rml:TriplesMap ;
                        %s
                          rml:subjectMap [ rml:template "http://example.org/person/{$.id}" ; rml:class ex:Person ] ;
                          rml:predicateObjectMap [
                            rml:predicate ex:name ;
                            rml:objectMap [ rml:reference "$.name" ]
                          ] ;
                          rml:predicateObjectMap [
                            rml:predicate ex:age ;
                            rml:objectMap [ rml:reference "$.age" ; rml:datatype xsd:integer ]
                          ] .
                        """,
                        false,
                        "<http://example.org/age> \"30\"^^<http://www.w3.org/2001/XMLSchema#integer> ."),
                new Shape("subject graph map", """
                        <#TM> a rml:TriplesMap ;
                        %s
                          rml:subjectMap [
                            rml:template "http://example.org/person/{$.id}" ;
                            rml:class ex:Person ;
                            rml:graphMap [ rml:template "http://example.org/graph/{$.g}" ] ;
                          ] ;
                          rml:predicateObjectMap [
                            rml:predicate ex:name ;
                            rml:objectMap [ rml:reference "$.name" ]
                          ] .
                        """, false, "\"Alice\" <http://example.org/graph/one> ."),
                new Shape("pom graph map", """
                        <#TM> a rml:TriplesMap ;
                        %s
                          rml:subjectMap [ rml:template "http://example.org/person/{$.id}" ; rml:class ex:Person ] ;
                          rml:predicateObjectMap [
                            rml:predicate ex:name ;
                            rml:objectMap [ rml:reference "$.name" ] ;
                            rml:graphMap [ rml:template "http://example.org/graph/{$.g}" ] ;
                          ] .
                        """, false, "\"Bob\" <http://example.org/graph/two> ."),
                new Shape("subject and pom graph maps", """
                        <#TM> a rml:TriplesMap ;
                        %s
                          rml:subjectMap [
                            rml:template "http://example.org/person/{$.id}" ;
                            rml:class ex:Person ;
                            rml:graphMap [ rml:constant ex:subjectGraph ] ;
                          ] ;
                          rml:predicateObjectMap [
                            rml:predicate ex:name ;
                            rml:objectMap [ rml:reference "$.name" ] ;
                            rml:graphMap [ rml:template "http://example.org/graph/{$.g}" ] ;
                          ] .
                        """, false, "\"Alice\" <http://example.org/subjectGraph> ."),
                new Shape("several predicates", """
                        <#TM> a rml:TriplesMap ;
                        %s
                          rml:subjectMap [ rml:template "http://example.org/person/{$.id}" ] ;
                          rml:predicateObjectMap [
                            rml:predicate ex:name, ex:label, ex:title ;
                            rml:objectMap [ rml:reference "$.name" ]
                          ] .
                        """, false, "<http://example.org/title> \"Alice\" ."),
                new Shape("multi-valued object reference", """
                        <#TM> a rml:TriplesMap ;
                        %s
                          rml:subjectMap [ rml:template "http://example.org/person/{$.id}" ] ;
                          rml:predicateObjectMap [
                            rml:predicate ex:tag ;
                            rml:objectMap [ rml:reference "$.tags.*" ]
                          ] .
                        """, false, "<http://example.org/tag> \"b\" ."),
                new Shape(
                        "gather rdf:List object",
                        """
                        <#TM> a rml:TriplesMap ;
                        %s
                          rml:subjectMap [ rml:template "http://example.org/person/{$.id}" ; rml:class ex:Person ] ;
                          rml:predicateObjectMap [
                            rml:predicate ex:tags ;
                            rml:objectMap [
                              rml:gather ( [ rml:reference "$.tags.*" ] ) ;
                              rml:gatherAs rdf:List ;
                            ]
                          ] .
                        """,
                        true,
                        "<http://www.w3.org/1999/02/22-rdf-syntax-ns#first> \"a\" ."),
                new Shape(
                        "mergeable gather with graphs",
                        """
                        <#TM> a rml:TriplesMap ;
                        %s
                          rml:subjectMap [ rml:template "http://example.org/person/{$.id}" ] ;
                          rml:predicateObjectMap [
                            rml:predicate ex:tags ;
                            rml:objectMap [
                              rml:template "http://example.org/collection/{$.id}" ;
                              rml:gather ( [ rml:reference "$.tags.*" ] ) ;
                              rml:gatherAs rdf:Bag ;
                            ] ;
                            # A plain object alongside the mergeable one, so the POM has graphs, a
                            # non-empty mergeableObjects AND a non-empty regularObjects — the only
                            # shape that makes evaluatePom's !mergeableObjects.contains(obj) filter
                            # discriminate rather than trivially retain everything.
                            rml:objectMap [ rml:reference "$.name" ] ;
                            rml:graphMap [ rml:template "http://example.org/graph/{$.g}" ] ;
                          ] .
                        """,
                        // The gather map's own template makes the collection mergeable and gives it
                        // an IRI head, so this shape carries no blank nodes.
                        false,
                        "<http://www.w3.org/1999/02/22-rdf-syntax-ns#_4> \"e\" <http://example.org/graph/one> ."),
                new Shape(
                        "gather rdf:List subject with class",
                        """
                        <#TM> a rml:TriplesMap ;
                        %s
                          rml:subjectMap [
                            rml:gather ( [ rml:reference "$.tags.*" ] ) ;
                            rml:gatherAs rdf:List ;
                            rml:class ex:TagList ;
                          ] ;
                          rml:predicateObjectMap [
                            rml:predicate ex:of ;
                            rml:objectMap [ rml:reference "$.name" ]
                          ] .
                        """,
                        true,
                        "<http://www.w3.org/1999/02/22-rdf-syntax-ns#first> \"a\" ."),
                new Shape(
                        "gather rdf:List subject with graph map",
                        """
                        <#TM> a rml:TriplesMap ;
                        %s
                          rml:subjectMap [
                            rml:gather ( [ rml:reference "$.tags.*" ] ) ;
                            rml:gatherAs rdf:List ;
                            rml:graphMap [ rml:template "http://example.org/graph/{$.g}" ] ;
                          ] ;
                          rml:predicateObjectMap [
                            rml:predicate ex:of ;
                            rml:objectMap [ rml:reference "$.name" ]
                          ] .
                        """,
                        true,
                        // The collection's structural triples belong in the subject map's graph, per
                        // RMLTC-CC-0010-Lista, which pins exactly this for the gather-object case.
                        "<http://www.w3.org/1999/02/22-rdf-syntax-ns#first> \"a\""
                                + " <http://example.org/graph/one> ."),
                new Shape(
                        "two subject maps",
                        """
                        <#TM> a rml:TriplesMap ;
                        %s
                          rml:subjectMap [ rml:template "http://example.org/person/{$.id}" ; rml:class ex:Person ] ;
                          rml:subjectMap [ rml:template "http://example.org/agent/{$.id}" ; rml:class ex:Agent ] ;
                          rml:predicateObjectMap [
                            rml:predicate ex:name ;
                            rml:objectMap [ rml:reference "$.name" ]
                          ] .
                        """,
                        false,
                        "<http://example.org/agent/1> <http://www.w3.org/1999/02/22-rdf-syntax-ns#type>"
                                + " <http://example.org/Agent> ."));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("shapes")
    void mappingShape_byteOutputMatchesStatementOutput(Shape shape) throws IOException {
        var mapping = loadMapping(shape);

        var byteOutput = collectBytes(mapping);
        var statementOutput = collectStatements(mapping);

        // Sanity: a shape that silently produced nothing, or produced a structure other than the one
        // it is named for, would make the equality assertions below agree vacuously.
        assertThat(lines(statementOutput))
                .as("%s: statement pipeline must produce the shape it is named for", shape.name())
                .isNotEmpty()
                .anySatisfy(line -> assertThat(line).contains(shape.mustContain()));
        assertThat(new String(statementOutput, StandardCharsets.UTF_8).contains("_:"))
                .as("%s: blank nodes present exactly when the shape declares them", shape.name())
                .isEqualTo(shape.blankNodes());

        assertThat(maskedSortedLines(byteOutput))
                .as("%s: byte pipeline must emit the same lines as the statement pipeline", shape.name())
                .isEqualTo(maskedSortedLines(statementOutput));

        assertThat(isomorphic(parseNQuads(byteOutput), parseNQuads(statementOutput)))
                .as("%s: byte pipeline output must be isomorphic to statement pipeline output", shape.name())
                .isTrue();
    }

    /**
     * Raw byte identity between line mode and chunk mode, unsorted and unmasked — the one assertion
     * here that is sensitive to <em>emission order</em>.
     *
     * <p>The comparison above sorts, so it inherits Task 10.5's documented blind spot rather than
     * closing it: a regression that reorders the byte path's appends into the encoder's shared chunk
     * buffer is invisible to it, and invisible in principle to any byte-vs-statement comparison,
     * because the statement arm merges and has no defined order to compare against. Driving one
     * mapping through both encoder modes does have a defined order, and the two must agree byte for
     * byte — which is exactly the guard the lazy {@code streamTypeStatementChunks} /
     * {@code Flux.fromStream(supplier)} construction exists to satisfy.
     *
     * <p>Restricted to shapes with a single subject map and a single predicate-object map:
     * {@code predicateObjectMappers} and {@code subjectMappers} are built from identity-hashed
     * {@code Set}s, so two mapper instances over a wider mapping order their sources differently and
     * the difference is a test artefact rather than a defect. Same confound, same remedy, as Task
     * 10.5's own byte-identity case.
     */
    @ParameterizedTest(name = "{0}")
    @MethodSource("singleSourceShapes")
    void mappingShape_chunkModeBytesAreIdenticalToLineModeBytes(Shape shape) throws IOException {
        var mapping = loadMapping(shape);

        var lineMode = collectBytes(mapping, 0);
        var chunked = collectBytes(mapping, 64 * 1024);

        assertThat(lines(lineMode))
                .as("%s: line mode must produce the shape it is named for", shape.name())
                .isNotEmpty()
                .anySatisfy(line -> assertThat(line).contains(shape.mustContain()));

        if (shape.blankNodes()) {
            // The two arms are two RdfRmlMapper instances, and blank-node labels come from a counter
            // that keeps incrementing across them, so the same structure legitimately gets different
            // labels. Masking the labels and comparing the line list IN ORDER (never sorted) keeps
            // the property this test exists for. Residual blind spot, accepted: a reordering that
            // only permutes lines differing solely in blank-node label.
            assertThat(maskedLines(chunked))
                    .as("%s: chunked byte output must emit the same lines in the same order", shape.name())
                    .isEqualTo(maskedLines(lineMode));
        } else {
            assertThat(chunked)
                    .as("%s: chunked byte output must be byte-identical to line mode, in order", shape.name())
                    .isEqualTo(lineMode);
        }
    }

    /** The shapes with exactly one subject map and one POM — see the order-sensitive test above. */
    static Stream<Shape> singleSourceShapes() {
        var wide = Set.of("no graphs", "two subject maps");
        return shapes().filter(shape -> !wide.contains(shape.name()));
    }

    private Set<TriplesMap> loadMapping(Shape shape) throws IOException {
        var path = tempDir.resolve("mapping.rml.ttl");
        Files.writeString(path, PREFIXES + shape.mapping().formatted(LOGICAL_SOURCE), StandardCharsets.UTF_8);
        return RmlMappingLoader.build().load(RDFFormat.TURTLE, path);
    }

    private byte[] collectBytes(Set<TriplesMap> mapping) {
        var out = new ByteArrayOutputStream();
        mapper(mapping).mapToNQuadsBytes().toStream().forEach(bytes -> writeTo(out, bytes));
        return out.toByteArray();
    }

    private byte[] collectBytes(Set<TriplesMap> mapping, int chunkSizeBytes) {
        var out = new ByteArrayOutputStream();
        RdfRmlMapper.builder()
                .triplesMaps(mapping)
                .fileResolver(tempDir)
                .allowMultipleSubjectMaps(true)
                .byteChunkSize(chunkSizeBytes)
                .build()
                .mapToNQuadsBytes()
                .toStream()
                .forEach(bytes -> writeTo(out, bytes));
        return out.toByteArray();
    }

    private byte[] collectStatements(Set<TriplesMap> mapping) {
        var out = new ByteArrayOutputStream();
        FastNQuadsSerializer.withDefaults().serialize(mapper(mapping).map(), out);
        return out.toByteArray();
    }

    private RdfRmlMapper mapper(Set<TriplesMap> mapping) {
        return RdfRmlMapper.builder()
                .triplesMaps(mapping)
                .fileResolver(tempDir)
                .allowMultipleSubjectMaps(true)
                .build();
    }

    private static List<String> lines(byte[] output) {
        return new String(output, StandardCharsets.UTF_8).lines().toList();
    }

    /** Lines with blank-node labels masked, in emission order — order-sensitive, unlike below. */
    private static List<String> maskedLines(byte[] output) {
        return lines(output).stream()
                .map(line -> BLANK_NODE_LABEL.matcher(line).replaceAll("_:B"))
                .toList();
    }

    private static List<String> maskedSortedLines(byte[] output) {
        return lines(output).stream()
                .map(line -> BLANK_NODE_LABEL.matcher(line).replaceAll("_:B"))
                .sorted()
                .toList();
    }

    private static Model parseNQuads(byte[] output) throws IOException {
        return Rio.parse(new ByteArrayInputStream(output), RDFFormat.NQUADS);
    }

    private static void writeTo(ByteArrayOutputStream out, byte[] bytes) {
        try {
            out.write(bytes);
        } catch (IOException exception) {
            throw new UncheckedIOException(exception);
        }
    }

    /**
     * One mapping shape in the corpus.
     *
     * @param name the shape's display name
     * @param mapping the mapping body, with a single {@code %s} placeholder for the logical source
     * @param blankNodes whether the shape's output contains blank nodes
     * @param mustContain a line fragment that pins the structure the shape is named for, so an
     *     equality assertion between two silently-degenerate outputs cannot pass
     */
    record Shape(String name, String mapping, boolean blankNodes, String mustContain) {
        @Override
        public String toString() {
            return name;
        }
    }
}
