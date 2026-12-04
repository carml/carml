package io.carml.logicalview.duckdb;

import static org.assertj.core.api.Assertions.assertThat;

import io.carml.engine.DedupMode;
import io.carml.engine.MappingExecutionObserver;
import io.carml.engine.MappingExecutionResult;
import io.carml.engine.ResolvedMapping;
import io.carml.engine.rdf.RdfRmlMapper;
import io.carml.logicalview.JoinExecutorFactory;
import io.carml.logicalview.ViewIteration;
import io.carml.logicalview.directserialization.DirectSerializationOutcome;
import io.carml.logicalview.directserialization.GuardKind;
import io.carml.logicalview.directserialization.Ineligibility;
import io.carml.logicalview.directserialization.IneligibilityReason;
import io.carml.logicalview.directserialization.OutputFormat;
import io.carml.model.LogicalTarget;
import io.carml.model.TriplesMap;
import io.carml.util.RmlMappingLoader;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.eclipse.rdf4j.model.Model;
import org.eclipse.rdf4j.model.Statement;
import org.eclipse.rdf4j.model.util.Models;
import org.eclipse.rdf4j.rio.RDFFormat;
import org.eclipse.rdf4j.rio.Rio;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/**
 * The gate for the whole run rather than one mapping: several TriplesMaps written by a single query
 * must produce what the byte pipeline produces for the same mapping.
 *
 * <p>Both arms go through {@link RdfRmlMapper}, so what is under test is the integration — the
 * capability lookup, the plan set, the combined query — and not the per-plan SQL that
 * {@link DirectSerializationEquivalenceTest} already pins.
 *
 * <p>Isomorphism alone would not be a gate. It compares sets, so it is blind to a duplicated line and
 * to a statement whose absence leaves the set equal; every comparison here therefore also counts
 * lines, and the fixtures include an absent graph value, whose statement belongs in the default graph
 * rather than nowhere.
 */
class DirectSerializationCombinedRunTest {

    @TempDir
    Path tempDir;

    private static final String TWO_MAPPINGS = """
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
                rml:predicate ex:age ;
                rml:objectMap [ rml:reference "age" ; rml:datatype xsd:integer ] ] .

            ex:OrderMapping a rml:TriplesMap ;
              rml:logicalSource [
                rml:source [ a rml:RelativePathSource ; rml:root rml:MappingDirectory ; rml:path "orders.csv" ] ;
                rml:referenceFormulation rml:CSV ] ;
              rml:subjectMap [ rml:template "http://example.org/order/{oid}" ; rml:class ex:Order ] ;
              rml:predicateObjectMap [
                rml:predicate ex:buyer ;
                rml:objectMap [ rml:template "http://example.org/person/{id}" ; rml:termType rml:IRI ] ] ;
              rml:predicateObjectMap [
                rml:predicate ex:label ;
                rml:objectMap [ rml:reference "label" ; rml:language "en" ] ] .
            """;

    /**
     * Two mappings graphing their statements, one of them by a field that a row leaves empty. RML
     * yields no graph term for that row, which puts the statement in the default graph — not nowhere.
     */
    private static final String TWO_MAPPINGS_WITH_GRAPHS = """
            @prefix rml: <http://w3id.org/rml/> .
            @prefix ex: <http://example.org/> .

            ex:PersonMapping a rml:TriplesMap ;
              rml:logicalSource [
                rml:source [ a rml:RelativePathSource ; rml:root rml:MappingDirectory ; rml:path "people.csv" ;
                  rml:null "" ] ;
                rml:referenceFormulation rml:CSV ] ;
              rml:subjectMap [
                rml:template "http://example.org/person/{id}" ;
                rml:class ex:Person ;
                rml:graphMap [ rml:template "http://example.org/graph/{tenant}" ] ] ;
              rml:predicateObjectMap [
                rml:predicate ex:name ;
                rml:objectMap [ rml:reference "name" ] ] .

            ex:OrderMapping a rml:TriplesMap ;
              rml:logicalSource [
                rml:source [ a rml:RelativePathSource ; rml:root rml:MappingDirectory ; rml:path "orders.csv" ] ;
                rml:referenceFormulation rml:CSV ] ;
              rml:subjectMap [ rml:template "http://example.org/order/{oid}" ] ;
              rml:predicateObjectMap [
                rml:predicate ex:buyer ;
                rml:objectMap [ rml:template "http://example.org/person/{id}" ; rml:termType rml:IRI ] ;
                rml:graphMap [ rml:constant ex:orders ] ] .
            """;

    /**
     * A view decomposition: a composite primary key over {@code (oid, cid)} plus a foreign key on
     * {@code cid} into the joined customer view. The constant-only POM is determined by {@code cid}
     * alone while the one reading {@code total} needs the whole key, so one TriplesMap resolves to two
     * evaluation groups — which is what makes the observer's aggregation observable.
     *
     * <p>No term map reads the joined field. A field arriving through a join carries a type companion,
     * which the oracle reads as "may have a natural datatype" and refuses; the join is here for the
     * foreign key that splits the POMs, not for its data. Run under {@code DedupMode.NONE} for the
     * same kind of reason: a joined view under {@code AUTO} escalates to exact deduplication, which
     * drops iterations by key tuple and so is not expressible as a query.
     */
    private static final String DECOMPOSED_MAPPING = """
            @prefix rml: <http://w3id.org/rml/> .
            @prefix ex: <http://example.org/> .

            ex:customerSource a rml:LogicalSource ;
              rml:source [ a rml:RelativePathSource ; rml:root rml:MappingDirectory ; rml:path "customers.csv" ] ;
              rml:referenceFormulation rml:CSV .

            ex:customerView a rml:LogicalView ;
              rml:viewOn ex:customerSource ;
              rml:field [ a rml:ExpressionField ; rml:fieldName "cid" ; rml:reference "cid" ] ;
              rml:field [ a rml:ExpressionField ; rml:fieldName "cust_name" ; rml:reference "cust_name" ] .

            ex:orderSource a rml:LogicalSource ;
              rml:source [ a rml:RelativePathSource ; rml:root rml:MappingDirectory ; rml:path "orders2.csv" ] ;
              rml:referenceFormulation rml:CSV .

            ex:orderView a rml:LogicalView ;
              rml:viewOn ex:orderSource ;
              rml:field [ a rml:ExpressionField ; rml:fieldName "oid" ; rml:reference "oid" ] ;
              rml:field [ a rml:ExpressionField ; rml:fieldName "cid" ; rml:reference "cid" ] ;
              rml:field [ a rml:ExpressionField ; rml:fieldName "total" ; rml:reference "total" ] ;
              rml:leftJoin [
                rml:parentLogicalView ex:customerView ;
                rml:joinCondition [ rml:parent "cid" ; rml:child "cid" ] ;
                rml:field [ a rml:ExpressionField ; rml:fieldName "cust_name" ; rml:reference "cust_name" ] ] ;
              rml:structuralAnnotation [
                a rml:PrimaryKeyAnnotation ;
                rml:onFields
                  [ a rml:Field ; rml:fieldName "oid" ] ,
                  [ a rml:Field ; rml:fieldName "cid" ] ] ;
              rml:structuralAnnotation [
                a rml:ForeignKeyAnnotation ;
                rml:onFields [ a rml:Field ; rml:fieldName "cid" ] ;
                rml:targetView ex:customerView ;
                rml:targetFields [ a rml:Field ; rml:fieldName "cid" ] ] .

            ex:OrderMapping a rml:TriplesMap ;
              rml:logicalSource ex:orderView ;
              rml:subjectMap [ rml:template "http://example.org/order/{oid}" ; rml:class ex:Order ] ;
              rml:predicateObjectMap [
                rml:predicate ex:kind ;
                rml:objectMap [ rml:constant ex:PurchaseOrder ] ] ;
              rml:predicateObjectMap [
                rml:predicate ex:total ;
                rml:objectMap [ rml:reference "total" ] ] .
            """;

    /** A function-valued object map, which the planner refuses because SQL cannot run it. */
    private static final String FUNCTION_MAPPING = """
            @prefix rml: <http://w3id.org/rml/> .
            @prefix fnml: <http://semweb.mmlab.be/ns/fnml#> .
            @prefix fno: <https://w3id.org/function/ontology#> .
            @prefix grel: <http://users.ugent.be/~bjdmeest/function/grel.ttl#> .
            @prefix ex: <http://example.org/> .

            ex:PersonMapping a rml:TriplesMap ;
              rml:logicalSource [
                rml:source [ a rml:RelativePathSource ; rml:root rml:MappingDirectory ; rml:path "people.csv" ] ;
                rml:referenceFormulation rml:CSV ] ;
              rml:subjectMap [ rml:template "http://example.org/person/{id}" ] ;
              rml:predicateObjectMap [
                rml:predicate ex:name ;
                rml:objectMap [ fnml:functionValue [
                  rml:predicateObjectMap [ rml:predicate fno:executes ; rml:objectMap [ rml:constant grel:toUpperCase ] ] ;
                  rml:predicateObjectMap [ rml:predicate grel:valueParameter ; rml:objectMap [ rml:reference "name" ] ] ] ] ] .
            """;

    /**
     * A term map reading RML-LV's {@code #}, the row's position in the source. No planner rule names
     * it. It is refused only because the compiled view projects that value as {@code __idx}, and no
     * column answers to {@code #}. Rename the column and the refusal goes with it, which is why this
     * is asserted rather than assumed.
     */
    private static final String ROW_INDEX_MAPPING = """
            @prefix rml: <http://w3id.org/rml/> .
            @prefix ex: <http://example.org/> .

            ex:PersonSource a rml:LogicalSource ;
              rml:source [ a rml:RelativePathSource ; rml:root rml:MappingDirectory ; rml:path "people.csv" ] ;
              rml:referenceFormulation rml:CSV .

            ex:PersonView a rml:LogicalView ;
              rml:viewOn ex:PersonSource ;
              rml:field [ a rml:ExpressionField ; rml:fieldName "id" ; rml:reference "id" ] .

            ex:PersonMapping a rml:TriplesMap ;
              rml:logicalSource ex:PersonView ;
              rml:subjectMap [ rml:template "http://example.org/person/{id}" ] ;
              rml:predicateObjectMap [
                rml:predicate ex:rowIndex ;
                rml:objectMap [ rml:reference "#" ] ] .
            """;

    /**
     * A field whose column carries its own type, which no mapping shape reveals: the refusal can only
     * be reached once the compiled view has been described against the database.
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
              rml:field [ rml:fieldName "id" ; rml:reference "$.id" ] .

            ex:PersonMapping a rml:TriplesMap ;
              rml:logicalSource ex:PersonView ;
              rml:subjectMap [ rml:template "http://example.org/person/{id}" ] ;
              rml:predicateObjectMap [
                rml:predicate ex:kind ;
                rml:objectMap [ rml:constant "a person" ] ] .
            """;

    /**
     * The same shape {@link #TWO_MAPPINGS} maps cleanly, with one id the IRI-safe encoder would have to
     * rewrite. The mapping is unchanged, so only the data can be what refuses the run.
     */
    private void writeGuardViolatingSources() throws IOException {
        writeSources();
        Files.writeString(tempDir.resolve("people.csv"), """
                id,name,age,tenant
                1,Alice,42,acme
                has space,Bob,7,globex
                3,Carol,13,globex
                """, StandardCharsets.UTF_8);
    }

    private void writeSources() throws IOException {
        Files.writeString(tempDir.resolve("people.csv"), """
                id,name,age,tenant
                1,Alice,42,acme
                2,Bob,7,
                3,Carol,13,globex
                """, StandardCharsets.UTF_8);
        Files.writeString(tempDir.resolve("orders.csv"), """
                oid,id,label
                a,1,first
                b,3,second
                """, StandardCharsets.UTF_8);
        Files.writeString(tempDir.resolve("customers.csv"), """
                cid,cust_name
                c1,Acme
                c2,Globex
                """, StandardCharsets.UTF_8);
        Files.writeString(tempDir.resolve("orders2.csv"), """
                oid,cid,total
                o1,c1,10
                o2,c2,20
                """, StandardCharsets.UTF_8);
    }

    @Nested
    class Equivalence {

        @ParameterizedTest
        @EnumSource(
                value = OutputFormat.class,
                names = {"NTRIPLES", "NQUADS"})
        @DisplayName("two mappings written by one query are the RDF the byte pipeline produces")
        void tryMapDirectToFile_matchesTheBytePipeline_forTwoMappings(OutputFormat format) throws Exception {
            assertEquivalent(TWO_MAPPINGS, format);
        }

        @Test
        @DisplayName("a graph a row leaves absent puts its statement in the default graph, as in Java")
        void tryMapDirectToFile_matchesTheBytePipeline_withGraphsAndAnAbsentGraphValue() throws Exception {
            var output = assertEquivalent(TWO_MAPPINGS_WITH_GRAPHS, OutputFormat.NQUADS);

            var contexts = parse(output, RDFFormat.NQUADS).contexts();
            assertThat(contexts)
                    .as("the row whose graph field is empty must land in the default graph, which "
                            + "contexts() reports as null")
                    .contains((org.eclipse.rdf4j.model.Resource) null);
        }

        @Test
        @DisplayName("many mappings at once still agree, so the wide union is not a special case")
        void tryMapDirectToFile_matchesTheBytePipeline_forManyMappings() throws Exception {
            assertEquivalent(wideMapping(12), OutputFormat.NTRIPLES);
        }
    }

    @Nested
    class Fallbacks {

        @Test
        @DisplayName("a mapping the planner refuses leaves the output file untouched")
        void tryMapDirectToFile_isIneligible_andWritesNothing_forAFunctionValuedTermMap() throws Exception {
            writeSources();
            var outputPath = tempDir.resolve("ineligible.nt");

            var outcome = withMapper(
                    load(FUNCTION_MAPPING),
                    DedupMode.AUTO,
                    null,
                    mapper -> mapper.tryMapDirectToFile(outputPath, OutputFormat.NTRIPLES));

            assertThat(outcome).isInstanceOf(DirectSerializationOutcome.Ineligible.class);
            assertThat(((DirectSerializationOutcome.Ineligible) outcome).ineligibilities())
                    .isNotEmpty();
            assertThat(outputPath).doesNotExist();
        }

        @Test
        @DisplayName("a mapping refused on shape never asks the database about the view")
        void tryMapDirectToFile_refusedOnShape_describesNothing() throws Exception {
            writeSources();
            var recorder = new SqlRecorder();

            var outcome = withRecordingMapper(
                    recorder,
                    load(FUNCTION_MAPPING),
                    mapper -> mapper.tryMapDirectToFile(tempDir.resolve("shape.nt"), OutputFormat.NTRIPLES));

            assertThat(outcome).isInstanceOf(DirectSerializationOutcome.Ineligible.class);
            assertThat(recorder.executed())
                    .as("the verdict needs no schema, so DESCRIBE — which binds the source — must not run")
                    .noneMatch(sql -> sql.startsWith("DESCRIBE"));
        }

        @Test
        @DisplayName("an eligible mapping's schema is read once, not once per reader")
        void tryMapDirectToFile_describesEachViewOnce() throws Exception {
            writeSources();
            var recorder = new SqlRecorder();

            var outcome = withRecordingMapper(
                    recorder,
                    load(TWO_MAPPINGS),
                    mapper -> mapper.tryMapDirectToFile(tempDir.resolve("once.nt"), OutputFormat.NTRIPLES));

            assertThat(outcome).isInstanceOf(DirectSerializationOutcome.Written.class);
            assertThat(recorder.executed().stream()
                            .filter(sql -> sql.startsWith("DESCRIBE"))
                            .toList())
                    .as("one per view — the planner and the executor's re-check share it, rather than two each")
                    .hasSize(2);
        }

        @Test
        @DisplayName("global deduplication refuses the set, since no single query can carry it")
        void tryMapDirectToFile_isIneligible_underFullDedup() throws Exception {
            writeSources();
            var outputPath = tempDir.resolve("full-dedup.nt");

            var outcome = withMapper(
                    load(TWO_MAPPINGS),
                    DedupMode.FULL,
                    null,
                    mapper -> mapper.tryMapDirectToFile(outputPath, OutputFormat.NTRIPLES));

            assertThat(outcome).isInstanceOf(DirectSerializationOutcome.Ineligible.class);
            assertThat(((DirectSerializationOutcome.Ineligible) outcome).ineligibilities())
                    .extracting(Ineligibility::reason)
                    .contains(IneligibilityReason.GLOBAL_DEDUP_REQUIRED);
            assertThat(outputPath).doesNotExist();
        }

        @Test
        @DisplayName("a fallback leaves an output file that was already there exactly as it was")
        void tryMapDirectToFile_leavesAnExistingOutputFileUntouched_whenItFallsBack() throws Exception {
            writeSources();
            var outputPath = tempDir.resolve("pre-existing.nt");
            var sentinel = "<http://example.org/s> <http://example.org/p> \"from an earlier run\" .\n";
            Files.writeString(outputPath, sentinel, StandardCharsets.UTF_8);

            // A re-run is the case that matters: "untouched unless Written" is a promise about a path
            // that may well already hold the previous run's output.
            var outcome = withMapper(
                    load(FUNCTION_MAPPING),
                    DedupMode.AUTO,
                    null,
                    mapper -> mapper.tryMapDirectToFile(outputPath, OutputFormat.NTRIPLES));

            assertThat(outcome).isNotInstanceOf(DirectSerializationOutcome.Written.class);
            assertThat(Files.readString(outputPath, StandardCharsets.UTF_8)).isEqualTo(sentinel);
        }

        @Test
        @DisplayName("data that fails a guard refuses after the guard query has run, writing nothing")
        void tryMapDirectToFile_isGuardViolated_andLeavesAPreExistingFileUntouched() throws Exception {
            writeGuardViolatingSources();
            var triplesMaps = load(TWO_MAPPINGS);

            var outcome = assertFallsBackWithoutDisturbingTheRun(triplesMaps, tempDir.resolve("guarded.nt"));

            assertThat(outcome).isInstanceOf(DirectSerializationOutcome.GuardViolated.class);
            var guardViolated = (DirectSerializationOutcome.GuardViolated) outcome;
            assertThat(guardViolated.guard().kind()).isEqualTo(GuardKind.IRI_SAFE_ASCII);
            assertThat(guardViolated.guard().fieldName()).isEqualTo("id");
            assertThat(guardViolated.offendingRowCount()).isEqualTo(1L);

            // The same mapping over clean data is written, so it is the data that refused the run and
            // not a shape the planner would have rejected either way.
            writeSources();
            var written = withMapper(
                    triplesMaps,
                    DedupMode.AUTO,
                    null,
                    mapper -> mapper.tryMapDirectToFile(tempDir.resolve("clean.nt"), OutputFormat.NTRIPLES));
            assertThat(written).isInstanceOf(DirectSerializationOutcome.Written.class);
        }

        @Test
        @DisplayName("a field whose column carries its own type refuses only once the view is described")
        void tryMapDirectToFile_isIneligible_forATypedColumn_andLeavesAPreExistingFileUntouched() throws Exception {
            writeSources();
            Files.writeString(
                    tempDir.resolve("people.json"), "{\"people\":[{\"id\":1.5},{\"id\":2.5}]}", StandardCharsets.UTF_8);
            var triplesMaps = load(TYPED_JSON_MAPPING);

            var outcome = assertFallsBackWithoutDisturbingTheRun(triplesMaps, tempDir.resolve("typed.nt"));

            // The oracle reads the compiled view's schema, so this reason exists only after a DESCRIBE
            // has run — unlike the shape reasons, which are decided before the database is touched.
            assertThat(outcome).isInstanceOf(DirectSerializationOutcome.Ineligible.class);
            assertThat(((DirectSerializationOutcome.Ineligible) outcome).ineligibilities())
                    .extracting(Ineligibility::reason)
                    .contains(IneligibilityReason.UNKNOWN_FIELD_TYPE);
        }

        @Test
        @DisplayName("a term map reading the row index is refused, so no COPY can emit a reordered one")
        void tryMapDirectToFile_isIneligible_forARowIndexReference() throws Exception {
            writeSources();
            var triplesMaps = load(ROW_INDEX_MAPPING);

            var outcome = assertFallsBackWithoutDisturbingTheRun(triplesMaps, tempDir.resolve("rowindex.nt"));

            assertThat(outcome).isInstanceOf(DirectSerializationOutcome.Ineligible.class);
            assertThat(((DirectSerializationOutcome.Ineligible) outcome).ineligibilities())
                    .extracting(Ineligibility::reason)
                    .contains(IneligibilityReason.UNKNOWN_FIELD_TYPE);
        }

        @Test
        @DisplayName("without an in-process database there is nothing to ask, so the run is unavailable")
        void tryMapDirectToFile_isUnavailable_whenNoEvaluatorOffersTheCapability() throws Exception {
            writeSources();
            var outputPath = tempDir.resolve("reactive.nt");

            var mapper = RdfRmlMapper.builder()
                    .triplesMaps(load(TWO_MAPPINGS))
                    .fileResolver(tempDir)
                    .joinExecutorFactory(JoinExecutorFactory.inMemory())
                    .build();

            var outcome = mapper.tryMapDirectToFile(outputPath, OutputFormat.NTRIPLES);

            assertThat(outcome).isInstanceOf(DirectSerializationOutcome.Unavailable.class);
            assertThat(outputPath).doesNotExist();
        }
    }

    @Nested
    class Observers {

        @Test
        @DisplayName("each mapping is reported once, with counts the combined query cannot attribute")
        void tryMapDirectToFile_firesTheRunLevelCallbacksOnly() throws Exception {
            writeSources();
            var recorder = new RecordingObserver();
            var outputPath = tempDir.resolve("observed.nt");

            var outcome = withMapper(
                    load(TWO_MAPPINGS),
                    DedupMode.AUTO,
                    recorder,
                    mapper -> mapper.tryMapDirectToFile(outputPath, OutputFormat.NTRIPLES));

            assertThat(outcome).isInstanceOf(DirectSerializationOutcome.Written.class);
            assertThat(recorder.started).hasSize(2);
            assertThat(recorder.completed).hasSize(2);
            assertThat(recorder.completed)
                    .as("one query produces one count, which belongs to no single mapping")
                    .allSatisfy(result -> {
                        assertThat(result.statementsGenerated()).isEqualTo(MappingExecutionResult.UNKNOWN_COUNT);
                        assertThat(result.iterationsProcessed()).isEqualTo(MappingExecutionResult.UNKNOWN_COUNT);
                    });
            assertThat(recorder.statements)
                    .as("no statement is ever built, so none can be observed")
                    .hasValue(0);
        }

        @Test
        @DisplayName("a decomposed TriplesMap is reported once, not once per evaluation group")
        void tryMapDirectToFile_reportsEachOriginalTriplesMapOnce_whenDecomposed() throws Exception {
            writeSources();
            var recorder = new RecordingObserver();
            var outputPath = tempDir.resolve("decomposed.nt");
            var triplesMaps = load(DECOMPOSED_MAPPING);

            var groupCount = new AtomicInteger();
            var outcome = withMapper(triplesMaps, DedupMode.NONE, recorder, mapper -> {
                groupCount.set(mapper.getResolvedMappings().size());
                return mapper.tryMapDirectToFile(outputPath, OutputFormat.NTRIPLES);
            });

            assertThat(groupCount)
                    .as("the fixture must actually decompose, or this test asserts nothing about aggregation")
                    .hasValueGreaterThan(1);
            assertThat(outcome).isInstanceOf(DirectSerializationOutcome.Written.class);

            assertThat(recorder.started)
                    .as("one start per original TriplesMap, however many groups it was split into")
                    .hasSize(1);
            assertThat(recorder.completed).hasSize(1);
            assertThat(recorder.completed)
                    .as("an aggregate of unknown parts is unknown, not their sum")
                    .allSatisfy(result -> {
                        assertThat(result.statementsGenerated()).isEqualTo(MappingExecutionResult.UNKNOWN_COUNT);
                        assertThat(result.iterationsProcessed()).isEqualTo(MappingExecutionResult.UNKNOWN_COUNT);
                    });
        }

        @Test
        @DisplayName("a decomposed TriplesMap produces the RDF the byte pipeline produces")
        void tryMapDirectToFile_matchesTheBytePipeline_whenDecomposed() throws Exception {
            assertEquivalent(DECOMPOSED_MAPPING, OutputFormat.NTRIPLES, DedupMode.NONE);
        }

        @Test
        @DisplayName("a run that falls back reports nothing, leaving the pipeline's own callbacks alone")
        void tryMapDirectToFile_firesNothing_whenItFallsBack() throws Exception {
            writeSources();
            var recorder = new RecordingObserver();

            withMapper(
                    load(FUNCTION_MAPPING),
                    DedupMode.AUTO,
                    recorder,
                    mapper -> mapper.tryMapDirectToFile(tempDir.resolve("unobserved.nt"), OutputFormat.NTRIPLES));

            assertThat(recorder.started).isEmpty();
            assertThat(recorder.completed).isEmpty();
        }
    }

    // --- Arms ---

    private static final String SENTINEL = "<http://example.org/s> <http://example.org/p> \"from an earlier run\" .\n";

    /**
     * Puts a file at the output path first, then asserts the attempt refused, left that file
     * byte-identical, and did not change what the run produces: the byte-pipeline run following the
     * failed attempt on the same mapper must yield what a run that never attempted the direct path
     * yields. A re-run is the case that matters — for an outcome decided after SQL has run, the
     * untouched file is also the assertion that the run stopped before the {@code COPY}.
     */
    private DirectSerializationOutcome assertFallsBackWithoutDisturbingTheRun(
            Set<TriplesMap> triplesMaps, Path outputPath) throws Exception {
        var neverAttempted = runBytePipeline(triplesMaps, OutputFormat.NTRIPLES, DedupMode.AUTO);

        Files.writeString(outputPath, SENTINEL, StandardCharsets.UTF_8);
        var afterFallback = withMapper(triplesMaps, DedupMode.AUTO, null, mapper -> {
            var attempted = mapper.tryMapDirectToFile(outputPath, OutputFormat.NTRIPLES);
            var bytes = new ByteArrayOutputStream();
            mapper.mapToNTriplesBytes().toStream().forEach(bytes::writeBytes);
            return new FallbackRun(attempted, bytes.toString(StandardCharsets.UTF_8));
        });

        assertThat(afterFallback.outcome()).isNotInstanceOf(DirectSerializationOutcome.Written.class);
        assertThat(Files.readString(outputPath, StandardCharsets.UTF_8))
                .as("a refusal must leave a file that was already there exactly as it was")
                .isEqualTo(SENTINEL);

        var expected = parse(neverAttempted, RDFFormat.NTRIPLES);
        var produced = parse(afterFallback.output(), RDFFormat.NTRIPLES);
        assertThat(Models.isomorphic(expected, produced))
                .withFailMessage(
                        "The failed attempt changed what the run produced.%nWithout: %s%nAfter: %s",
                        sorted(neverAttempted), sorted(afterFallback.output()))
                .isTrue();
        assertThat(produced).isNotEmpty().hasSameSizeAs(expected);
        assertThat(afterFallback.output().lines().count())
                .as("isomorphism is blind to a duplicated line, so the counts have to agree too")
                .isEqualTo(neverAttempted.lines().count());
        return afterFallback.outcome();
    }

    private record FallbackRun(DirectSerializationOutcome outcome, String output) {}

    /** Runs both paths and asserts they denote the same RDF, line for line. */
    private String assertEquivalent(String mappingTurtle, OutputFormat format) throws Exception {
        return assertEquivalent(mappingTurtle, format, DedupMode.AUTO);
    }

    private String assertEquivalent(String mappingTurtle, OutputFormat format, DedupMode dedupMode) throws Exception {
        writeSources();
        var triplesMaps = load(mappingTurtle);
        var outputPath = tempDir.resolve("direct." + (format == OutputFormat.NQUADS ? "nq" : "nt"));

        var fromJava = runBytePipeline(triplesMaps, format, dedupMode);
        var outcome = withMapper(triplesMaps, dedupMode, null, mapper -> mapper.tryMapDirectToFile(outputPath, format));

        assertThat(outcome)
                .as("the fixture must take the direct path, or the comparison below proves nothing")
                .isInstanceOf(DirectSerializationOutcome.Written.class);

        var direct = Files.readString(outputPath, StandardCharsets.UTF_8);
        var rioFormat = format == OutputFormat.NQUADS ? RDFFormat.NQUADS : RDFFormat.NTRIPLES;
        var javaModel = parse(fromJava, rioFormat);
        var directModel = parse(direct, rioFormat);

        assertThat(Models.isomorphic(javaModel, directModel))
                .withFailMessage("The paths disagree.%nJava  : %s%nDuckDB: %s", sorted(fromJava), sorted(direct))
                .isTrue();
        assertThat(directModel).isNotEmpty().hasSameSizeAs(javaModel);
        assertThat(direct.lines().count())
                .as("isomorphism is blind to a duplicated line, so the counts have to agree too")
                .isEqualTo(fromJava.lines().count());
        assertThat(((DirectSerializationOutcome.Written) outcome).statementCount())
                .as("the reported count must agree with the file")
                .isEqualTo(direct.lines().count());
        return direct;
    }

    private String runBytePipeline(Set<TriplesMap> triplesMaps, OutputFormat format, DedupMode dedupMode)
            throws SQLException {
        try (var factory =
                new DuckDbLogicalViewEvaluatorFactory(DriverManager.getConnection("jdbc:duckdb:"), tempDir)) {
            var mapper = RdfRmlMapper.builder()
                    .triplesMaps(triplesMaps)
                    .fileResolver(tempDir)
                    .dedupMode(dedupMode)
                    .logicalViewEvaluatorFactory(factory)
                    .build();

            var bytes = format == OutputFormat.NQUADS ? mapper.mapToNQuadsBytes() : mapper.mapToNTriplesBytes();
            var out = new ByteArrayOutputStream();
            bytes.toStream().forEach(out::writeBytes);
            return out.toString(StandardCharsets.UTF_8);
        }
    }

    /** As {@link #withMapper}, over a connection that records the SQL it is asked to run. */
    private <T> T withRecordingMapper(
            SqlRecorder recorder, Set<TriplesMap> triplesMaps, java.util.function.Function<RdfRmlMapper, T> action)
            throws SQLException {
        try (var factory = new DuckDbLogicalViewEvaluatorFactory(
                recorder.wrap(DriverManager.getConnection("jdbc:duckdb:")), tempDir)) {
            return action.apply(RdfRmlMapper.builder()
                    .triplesMaps(triplesMaps)
                    .fileResolver(tempDir)
                    .dedupMode(DedupMode.AUTO)
                    .logicalViewEvaluatorFactory(factory)
                    .build());
        }
    }

    /**
     * Builds a mapper over a DuckDB factory and hands it to {@code action}, closing the factory after
     * — which is also what drops its connection, so nothing may outlive the call.
     */
    private <T> T withMapper(
            Set<TriplesMap> triplesMaps,
            DedupMode dedupMode,
            MappingExecutionObserver observer,
            java.util.function.Function<RdfRmlMapper, T> action)
            throws SQLException {
        try (var factory =
                new DuckDbLogicalViewEvaluatorFactory(DriverManager.getConnection("jdbc:duckdb:"), tempDir)) {
            var builder = RdfRmlMapper.builder()
                    .triplesMaps(triplesMaps)
                    .fileResolver(tempDir)
                    .dedupMode(dedupMode)
                    .logicalViewEvaluatorFactory(factory);
            if (observer != null) {
                builder.observer(observer);
            }
            return action.apply(builder.build());
        }
    }

    // --- Helpers ---

    private Set<TriplesMap> load(String mappingTurtle) {
        return RmlMappingLoader.build()
                .load(RDFFormat.TURTLE, new ByteArrayInputStream(mappingTurtle.getBytes(StandardCharsets.UTF_8)));
    }

    private static Model parse(String output, RDFFormat rdfFormat) throws IOException {
        try (var in = new ByteArrayInputStream(output.getBytes(StandardCharsets.UTF_8))) {
            return Rio.parse(in, rdfFormat);
        }
    }

    private static List<String> sorted(String output) {
        return output.lines().sorted().toList();
    }

    /** A mapping of {@code count} TriplesMaps over one source, so the union is wide rather than deep. */
    private static String wideMapping(int count) {
        var maps = IntStream.range(0, count)
                .mapToObj(index -> """
                        ex:Mapping%d a rml:TriplesMap ;
                          rml:logicalSource [
                            rml:source [ a rml:RelativePathSource ; rml:root rml:MappingDirectory ; rml:path "people.csv" ] ;
                            rml:referenceFormulation rml:CSV ] ;
                          rml:subjectMap [ rml:template "http://example.org/m%d/{id}" ; rml:class ex:Kind%d ] ;
                          rml:predicateObjectMap [
                            rml:predicate ex:name%d ;
                            rml:objectMap [ rml:reference "name" ] ] ;
                          rml:predicateObjectMap [
                            rml:predicate ex:tenant%d ;
                            rml:objectMap [ rml:reference "tenant" ] ] .
                        """.formatted(index, index, index, index, index))
                .collect(Collectors.joining("\n"));

        return """
                @prefix rml: <http://w3id.org/rml/> .
                @prefix ex: <http://example.org/> .

                """ + maps;
    }

    /** Records what the observer was told, so the direct path's reporting can be asserted. */
    private static final class RecordingObserver implements MappingExecutionObserver {

        private final List<ResolvedMapping> started = new ArrayList<>();

        private final List<MappingExecutionResult> completed = new ArrayList<>();

        private final AtomicInteger statements = new AtomicInteger();

        private final AtomicLong iterations = new AtomicLong();

        @Override
        public void onMappingStart(ResolvedMapping mapping) {
            started.add(mapping);
        }

        @Override
        public void onMappingComplete(ResolvedMapping mapping, MappingExecutionResult result) {
            completed.add(result);
        }

        @Override
        public void onStatementGenerated(
                ResolvedMapping mapping, ViewIteration source, Statement statement, Set<LogicalTarget> targets) {
            statements.incrementAndGet();
        }

        @Override
        public void onViewIteration(ResolvedMapping mapping, ViewIteration iteration) {
            iterations.incrementAndGet();
        }
    }
}
