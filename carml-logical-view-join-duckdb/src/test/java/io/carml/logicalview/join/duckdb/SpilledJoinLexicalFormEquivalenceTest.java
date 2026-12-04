package io.carml.logicalview.join.duckdb;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.mock;

import io.carml.functions.FunctionRegistry;
import io.carml.logicalview.DefaultExpressionMapEvaluator;
import io.carml.logicalview.EvaluatedValues;
import io.carml.logicalview.InMemoryJoinExecutor;
import io.carml.logicalview.JoinExecutor;
import io.carml.logicalview.MatchedRow;
import io.carml.logicalview.ViewIteration;
import io.carml.model.ChildMap;
import io.carml.model.Join;
import io.carml.model.ParentMap;
import io.carml.util.CanonicalRdfLexicalForm;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import org.eclipse.rdf4j.model.IRI;
import org.eclipse.rdf4j.model.vocabulary.XSD;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import reactor.core.publisher.Flux;

/**
 * The guard the canonicalization drift needed: the same rows joined <em>through the spill path</em>
 * must produce the same RDF lexical forms as joined <em>in memory</em>.
 *
 * <p>Only the spilled path serializes rows, so only it can lose or garble a value — and it had, for
 * years, on every column type whose {@code toString()} is not its lexical form. Nothing compared the
 * two paths, so binary columns crossing a spilled join emitted a per-JVM identity hash and a
 * timestamp landing on a whole minute aborted the mapping outright, while the same mapping under the
 * threshold was fine.
 *
 * <p>What is compared is what the engine would emit: {@link CanonicalRdfLexicalForm#apply} over each
 * matched parent's value under that field's natural datatype, which is what a reference term map
 * resolves to. Comparing the raw values instead would not work and should not — the spilled path
 * hands back strings by design, and the point is that they mean the same thing.
 */
class SpilledJoinLexicalFormEquivalenceTest {

    private static final CanonicalRdfLexicalForm LEXICAL_FORM = CanonicalRdfLexicalForm.get();

    private static final int PARENT_COUNT = 8;

    private static Join joinCondition(String childRef, String parentRef) {
        var join = mock(Join.class);
        ChildMap childMap = mock(ChildMap.class);
        ParentMap parentMap = mock(ParentMap.class);
        lenient().when(childMap.getReference()).thenReturn(childRef);
        lenient().when(parentMap.getReference()).thenReturn(parentRef);
        lenient().when(join.getChildMap()).thenReturn(childMap);
        lenient().when(join.getParentMap()).thenReturn(parentMap);
        return join;
    }

    private static final Map<String, IRI> DATATYPES = Map.of(
            "blob", XSD.HEXBINARY,
            "blobBuffer", XSD.HEXBINARY,
            "blobSliced", XSD.HEXBINARY,
            "blobReadOnly", XSD.HEXBINARY,
            "wholeMinuteZoned", XSD.DATETIME,
            "wholeMinuteLocal", XSD.DATETIME,
            "withSeconds", XSD.DATETIME,
            "ratio", XSD.DOUBLE,
            "count", XSD.INTEGER);

    /**
     * One parent row carrying every value type the spill path has to survive. The values vary with
     * {@code index} so a codec that dropped a field, or reused another row's, would show up.
     */
    private static ViewIteration parent(int index) {
        var values = new LinkedHashMap<String, Object>();
        values.put("pid", Integer.toString(index));
        values.put("#", index);
        values.put("name", "parent_" + index);
        values.put("blob", new byte[] {(byte) 0xCA, (byte) (0xF0 + index), (byte) 0xBA, (byte) 0xBE});
        values.put("blobBuffer", ByteBuffer.wrap(new byte[] {(byte) 0x89, 0x50, 0x4E, (byte) index}));
        values.put("blobSliced", ByteBuffer.wrap(new byte[] {0x00, (byte) 0x89, (byte) index, 0x00}, 1, 2));
        values.put(
                "blobReadOnly", ByteBuffer.wrap(new byte[] {0x01, (byte) index}).asReadOnlyBuffer());
        values.put("wholeMinuteZoned", ZonedDateTime.of(2026, 4, 22, 12, index, 0, 0, ZoneId.of("Europe/Berlin")));
        values.put("wholeMinuteLocal", LocalDateTime.of(2026, 4, 22, 12, index));
        values.put("withSeconds", LocalDateTime.of(2026, 4, 22, 12, index, 22));
        values.put("untypedTimestamp", OffsetDateTime.of(2026, 4, 22, 12, index, 0, 0, ZoneOffset.UTC));
        values.put(
                "untypedInstant",
                Instant.parse("2026-04-22T12:00:0%d Z".formatted(index).replace(" ", "")));
        values.put("untypedDate", LocalDate.of(2026, 4, 1 + index));
        values.put("ratio", 3.14d + index);
        values.put("count", index);
        values.put("absent", null);
        return ViewIteration.of(index, values, Map.of(), DATATYPES);
    }

    private static EvaluatedValues child(int index) {
        return new EvaluatedValues(Map.of("cid", Integer.toString(index), "#", index), Map.of(), Map.of());
    }

    /**
     * Runs the join and reduces every matched parent to what the engine would emit for it: the
     * canonical lexical form of each field under that field's natural datatype. Both of the engine's
     * consumers resolve that same datatype — a reference term map through
     * {@code RdfTermGeneratorFactory.getReferenceGenerator}, template substitution through
     * {@code RdfExpressionMapEvaluation.resolveTemplateExpression} — so one model covers both.
     * {@code UntypedValueLexicalFormConsistencyTest} in {@code carml-engine} is what holds them to
     * that; before it, template substitution defaulted to {@code xsd:string} where a reference
     * defaulted to none, and no single wire string could have satisfied both.
     */
    private static List<Map<String, String>> lexicalForms(Function<Path, JoinExecutor> executorFactory, Path spillDir) {
        var conditions = List.of(joinCondition("cid", "pid"));
        var parents = Flux.range(0, PARENT_COUNT).map(SpilledJoinLexicalFormEquivalenceTest::parent);
        var children = Flux.range(0, PARENT_COUNT).map(SpilledJoinLexicalFormEquivalenceTest::child);
        var referenceable = new java.util.LinkedHashSet<>(parent(0).getKeys());
        referenceable.add("pid");

        try (var executor = executorFactory.apply(spillDir)) {
            var rows = executor.matches(parents, children, conditions, Set.copyOf(referenceable), false)
                    .collectList()
                    .block();

            assertThat(rows).as("every child must match exactly one parent").hasSize(PARENT_COUNT);
            return rows.stream()
                    .map(SpilledJoinLexicalFormEquivalenceTest::lexicalFormsOf)
                    .toList();
        }
    }

    private static Map<String, String> lexicalFormsOf(MatchedRow row) {
        var matched = row.matchedParents();
        assertThat(matched).hasSize(1);
        var parent = matched.get(0);

        var forms = new LinkedHashMap<String, String>();
        for (var key : parent.getKeys()) {
            var value = parent.getValue(key).orElse(null);
            var datatype = parent.getNaturalDatatype(key).orElse(null);
            forms.put(key, value == null ? null : LEXICAL_FORM.apply(value, datatype));
        }
        return forms;
    }

    @Test
    @DisplayName("spilled and in-memory joins produce identical lexical forms")
    void spilledJoin_producesTheSameLexicalFormsAsAnInMemoryJoin(@TempDir Path spillDir) {
        var evaluator = new DefaultExpressionMapEvaluator(FunctionRegistry.create());

        // Threshold 0 forces every parent through the DuckDB table, i.e. through the blob codec.
        var spilled = lexicalForms(dir -> new DuckDbJoinExecutor(0, true, dir, evaluator), spillDir);
        var inMemory = lexicalForms(dir -> new InMemoryJoinExecutor(evaluator), spillDir);

        assertThat(spilled).containsExactlyElementsOf(inMemory);

        // The comparison is only worth anything if the corpus actually reached the branches that
        // used to be wrong; an all-null or all-toString() row would compare equal and prove nothing.
        var first = spilled.get(0);
        assertThat(first).containsEntry("blob", "CAF0BABE");
        assertThat(first).containsEntry("blobSliced", "8900");
        assertThat(first).containsEntry("blobReadOnly", "0100");
        assertThat(first).containsEntry("wholeMinuteZoned", "2026-04-22T12:00:00");
        assertThat(first).containsEntry("wholeMinuteLocal", "2026-04-22T12:00:00");
        assertThat(first).containsEntry("ratio", "3.14E0");
        assertThat(first).containsEntry("absent", null);
    }
}
