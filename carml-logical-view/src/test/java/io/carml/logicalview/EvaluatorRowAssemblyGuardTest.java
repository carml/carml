package io.carml.logicalview;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

import io.carml.logicalsourceresolver.*;
import io.carml.logicalsourceresolver.MatchedLogicalSourceResolverFactory.MatchScore;
import io.carml.model.*;
import io.carml.util.TypeRef;
import java.util.*;
import java.util.function.Function;
import org.eclipse.rdf4j.model.IRI;
import org.eclipse.rdf4j.model.vocabulary.XSD;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import reactor.core.publisher.Flux;

/**
 * Targeted guards for how {@link DefaultLogicalViewEvaluator} assembles a row's maps: index
 * stamping, the single-combination shortcut, natural-datatype resolution, and the copy-on-entry
 * contract of the public {@link ViewIteration#of} factory.
 *
 * <p>Each test here fixes one property that row assembly must keep regardless of how the maps are
 * built internally. They are deliberately narrow — the broad per-shape layout assertions live in
 * {@code EvaluatorRowShapeCorpusTest}.
 */
@ExtendWith(MockitoExtension.class)
class EvaluatorRowAssemblyGuardTest {

    @Mock
    private MatchingLogicalSourceResolverFactory matchingFactory;

    @Mock
    private LogicalView logicalView;

    @Mock
    private LogicalSource logicalSource;

    @Mock
    private Source source;

    @Mock
    private LogicalSourceResolver<Object> resolver;

    /**
     * A real source always reports a reference formulation, and the evaluator records it per field.
     * Stubbing it keeps the reference-formulation map non-empty, so the shortcut-versus-product
     * comparison below actually compares something on that map.
     */
    @Mock
    private ReferenceFormulation referenceFormulation;

    private DefaultLogicalViewEvaluator evaluator;

    private Function<Source, ResolvedSource<?>> sourceResolver;

    @BeforeEach
    void setUp() {
        evaluator = new DefaultLogicalViewEvaluator(Set.of(matchingFactory));
        ResolvedSource<Object> resolvedSource = ResolvedSource.of("test-source", new TypeRef<>() {});
        sourceResolver = s -> resolvedSource;
        lenient().when(resolver.getDatatypeMapperFactory()).thenReturn(Optional.empty());
    }

    // --- Index stamping ---

    @Test
    void givenMultipleSourceRecords_whenEvaluated_thenRootIndexStampedLastOnValuesAndDatatypes() {
        var nameField = mockExpressionField("name");
        when(nameField.getReference()).thenReturn("name");
        when(logicalView.getFields()).thenReturn(Set.of(nameField));

        setupSourceRecordsPerRecord(
                Flux.just(createRecord("r0"), createRecord("r1"), createRecord("r2")),
                rec -> expression -> "name".equals(expression) ? Optional.of(rec) : Optional.empty());

        var iterations = evaluate(EvaluationContext.defaults());

        assertThat(iterations).hasSize(3);
        for (var i = 0; i < iterations.size(); i++) {
            var iteration = iterations.get(i);
            // The stamp lands on the values map as a boxed int...
            assertThat(iteration.getValue(EvaluatedValues.INDEX_KEY)).contains(i);
            assertThat(iteration.getIndex()).isEqualTo(i);
            // ...and on the natural-datatype map as xsd:integer.
            assertThat(iteration.getNaturalDatatype(EvaluatedValues.INDEX_KEY)).contains(XSD.INTEGER);
            // Stamping happens after the field merge, so the key is last in insertion order.
            assertThat(keysOf(iteration)).last().isEqualTo(EvaluatedValues.INDEX_KEY);
        }
    }

    @Test
    void givenNestedIterable_whenEvaluated_thenIterableIndexStampedOnValuesAndDatatypesBeforeRootIndex() {
        var typeField = mockExpressionField("type");
        when(typeField.getReference()).thenReturn("type");
        var itemsIterable = mock(IterableField.class);
        when(itemsIterable.getFieldName()).thenReturn("items");
        when(itemsIterable.getIterator()).thenReturn("$.items[*]");
        when(itemsIterable.getFields()).thenReturn(Set.of(typeField));
        when(logicalView.getFields()).thenReturn(Set.of(itemsIterable));

        var subRecord0 = new Object();
        var subRecord1 = new Object();

        setupSourceRecordsPerRecord(Flux.just(createRecord("record-1")), rec -> {
            if ("record-1".equals(rec)) {
                return expression -> "$.items[*]".equals(expression)
                        ? Optional.of(List.of(subRecord0, subRecord1))
                        : Optional.empty();
            }
            return expression ->
                    "type".equals(expression) ? Optional.of(rec == subRecord0 ? "a" : "b") : Optional.empty();
        });

        var iterations = evaluate(EvaluationContext.defaults());

        assertThat(iterations).hasSize(2);
        for (var i = 0; i < iterations.size(); i++) {
            var iteration = iterations.get(i);
            assertThat(iteration.getValue("items.#")).contains(i);
            assertThat(iteration.getNaturalDatatype("items.#")).contains(XSD.INTEGER);
            // The nested stamp is applied while the sub-record's row is built, so it precedes the
            // root stamp added one level up.
            assertThat(keysOf(iteration)).containsSubsequence("items.#", EvaluatedValues.INDEX_KEY);
            assertThat(keysOf(iteration)).last().isEqualTo(EvaluatedValues.INDEX_KEY);
        }
    }

    // --- Single-combination shortcut ---

    @Test
    void givenSingleValuedAndMultiValuedRecords_whenEvaluated_thenShortcutAndProductRowsAgree() {
        // The single-combination shortcut and the Cartesian product must produce identical rows for
        // the same tuple. Record 0's fields are all single-valued so its row takes the shortcut;
        // record 1 turns "tag" multivalued, so the same tuple re-emerges as the product's first
        // row. Nothing but the root index may differ between the two.
        var nameField = mockExpressionField("name");
        when(nameField.getReference()).thenReturn("name");
        var tagField = mockExpressionField("tag");
        when(tagField.getReference()).thenReturn("tag");
        when(logicalView.getFields()).thenReturn(Set.of(nameField, tagField));

        setupSourceRecordsPerRecord(
                Flux.just(createRecord("single"), createRecord("multi")), rec -> expression -> switch (expression) {
                    case "name" -> Optional.of("alice");
                    case "tag" -> "single".equals(rec) ? Optional.of("t") : Optional.of(List.of("t", "u"));
                    default -> Optional.empty();
                });

        var iterations = evaluate(EvaluationContext.defaults());

        assertThat(iterations).hasSize(3);
        var shortcutRow = iterations.get(0);
        var productRow = iterations.get(1);

        assertThat(keysOf(productRow)).containsExactlyElementsOf(keysOf(shortcutRow));
        for (var key : keysOf(shortcutRow)) {
            if (EvaluatedValues.INDEX_KEY.equals(key)) {
                continue;
            }
            assertThat(productRow.getValue(key)).as("value for key %s", key).isEqualTo(shortcutRow.getValue(key));
            assertThat(productRow.getNaturalDatatype(key))
                    .as("natural datatype for key %s", key)
                    .isEqualTo(shortcutRow.getNaturalDatatype(key));
            assertThat(productRow.getFieldReferenceFormulation(key))
                    .as("reference formulation for key %s", key)
                    .isEqualTo(shortcutRow.getFieldReferenceFormulation(key));
        }
        // The one legitimate difference: the rows come from different source records.
        assertThat(shortcutRow.getValue(EvaluatedValues.INDEX_KEY)).contains(0);
        assertThat(productRow.getValue(EvaluatedValues.INDEX_KEY)).contains(1);
    }

    @Test
    void givenIterableContributingNoValues_whenEvaluated_thenNoRowsEmitted() {
        // An empty contribution is not a single combination, so the row falls through to the
        // Cartesian product — which yields nothing, collapsing the whole record.
        var nameField = mockExpressionField("name");
        when(nameField.getReference()).thenReturn("name");
        var typeField = mockExpressionField("type");
        var itemsIterable = mock(IterableField.class);
        when(itemsIterable.getFieldName()).thenReturn("items");
        when(itemsIterable.getIterator()).thenReturn("$.items[*]");
        lenient().when(itemsIterable.getFields()).thenReturn(Set.of(typeField));
        when(logicalView.getFields()).thenReturn(Set.of(nameField, itemsIterable));

        setupSourceRecordsPerRecord(
                Flux.just(createRecord("record-1")),
                rec -> expression -> "name".equals(expression) ? Optional.of("alice") : Optional.empty());

        assertThat(evaluate(EvaluationContext.defaults())).isEmpty();
    }

    @Test
    void givenEmptyContributionSortingLast_whenEvaluated_thenNoRowsEmitted() {
        // Fields are evaluated in field-name order, so the case above only ever presents the empty
        // contribution first. Here it sorts last, which is what a predicate inspecting only one end
        // of the contribution list would get wrong.
        var aField = mockExpressionField("a");
        when(aField.getReference()).thenReturn("a");
        var typeField = mockExpressionField("type");
        var zIterable = mock(IterableField.class);
        when(zIterable.getFieldName()).thenReturn("z");
        when(zIterable.getIterator()).thenReturn("$.z[*]");
        lenient().when(zIterable.getFields()).thenReturn(Set.of(typeField));
        when(logicalView.getFields()).thenReturn(Set.of(aField, zIterable));

        setupSourceRecordsPerRecord(
                Flux.just(createRecord("record-1")),
                rec -> expression -> "a".equals(expression) ? Optional.of("alice") : Optional.empty());

        assertThat(evaluate(EvaluationContext.defaults())).isEmpty();
    }

    // --- Natural datatypes ---

    @Test
    void givenNaturalDatatypeForOneFieldOnly_whenEvaluated_thenBothResolutionBranchesAreCorrect() {
        var priceField = mockExpressionField("price");
        when(priceField.getReference()).thenReturn("price");
        var labelField = mockExpressionField("label");
        when(labelField.getReference()).thenReturn("label");
        when(logicalView.getFields()).thenReturn(Set.of(priceField, labelField));

        setupSourceRecordsPerRecord(Flux.just(createRecord("record-1")), rec -> expression -> switch (expression) {
            case "price" -> Optional.of("9.95");
            case "label" -> Optional.of("widget");
            default -> Optional.empty();
        });

        // Only "price" carries a source datatype; "label" does not — one row exercising both the
        // two-entry and the index-key-only shape of natural-datatype resolution.
        LogicalSourceResolver.DatatypeMapperFactory<Object> datatypeMapperFactory =
                sourceRecord -> expression -> "price".equals(expression) ? Optional.of(XSD.DECIMAL) : Optional.empty();
        when(resolver.getDatatypeMapperFactory()).thenReturn(Optional.of(datatypeMapperFactory));

        var iterations = evaluate(EvaluationContext.defaults());

        assertThat(iterations).hasSize(1);
        var iteration = iterations.get(0);
        assertThat(iteration.getNaturalDatatype("price")).contains(XSD.DECIMAL);
        assertThat(iteration.getNaturalDatatype("label")).isEmpty();
        // Index keys keep xsd:integer alongside a real datatype on the same row.
        assertThat(iteration.getNaturalDatatype("price.#")).contains(XSD.INTEGER);
        assertThat(iteration.getNaturalDatatype("label.#")).contains(XSD.INTEGER);
        assertThat(iteration.getNaturalDatatype(EvaluatedValues.INDEX_KEY)).contains(XSD.INTEGER);
    }

    // --- Public factory boundary ---

    @Test
    void givenCallerMutatesMapsAfterViewIterationOf_whenRead_thenIterationIsUnaffected() {
        var values = new LinkedHashMap<String, Object>();
        values.put("a", "original");
        var referenceFormulations = new LinkedHashMap<String, ReferenceFormulation>();
        var naturalDatatypes = new LinkedHashMap<String, IRI>();
        naturalDatatypes.put("a", XSD.STRING);

        var iteration = ViewIteration.of(7, values, referenceFormulations, naturalDatatypes);

        values.put("a", "mutated");
        values.put("b", "added");
        naturalDatatypes.put("a", XSD.INTEGER);
        referenceFormulations.put("a", mock(ReferenceFormulation.class));

        // ViewIteration.of is the public boundary: the caller keeps ownership of the maps it passed
        // in, so nothing it does to them afterwards may leak into the iteration.
        assertThat(iteration.getIndex()).isEqualTo(7);
        assertThat(iteration.getKeys()).containsExactly("a");
        assertThat(iteration.getValue("a")).contains("original");
        assertThat(iteration.getValue("b")).isEmpty();
        assertThat(iteration.getNaturalDatatype("a")).contains(XSD.STRING);
        assertThat(iteration.getFieldReferenceFormulation("a")).isEmpty();
    }

    @Test
    void givenPackagePrivateConstructor_whenBackingMapsMutated_thenIterationReflectsTheMutation() {
        // The mirror image of the test above, and the reason the two exist as a pair: the internal
        // constructor takes ownership of the maps instead of copying them, which is what keeps the
        // evaluator's per-row path free of a second copy of each map. Every internal caller hands
        // over maps it has just built and never touches again.
        //
        // This is a white-box characterization test: aliasing has no observable behavior of its
        // own, so the only way to pin it is to mutate the backing map and watch it show through.
        var values = new LinkedHashMap<String, Object>();
        values.put("a", "original");
        var naturalDatatypes = new LinkedHashMap<String, IRI>();
        naturalDatatypes.put("a", XSD.STRING);

        var iteration = new DefaultViewIteration(0, values, new LinkedHashMap<>(), naturalDatatypes);

        values.put("b", "added");
        naturalDatatypes.put("a", XSD.INTEGER);

        assertThat(iteration.getKeys()).containsExactly("a", "b");
        assertThat(iteration.getValue("b")).contains("added");
        assertThat(iteration.getNaturalDatatype("a")).contains(XSD.INTEGER);
    }

    @Test
    void givenViewIterationWithNullValuedField_whenRead_thenKeyIsPresentAndValueIsEmpty() {
        // Left-join no-match rows carry null values, which is why the values map is wrapped rather
        // than narrowed with Map.copyOf.
        var values = new LinkedHashMap<String, Object>();
        values.put("city", null);
        values.put("city.#", null);

        var iteration = ViewIteration.of(0, values, Map.of(), Map.of());

        assertThat(iteration.getKeys()).containsExactly("city", "city.#");
        assertThat(iteration.getValue("city")).isEmpty();
    }

    // --- Helpers ---

    private static List<String> keysOf(ViewIteration iteration) {
        return List.copyOf(iteration.getKeys());
    }

    private List<ViewIteration> evaluate(EvaluationContext context) {
        return evaluator
                .evaluate(logicalView, sourceResolver, context)
                .collectList()
                .block();
    }

    private LogicalSourceRecord<Object> createRecord(Object sourceRecord) {
        return LogicalSourceRecord.of(logicalSource, sourceRecord);
    }

    private ExpressionField mockExpressionField(String fieldName) {
        var field = mock(ExpressionField.class);
        lenient().when(field.getFieldName()).thenReturn(fieldName);
        return field;
    }

    private void setupSourceRecordsPerRecord(
            Flux<LogicalSourceRecord<Object>> recordFlux, Function<Object, ExpressionEvaluation> perRecordEvalFactory) {

        when(logicalView.getViewOn()).thenReturn(logicalSource);
        when(logicalSource.getSource()).thenReturn(source);
        lenient().when(logicalSource.getReferenceFormulation()).thenReturn(referenceFormulation);

        LogicalSourceResolver.LogicalSourceResolverFactory<Object> resolverFactory = mock();
        var matchedFactory = MatchedLogicalSourceResolverFactory.of(
                MatchScore.builder().strongMatch().build(), resolverFactory);

        when(matchingFactory.apply(any(LogicalSource.class))).thenReturn(Optional.of(matchedFactory));
        when(resolverFactory.apply(source)).thenReturn(resolver);
        when(resolver.getLogicalSourceRecords(anySet(), anyMap())).thenReturn(rs -> recordFlux);
        when(resolver.getExpressionEvaluationFactory()).thenReturn(perRecordEvalFactory::apply);
    }
}
