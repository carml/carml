package io.carml.logicalview;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anySet;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.carml.logicalsourceresolver.ExpressionEvaluation;
import io.carml.logicalsourceresolver.LogicalSourceRecord;
import io.carml.logicalsourceresolver.LogicalSourceResolver;
import io.carml.logicalsourceresolver.MatchedLogicalSourceResolverFactory;
import io.carml.logicalsourceresolver.MatchedLogicalSourceResolverFactory.MatchScore;
import io.carml.logicalsourceresolver.MatchingLogicalSourceResolverFactory;
import io.carml.logicalsourceresolver.ResolvedSource;
import io.carml.model.ChildMap;
import io.carml.model.ExpressionField;
import io.carml.model.Field;
import io.carml.model.IterableField;
import io.carml.model.Join;
import io.carml.model.LogicalSource;
import io.carml.model.LogicalView;
import io.carml.model.LogicalViewJoin;
import io.carml.model.ParentMap;
import io.carml.model.ReferenceFormulation;
import io.carml.model.Source;
import io.carml.util.TypeRef;
import java.util.ArrayList;
import java.util.Collection;
import java.util.IdentityHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;
import org.eclipse.rdf4j.model.vocabulary.XSD;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import reactor.core.publisher.Flux;

/**
 * Corpus of row shapes driven end-to-end through {@link DefaultLogicalViewEvaluator}, asserting the
 * values, reference formulations, natural datatypes and — crucially — the ordered key layout of
 * every emitted {@link ViewIteration}.
 *
 * <p>The evaluator assembles each row's maps as {@link java.util.LinkedHashMap}s whose insertion
 * order is observable downstream ({@link ViewIteration#getKeys()} hands out the values map's key
 * set, and expression evaluation and join-key building both read the same map), so this corpus
 * exists to pin that layout across every branch of row assembly: the single-combination fast path,
 * real Cartesian expansion, a view with no fields at all, a field that evaluates to nothing, nested
 * iterable unnesting, the three join shapes, and an expression field with inline-parsed children.
 */
@ExtendWith(MockitoExtension.class)
class EvaluatorRowShapeCorpusTest {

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
     * Stubbing it keeps the reference-formulation map non-empty, so assertions about it can fail.
     */
    @Mock
    private ReferenceFormulation referenceFormulation;

    private DefaultLogicalViewEvaluator evaluator;

    private Function<Source, ResolvedSource<?>> sourceResolver;

    private ResolvedSource<Object> resolvedSource;

    private final List<ViewResolverBinding> parentBindings = new ArrayList<>();

    private record ViewResolverBinding(
            LogicalSource logicalSource, Source source, LogicalSourceResolver<Object> resolver) {}

    @BeforeEach
    void setUp() {
        evaluator = new DefaultLogicalViewEvaluator(Set.of(matchingFactory));
        resolvedSource = ResolvedSource.of("test-source", new TypeRef<>() {});
        sourceResolver = s -> resolvedSource;
        parentBindings.clear();
        lenient().when(resolver.getDatatypeMapperFactory()).thenReturn(Optional.empty());
    }

    // --- Flat shapes ---

    @Test
    void givenFlatSingleValuedFields_whenEvaluated_thenSingleRowWithSortedFieldsAndRootIndexLast() {
        var nameField = mockExpressionField("name");
        when(nameField.getReference()).thenReturn("name");
        var ageField = mockExpressionField("age");
        when(ageField.getReference()).thenReturn("age");
        when(logicalView.getFields()).thenReturn(Set.of(nameField, ageField));

        setupSourceRecords(Flux.just(createRecord("record-1")), expression -> switch (expression) {
            case "name" -> Optional.of("alice");
            case "age" -> Optional.of(30);
            default -> Optional.empty();
        });

        var iterations = evaluate(EvaluationContext.defaults());

        assertThat(iterations).hasSize(1);
        var iteration = iterations.get(0);
        assertThat(iteration.getIndex()).isZero();
        assertThat(iteration.getValue("name")).contains("alice");
        assertThat(iteration.getValue("age")).contains(30);
        assertThat(iteration.getValue("name.#")).contains(0);
        assertThat(iteration.getValue("age.#")).contains(0);
        assertThat(iteration.getValue("#")).contains(0);

        assertThat(iteration.getKeys()).containsExactlyInAnyOrder("age", "age.#", "name", "name.#", "#");
        // Fields are evaluated in field-name order and the root index is stamped last.
        assertThat(fieldGroupOrder(iteration.getKeys())).containsExactly("age", "name", "#");

        assertThat(iteration.getNaturalDatatype("age.#")).contains(XSD.INTEGER);
        assertThat(iteration.getNaturalDatatype("name.#")).contains(XSD.INTEGER);
        assertThat(iteration.getNaturalDatatype("#")).contains(XSD.INTEGER);
        assertThat(iteration.getNaturalDatatype("name")).isEmpty();
        // Each field records the source's reference formulation; index keys are the evaluator's own
        // and carry none.
        assertThat(iteration.getFieldReferenceFormulation("name")).contains(referenceFormulation);
        assertThat(iteration.getFieldReferenceFormulation("age")).contains(referenceFormulation);
        assertThat(iteration.getFieldReferenceFormulation("name.#")).isEmpty();
    }

    @Test
    void givenTwoMultiValuedFields_whenEvaluated_thenCartesianTuplesEmittedInOdometerOrder() {
        var fieldA = mockExpressionField("a");
        when(fieldA.getReference()).thenReturn("a");
        var fieldB = mockExpressionField("b");
        when(fieldB.getReference()).thenReturn("b");
        when(logicalView.getFields()).thenReturn(Set.of(fieldA, fieldB));

        setupSourceRecords(Flux.just(createRecord("record-1")), expression -> switch (expression) {
            case "a" -> Optional.of(List.of("x", "y"));
            case "b" -> Optional.of(List.of("1", "2"));
            default -> Optional.empty();
        });

        var iterations = evaluate(EvaluationContext.defaults());

        // Contributions are ordered by field name, and the product's rightmost slot varies fastest.
        assertThat(iterations).hasSize(4);
        assertThat(iterations.stream()
                        .map(it -> "%s%s/%s%s"
                                .formatted(
                                        it.getValue("a").orElseThrow(),
                                        it.getValue("a.#").orElseThrow(),
                                        it.getValue("b").orElseThrow(),
                                        it.getValue("b.#").orElseThrow()))
                        .toList())
                .containsExactly("x0/10", "x0/21", "y1/10", "y1/21");

        iterations.forEach(iteration -> {
            assertThat(iteration.getKeys()).containsExactlyInAnyOrder("a", "a.#", "b", "b.#", "#");
            assertThat(fieldGroupOrder(iteration.getKeys())).containsExactly("a", "b", "#");
            assertThat(iteration.getValue("#")).contains(0);
        });
    }

    @Test
    void givenViewWithoutFields_whenEvaluated_thenSingleRowCarryingOnlyTheRootIndex() {
        when(logicalView.getFields()).thenReturn(Set.of());

        setupSourceRecords(
                Flux.just(createRecord("record-1"), createRecord("record-2")), expression -> Optional.empty());

        var iterations = evaluate(EvaluationContext.defaults());

        // A view with no fields still yields exactly one row per source record: merging zero parts
        // matches the Cartesian product's single empty tuple.
        assertThat(iterations).hasSize(2);
        assertThat(iterations.get(0).getKeys()).containsExactly("#");
        assertThat(iterations.get(0).getValue("#")).contains(0);
        assertThat(iterations.get(0).getNaturalDatatype("#")).contains(XSD.INTEGER);
        assertThat(iterations.get(1).getValue("#")).contains(1);
        assertThat(iterations.get(1).getIndex()).isEqualTo(1);
    }

    @Test
    void givenFieldEvaluatingToNoValues_whenEvaluated_thenRowCarriesNullValueAndZeroIndex() {
        var missingField = mockExpressionField("missing");
        when(missingField.getReference()).thenReturn("missing");
        var nameField = mockExpressionField("name");
        when(nameField.getReference()).thenReturn("name");
        when(logicalView.getFields()).thenReturn(Set.of(missingField, nameField));

        setupSourceRecords(
                Flux.just(createRecord("record-1")),
                expression -> "name".equals(expression) ? Optional.of("alice") : Optional.empty());

        var iterations = evaluate(EvaluationContext.defaults());

        assertThat(iterations).hasSize(1);
        var iteration = iterations.get(0);
        assertThat(iteration.getValue("missing")).isEmpty();
        assertThat(iteration.getValue("missing.#")).contains(0);
        assertThat(iteration.getValue("name")).contains("alice");
        // The null contribution keeps its key, so the row is not collapsed by the product.
        assertThat(iteration.getKeys()).containsExactlyInAnyOrder("missing", "missing.#", "name", "name.#", "#");
        assertThat(fieldGroupOrder(iteration.getKeys())).containsExactly("missing", "name", "#");
    }

    // --- Nested iterable ---

    @Test
    void givenNestedIterableField_whenEvaluated_thenSubRecordIndexStampedPerRow() {
        var typeField = mockExpressionField("type");
        when(typeField.getReference()).thenReturn("type");
        var itemsIterable = mockIterableField("items", "$.items[*]", Set.of(typeField));
        when(logicalView.getFields()).thenReturn(Set.of(itemsIterable));

        var subRecord1 = new Object();
        var subRecord2 = new Object();

        setupSourceRecordsPerRecord(Flux.just(createRecord("record-1")), rec -> {
            if ("record-1".equals(rec)) {
                return expression -> "$.items[*]".equals(expression)
                        ? Optional.of(List.of(subRecord1, subRecord2))
                        : Optional.empty();
            }
            return expression -> {
                if (!"type".equals(expression)) {
                    return Optional.empty();
                }
                return Optional.of(rec == subRecord1 ? "sword" : "shield");
            };
        });

        var iterations = evaluate(EvaluationContext.defaults());

        assertThat(iterations).hasSize(2);
        assertThat(iterations.get(0).getValue("items.type")).contains("sword");
        assertThat(iterations.get(0).getValue("items.#")).contains(0);
        assertThat(iterations.get(1).getValue("items.type")).contains("shield");
        assertThat(iterations.get(1).getValue("items.#")).contains(1);

        iterations.forEach(iteration -> {
            assertThat(iteration.getKeys()).containsExactlyInAnyOrder("items.type", "items.type.#", "items.#", "#");
            // Nested fields first, then the iterable stamp, then the root stamp.
            assertThat(fieldGroupOrder(iteration.getKeys())).containsExactly("items.type", "items", "#");
            assertThat(iteration.getNaturalDatatype("items.#")).contains(XSD.INTEGER);
            assertThat(iteration.getNaturalDatatype("items.type.#")).contains(XSD.INTEGER);
            assertThat(iteration.getValue("#")).contains(0);
        });
    }

    // --- Joins ---

    @Test
    void givenInnerJoinWithMatch_whenEvaluated_thenChildExtendedWithJoinFields() {
        var idField = mockExpressionField("id");
        when(idField.getReference()).thenReturn("id");
        when(logicalView.getFields()).thenReturn(Set.of(idField));

        setupChildView(
                Flux.just(createRecord("record-1")),
                expression -> "id".equals(expression) ? Optional.of("1") : Optional.empty());

        var parentView = setupParentView(List.of(Map.of("pid", "1", "city", "NYC")));
        buildJoinEvaluator();

        var cityJoinField = mockExpressionField("city");
        when(cityJoinField.getReference()).thenReturn("city");
        var lvJoin = mockLogicalViewJoin(parentView, Set.of(mockJoinCondition("id", "pid")), Set.of(cityJoinField));
        when(logicalView.getInnerJoins()).thenReturn(Set.of(lvJoin));

        var iterations = evaluate(EvaluationContext.defaults());

        assertThat(iterations).hasSize(1);
        var iteration = iterations.get(0);
        assertThat(iteration.getValue("id")).contains("1");
        assertThat(iteration.getValue("city")).contains("NYC");
        assertThat(iteration.getValue("city.#")).contains(0);
        assertThat(iteration.getKeys()).containsExactlyInAnyOrder("id", "id.#", "#", "city", "city.#");
        // Join fields are appended after the child's own keys, root stamp included.
        assertThat(fieldGroupOrder(iteration.getKeys())).containsExactly("id", "#", "city");
        assertThat(iteration.getNaturalDatatype("city.#")).contains(XSD.INTEGER);
    }

    @Test
    void givenAggregatingJoin_whenEvaluated_thenParentValuesCollectedIntoSingleListField() {
        var idField = mockExpressionField("id");
        when(idField.getReference()).thenReturn("id");
        when(logicalView.getFields()).thenReturn(Set.of(idField));

        setupChildView(
                Flux.just(createRecord("record-1")),
                expression -> "id".equals(expression) ? Optional.of("1") : Optional.empty());

        var parentView = setupParentView(List.of(Map.of("pid", "1", "city", "NYC"), Map.of("pid", "1", "city", "LA")));
        buildJoinEvaluator();

        var cityJoinField = mockExpressionField("city");
        when(cityJoinField.getReference()).thenReturn("city");
        var lvJoin = mockLogicalViewJoin(parentView, Set.of(mockJoinCondition("id", "pid")), Set.of(cityJoinField));
        when(logicalView.getInnerJoins()).thenReturn(Set.of(lvJoin));

        var iterations = evaluate(EvaluationContext.forImplicitView(null, Set.of(lvJoin)));

        // Aggregating joins collapse all matches into one list-valued field instead of fanning out.
        assertThat(iterations).hasSize(1);
        var iteration = iterations.get(0);
        assertThat(iteration.getValue("city")).contains(List.of("NYC", "LA"));
        assertThat(iteration.getKeys()).containsExactlyInAnyOrder("id", "id.#", "#", "city");
        assertThat(fieldGroupOrder(iteration.getKeys())).containsExactly("id", "#", "city");
        // Aggregated fields carry no index key, so no xsd:integer stamp is added for them.
        assertThat(iteration.getNaturalDatatype("city")).isEmpty();
        assertThat(iteration.getNaturalDatatype("#")).contains(XSD.INTEGER);
        // An implicit view retains the source evaluation, so expressions that are not view fields
        // (gather map references) can still be resolved from the source row downstream.
        assertThat(iteration.getSourceEvaluation()).isPresent();
    }

    @Test
    void givenContextNotRetainingSourceEvaluation_whenEvaluated_thenRowsCarryNone() {
        // The mirror of the assertion above: the retention branch is the one piece of row assembly
        // that no other assertion in this module reaches, so it is pinned from both sides.
        var idField = mockExpressionField("id");
        when(idField.getReference()).thenReturn("id");
        when(logicalView.getFields()).thenReturn(Set.of(idField));

        setupSourceRecords(
                Flux.just(createRecord("record-1")),
                expression -> "id".equals(expression) ? Optional.of("1") : Optional.empty());

        var iterations = evaluate(EvaluationContext.defaults());

        assertThat(iterations).hasSize(1);
        assertThat(iterations.get(0).getSourceEvaluation()).isEmpty();
    }

    @Test
    void givenLeftJoinWithoutMatch_whenEvaluated_thenJoinFieldsPresentWithNullValues() {
        var idField = mockExpressionField("id");
        when(idField.getReference()).thenReturn("id");
        when(logicalView.getFields()).thenReturn(Set.of(idField));

        setupChildView(
                Flux.just(createRecord("record-1")),
                expression -> "id".equals(expression) ? Optional.of("no-such-parent") : Optional.empty());

        var parentView = setupParentView(List.of(Map.of("pid", "1", "city", "NYC")));
        buildJoinEvaluator();

        var cityJoinField = mockExpressionField("city");
        var lvJoin = mockLogicalViewJoin(parentView, Set.of(mockJoinCondition("id", "pid")), Set.of(cityJoinField));
        when(logicalView.getLeftJoins()).thenReturn(Set.of(lvJoin));

        var iterations = evaluate(EvaluationContext.defaults());

        assertThat(iterations).hasSize(1);
        var iteration = iterations.get(0);
        // Null-valued keys are present but read back as empty — the reason the values map cannot be
        // narrowed to Map.copyOf anywhere on this path.
        assertThat(iteration.getValue("city")).isEmpty();
        assertThat(iteration.getValue("city.#")).isEmpty();
        assertThat(iteration.getKeys()).containsExactlyInAnyOrder("id", "id.#", "#", "city", "city.#");
        assertThat(fieldGroupOrder(iteration.getKeys())).containsExactly("id", "#", "city");
    }

    // --- Expression field with inline-parsed children ---

    @Test
    void givenExpressionFieldWithChildFields_whenEvaluated_thenInlineRecordsExpandedUnderChildPrefix() {
        var valueField = mockExpressionField("value");
        when(valueField.getReference()).thenReturn("value");

        var itemsIterable = mock(IterableField.class);
        when(itemsIterable.getFieldName()).thenReturn("items");
        when(itemsIterable.getFields()).thenReturn(Set.of(valueField));

        var docField = mockExpressionField("doc");
        when(docField.getReference()).thenReturn("doc");
        when(docField.getFields()).thenReturn(Set.of(itemsIterable));
        when(logicalView.getFields()).thenReturn(Set.of(docField));

        var inlineRecord1 = new Object();
        var inlineRecord2 = new Object();

        setupSourceRecordsPerRecord(Flux.just(createRecord("record-1")), rec -> {
            if ("record-1".equals(rec)) {
                return expression -> "doc".equals(expression) ? Optional.of("inline-text") : Optional.empty();
            }
            return expression -> {
                if (!"value".equals(expression)) {
                    return Optional.empty();
                }
                return Optional.of(rec == inlineRecord1 ? "first" : "second");
            };
        });
        when(resolver.getInlineRecordParser()).thenReturn(Optional.of(text -> List.of(inlineRecord1, inlineRecord2)));

        var iterations = evaluate(EvaluationContext.defaults());

        assertThat(iterations).hasSize(2);
        assertThat(iterations.get(0).getValue("doc")).contains("inline-text");
        assertThat(iterations.get(0).getValue("doc.items.value")).contains("first");
        assertThat(iterations.get(0).getValue("doc.items.#")).contains(0);
        assertThat(iterations.get(1).getValue("doc.items.value")).contains("second");
        assertThat(iterations.get(1).getValue("doc.items.#")).contains(1);

        iterations.forEach(iteration -> {
            assertThat(iteration.getKeys())
                    .containsExactlyInAnyOrder(
                            "doc", "doc.#", "doc.items.value", "doc.items.value.#", "doc.items.#", "#");
            // The parent expression field first, then its inline-parsed children, then the stamps.
            assertThat(fieldGroupOrder(iteration.getKeys()))
                    .containsExactly("doc", "doc.items.value", "doc.items", "#");
        });
    }

    // --- Helpers ---

    /**
     * Collapses a key list to its ordered sequence of field groups: a {@code field} key and its
     * {@code field.#} index key fold into one group, and consecutive duplicates are removed.
     *
     * <p>The raw key list cannot be asserted verbatim: an expression field contributes its value and
     * its index key as a two-entry {@code Map.of}, and the JDK randomizes that map's iteration order
     * per JVM run, so the two keys of one field merge into the row in either order. Everything else
     * — the order of fields relative to one another, where nested groups land, and the index stamps
     * arriving last — is deterministic. Asserting this sequence together with an exact membership
     * check pins the whole key layout up to that single intra-pair swap.
     */
    private static List<String> fieldGroupOrder(Collection<String> keys) {
        var groups = new ArrayList<String>();
        for (var key : keys) {
            var group = key.endsWith(EvaluatedValues.INDEX_KEY_SUFFIX)
                    ? key.substring(0, key.length() - EvaluatedValues.INDEX_KEY_SUFFIX.length())
                    : key;
            if (groups.isEmpty() || !groups.get(groups.size() - 1).equals(group)) {
                groups.add(group);
            }
        }
        return groups;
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

    private IterableField mockIterableField(String fieldName, String iterator, Set<Field> nestedFields) {
        var field = mock(IterableField.class);
        when(field.getFieldName()).thenReturn(fieldName);
        when(field.getIterator()).thenReturn(iterator);
        when(field.getFields()).thenReturn(nestedFields);
        return field;
    }

    private void setupSourceRecords(Flux<LogicalSourceRecord<Object>> recordFlux, ExpressionEvaluation exprEval) {
        setupSourceRecordsPerRecord(recordFlux, rec -> exprEval);
    }

    /**
     * Wires the class-level mocks so the evaluator reads {@code recordFlux} from the single source,
     * with a per-record expression evaluation. The matching factory answers for any logical source —
     * including the synthetic ones the evaluator builds when resolving nested reference formulations
     * and inline record parsers — so nested and inline shapes resolve back to the same resolver.
     */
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
        lenient().when(resolver.getLogicalSourceRecords(anySet(), anyMap())).thenReturn(rs -> recordFlux);
        when(resolver.getExpressionEvaluationFactory()).thenReturn(perRecordEvalFactory::apply);
    }

    private void setupChildView(Flux<LogicalSourceRecord<Object>> recordFlux, ExpressionEvaluation exprEval) {
        when(logicalView.getViewOn()).thenReturn(logicalSource);
        when(logicalSource.getSource()).thenReturn(source);
        when(resolver.getLogicalSourceRecords(anySet(), anyMap())).thenReturn(rs -> recordFlux);
        when(resolver.getExpressionEvaluationFactory()).thenReturn(rec -> exprEval);
    }

    /** Creates a mock parent view backed by the given rows; call {@link #buildJoinEvaluator()} after. */
    private LogicalView setupParentView(List<Map<String, Object>> parentRows) {
        var parentView = mock(LogicalView.class);
        var parentLogicalSource = mock(LogicalSource.class);
        var parentSource = mock(Source.class);

        when(parentView.getViewOn()).thenReturn(parentLogicalSource);
        when(parentLogicalSource.getSource()).thenReturn(parentSource);

        LogicalSourceResolver<Object> parentResolver = mock();
        var parentRecords = parentRows.stream()
                .map(row -> LogicalSourceRecord.of(parentLogicalSource, (Object) row))
                .toList();
        when(parentResolver.getLogicalSourceRecords(anySet(), anyMap()))
                .thenReturn(rs -> Flux.fromIterable(parentRecords));

        var evalsByRecord = new IdentityHashMap<Object, ExpressionEvaluation>();
        parentRows.forEach(row -> evalsByRecord.put(row, expression -> Optional.ofNullable(row.get(expression))));
        LogicalSourceResolver.ExpressionEvaluationFactory<Object> parentExprEvalFactory = evalsByRecord::get;
        when(parentResolver.getExpressionEvaluationFactory()).thenReturn(parentExprEvalFactory);
        when(parentResolver.getDatatypeMapperFactory()).thenReturn(Optional.empty());

        var parentFields = parentRows.get(0).keySet().stream()
                .map(name -> {
                    var field = mockExpressionField(name);
                    when(field.getReference()).thenReturn(name);
                    return (Field) field;
                })
                .collect(Collectors.toCollection(LinkedHashSet::new));
        when(parentView.getFields()).thenReturn(parentFields);

        parentBindings.add(new ViewResolverBinding(parentLogicalSource, parentSource, parentResolver));

        return parentView;
    }

    private void buildJoinEvaluator() {
        var combinedFactory = mock(MatchingLogicalSourceResolverFactory.class);
        when(combinedFactory.apply(any(LogicalSource.class))).thenAnswer(invocation -> {
            LogicalSource ls = invocation.getArgument(0);
            if (ls == logicalSource) {
                return Optional.of(matchedFactoryFor(source, resolver));
            }
            return parentBindings.stream()
                    .filter(binding -> ls == binding.logicalSource())
                    .findFirst()
                    .map(binding -> matchedFactoryFor(binding.source(), binding.resolver()));
        });

        evaluator = new DefaultLogicalViewEvaluator(Set.of(combinedFactory));
        sourceResolver = s -> s == source ? resolvedSource : ResolvedSource.of("parent-source", new TypeRef<>() {});
    }

    private static MatchedLogicalSourceResolverFactory matchedFactoryFor(
            Source boundSource, LogicalSourceResolver<Object> boundResolver) {
        LogicalSourceResolver.LogicalSourceResolverFactory<Object> resolverFactory = mock();
        when(resolverFactory.apply(boundSource)).thenReturn(boundResolver);
        return MatchedLogicalSourceResolverFactory.of(
                MatchScore.builder().strongMatch().build(), resolverFactory);
    }

    private Join mockJoinCondition(String childRef, String parentRef) {
        var join = mock(Join.class);
        var childMap = mock(ChildMap.class);
        var parentMap = mock(ParentMap.class);
        lenient().when(childMap.getReference()).thenReturn(childRef);
        lenient().when(childMap.getExpressionMapExpressionSet()).thenReturn(Set.of(childRef));
        lenient().when(parentMap.getReference()).thenReturn(parentRef);
        lenient().when(parentMap.getExpressionMapExpressionSet()).thenReturn(Set.of(parentRef));
        lenient().when(join.getChildMap()).thenReturn(childMap);
        lenient().when(join.getParentMap()).thenReturn(parentMap);
        return join;
    }

    private LogicalViewJoin mockLogicalViewJoin(
            LogicalView parentView, Set<Join> conditions, Set<ExpressionField> joinFields) {
        var lvJoin = mock(LogicalViewJoin.class);
        when(lvJoin.getParentLogicalView()).thenReturn(parentView);
        when(lvJoin.getJoinConditions()).thenReturn(conditions);
        when(lvJoin.getFields()).thenReturn(joinFields);
        return lvJoin;
    }
}
