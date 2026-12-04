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
import io.carml.model.ExpressionField;
import io.carml.model.LogicalSource;
import io.carml.model.LogicalView;
import io.carml.model.ReferenceFormulation;
import io.carml.model.Source;
import io.carml.util.TypeRef;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;
import org.eclipse.rdf4j.model.vocabulary.XSD;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import reactor.core.publisher.Flux;

/**
 * That the per-field work fixed for an evaluation is planned once rather than per source record.
 *
 * <p>The saving is work not done, so correctness tests cannot see it — a rebuilt-per-record plan
 * produces identical rows. What is observable through {@link ViewIteration} is the identity of the
 * key strings: an index key is a real concatenation, so rebuilding it per record yields an equal but
 * distinct instance. Asserting {@code isSameAs} across rows is therefore what fails if the plan moves
 * back inside the per-record path. The planned maps are not reachable through the public interface,
 * so their reuse is left to the mutation guards rather than asserted here.
 */
@ExtendWith(MockitoExtension.class)
class EvaluatorFieldPlanTest {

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

    @Test
    void givenSeveralRecords_whenEvaluated_thenKeyStringsAreTheSameInstancesAcrossRows() {
        givenTwoFieldViewOverRecords("r0", "r1", "r2");

        var iterations = evaluate();

        assertThat(iterations).hasSize(3);
        // The rows must carry values, or the assertions below would only cover the empty-value
        // branch and a regression on the value-keying branch would pass unnoticed.
        assertThat(iterations.get(0).getValue("name")).contains("name-of-r0");
        assertThat(iterations.get(2).getValue("code")).contains("code-of-r2");

        var first = keysOf(iterations.get(0));
        for (var iteration : iterations.subList(1, iterations.size())) {
            var keys = keysOf(iteration);
            assertThat(keys).isEqualTo(first);
            for (var i = 0; i < first.size(); i++) {
                assertThat(keys.get(i))
                        .as("key '%s' must be the planned instance, not rebuilt per record", first.get(i))
                        .isSameAs(first.get(i));
            }
        }
    }

    /**
     * Correctness alongside the identity guard above: the planned reference formulation and the
     * index key's natural datatype are still recorded per field, on every row.
     */
    @Test
    void givenSeveralRecords_whenEvaluated_thenEachRowKeepsPerFieldMetadata() {
        givenTwoFieldViewOverRecords("r0", "r1");

        var iterations = evaluate();

        assertThat(iterations).hasSize(2);
        for (var iteration : iterations) {
            assertThat(iteration.getValue("name")).isPresent();
            assertThat(iteration.getFieldReferenceFormulation("name")).contains(referenceFormulation);
            assertThat(iteration.getNaturalDatatype("name" + EvaluatedValues.INDEX_KEY_SUFFIX))
                    .contains(XSD.INTEGER);
        }
    }

    /**
     * A multi-valued field expands into several rows per record via the cartesian product rather than
     * the single-combination shortcut, and those rows must reuse the planned keys too.
     */
    @Test
    void givenMultiValuedField_whenEvaluated_thenProductRowsAlsoReusePlannedKeys() {
        var name = mockExpressionField("name");
        var code = mockExpressionField("code");
        when(logicalView.getFields()).thenReturn(Set.of(name, code));
        setupSourceRecords(
                Flux.just(createRecord("r0")),
                rec -> expression -> "name".equals(expression) ? Optional.of(List.of("a", "b")) : Optional.of("c"));

        var iterations = evaluate();

        assertThat(iterations).as("one row per value of the multi-valued field").hasSize(2);
        assertThat(iterations.get(0).getValue("name")).contains("a");
        assertThat(iterations.get(1).getValue("name")).contains("b");

        var firstKeys = keysOf(iterations.get(0));
        var secondKeys = keysOf(iterations.get(1));
        for (var i = 0; i < firstKeys.size(); i++) {
            assertThat(secondKeys.get(i)).isSameAs(firstKeys.get(i));
        }
    }

    /** The plan is ordered by field name, so rows keep the evaluator's documented key order. */
    @Test
    void givenFieldsOutOfOrder_whenEvaluated_thenKeysFollowFieldNameOrder() {
        var zebra = mockExpressionField("zebra");
        var alpha = mockExpressionField("alpha");
        var middle = mockExpressionField("middle");
        when(logicalView.getFields()).thenReturn(Set.of(zebra, alpha, middle));
        setupSourceRecords(Flux.just(createRecord("r0")), rec -> expression -> Optional.of(rec));

        var keys = keysOf(evaluate().get(0));

        assertThat(keys).containsSubsequence("alpha", "middle", "zebra");
    }

    // --- Helpers ---

    private void givenTwoFieldViewOverRecords(String... records) {
        var name = mockExpressionField("name");
        var code = mockExpressionField("code");
        when(logicalView.getFields()).thenReturn(Set.of(name, code));
        setupSourceRecords(
                Flux.fromArray(records).map(this::createRecord),
                rec -> expression -> Optional.of(expression + "-of-" + rec));
    }

    private static List<String> keysOf(ViewIteration iteration) {
        return List.copyOf(iteration.getKeys());
    }

    private List<ViewIteration> evaluate() {
        return evaluator
                .evaluate(logicalView, sourceResolver, EvaluationContext.defaults())
                .collectList()
                .block();
    }

    private LogicalSourceRecord<Object> createRecord(Object sourceRecord) {
        return LogicalSourceRecord.of(logicalSource, sourceRecord);
    }

    /**
     * Stubs {@code getReference()} as well as the name. Without a reference (or template, or
     * constant) the expression evaluator returns no values and every row would come from the
     * empty-value branch — never the branch that keys a value by the planned name, which is the one
     * the plan exists for.
     */
    private ExpressionField mockExpressionField(String fieldName) {
        var field = mock(ExpressionField.class);
        lenient().when(field.getFieldName()).thenReturn(fieldName);
        lenient().when(field.getReference()).thenReturn(fieldName);
        return field;
    }

    private void setupSourceRecords(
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
