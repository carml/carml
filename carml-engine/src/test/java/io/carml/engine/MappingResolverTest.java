package io.carml.engine;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.carml.logicalview.DedupStrategy;
import io.carml.model.BaseObjectMap;
import io.carml.model.ChildMap;
import io.carml.model.ExpressionField;
import io.carml.model.Field;
import io.carml.model.ForeignKeyAnnotation;
import io.carml.model.IriSafeAnnotation;
import io.carml.model.IterableField;
import io.carml.model.Join;
import io.carml.model.LogicalSource;
import io.carml.model.LogicalView;
import io.carml.model.LogicalViewJoin;
import io.carml.model.NotNullAnnotation;
import io.carml.model.ObjectMap;
import io.carml.model.ParentMap;
import io.carml.model.PredicateObjectMap;
import io.carml.model.PrimaryKeyAnnotation;
import io.carml.model.RefObjectMap;
import io.carml.model.StructuralAnnotation;
import io.carml.model.SubjectMap;
import io.carml.model.TriplesMap;
import io.carml.model.UniqueAnnotation;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
class MappingResolverTest {

    @Mock
    private TriplesMap triplesMap;

    @Mock
    private LogicalSource logicalSource;

    @Mock
    private LogicalView logicalView;

    @Mock
    private ExpressionField expressionField;

    @Mock
    private IterableField iterableField;

    @Mock
    private ExpressionField nestedExpressionField;

    @BeforeEach
    void setUp() {
        lenient().when(logicalView.getFields()).thenReturn(Set.of());
        lenient().when(logicalView.getViewOn()).thenReturn(logicalSource);
        lenient().when(logicalView.getLeftJoins()).thenReturn(Set.of());
        lenient().when(logicalView.getInnerJoins()).thenReturn(Set.of());
        lenient().when(logicalView.getStructuralAnnotations()).thenReturn(Set.of());
        lenient().when(triplesMap.getReferenceExpressionSet()).thenReturn(Set.of());
    }

    // --- resolve(Set) entry point ---

    @Test
    void resolve_givenEmptySet_returnsEmptyList() {
        var result = MappingResolver.resolve(Set.of());

        assertThat(result).isEmpty();
    }

    // --- Explicit view detection ---

    @Test
    void resolve_givenTriplesMapWithLogicalView_setsImplicitViewFalse() {
        when(triplesMap.getLogicalSource()).thenReturn(logicalView);

        var result = MappingResolver.resolve(Set.of(triplesMap));

        assertThat(result).hasSize(1);
        assertThat(result.get(0).isImplicitView()).isFalse();
    }

    @Test
    void resolve_givenTriplesMapWithLogicalView_usesViewDirectly() {
        when(triplesMap.getLogicalSource()).thenReturn(logicalView);

        var result = MappingResolver.resolve(Set.of(triplesMap));

        assertThat(result.get(0).getEffectiveView()).isSameAs(logicalView);
    }

    @Test
    void resolve_givenTriplesMapWithLogicalView_preservesOriginalTriplesMap() {
        when(triplesMap.getLogicalSource()).thenReturn(logicalView);

        var result = MappingResolver.resolve(Set.of(triplesMap));

        assertThat(result.get(0).getOriginalTriplesMap()).isSameAs(triplesMap);
    }

    // --- Implicit view (bare LogicalSource) ---

    @Test
    void resolve_givenTriplesMapWithBareLogicalSource_setsImplicitViewTrue() {
        when(triplesMap.getLogicalSource()).thenReturn(logicalSource);
        when(triplesMap.getReferenceExpressionSet()).thenReturn(Set.of());

        var result = MappingResolver.resolve(Set.of(triplesMap));

        assertThat(result).hasSize(1);
        assertThat(result.get(0).isImplicitView()).isTrue();
    }

    @Test
    void resolve_givenTriplesMapWithBareLogicalSource_producesNonNullEffectiveView() {
        when(triplesMap.getLogicalSource()).thenReturn(logicalSource);
        when(triplesMap.getReferenceExpressionSet()).thenReturn(Set.of());

        var result = MappingResolver.resolve(Set.of(triplesMap));

        assertThat(result.get(0).getEffectiveView()).isNotNull();
    }

    @Test
    void resolve_givenTriplesMapWithBareLogicalSource_preservesOriginalTriplesMap() {
        when(triplesMap.getLogicalSource()).thenReturn(logicalSource);
        when(triplesMap.getReferenceExpressionSet()).thenReturn(Set.of());

        var result = MappingResolver.resolve(Set.of(triplesMap));

        assertThat(result.get(0).getOriginalTriplesMap()).isSameAs(triplesMap);
    }

    // --- FieldOrigin: ExpressionField with reference ---

    @Test
    void resolve_givenExpressionFieldWithReference_usesReferenceAsOriginalExpression() {
        when(expressionField.getFieldName()).thenReturn("name");
        when(expressionField.getReference()).thenReturn("$.name");
        when(expressionField.getFields()).thenReturn(Set.of());
        when(logicalView.getFields()).thenReturn(Set.of(expressionField));
        when(triplesMap.getLogicalSource()).thenReturn(logicalView);

        var result = MappingResolver.resolve(Set.of(triplesMap));

        var origin = result.get(0).getFieldOrigin("name");
        assertThat(origin).isPresent();
        assertThat(origin.get().getOriginalExpression()).isEqualTo("$.name");
    }

    @Test
    void resolve_givenExpressionFieldWithReference_fieldNameIsUsedAsMapKey() {
        when(expressionField.getFieldName()).thenReturn("age");
        when(expressionField.getReference()).thenReturn("$.age");
        when(expressionField.getFields()).thenReturn(Set.of());
        when(logicalView.getFields()).thenReturn(Set.of(expressionField));
        when(triplesMap.getLogicalSource()).thenReturn(logicalView);

        var result = MappingResolver.resolve(Set.of(triplesMap));

        assertThat(result.get(0).getFieldOrigin("age")).isPresent();
        assertThat(result.get(0).getFieldOrigin("$.age")).isEmpty();
    }

    // --- FieldOrigin: ExpressionField with null reference ---

    @Test
    void resolve_givenExpressionFieldWithNullReference_usesAbsoluteNameAsOriginalExpression() {
        when(expressionField.getFieldName()).thenReturn("city");
        when(expressionField.getReference()).thenReturn(null);
        when(expressionField.getFields()).thenReturn(Set.of());
        when(logicalView.getFields()).thenReturn(Set.of(expressionField));
        when(triplesMap.getLogicalSource()).thenReturn(logicalView);

        var result = MappingResolver.resolve(Set.of(triplesMap));

        var origin = result.get(0).getFieldOrigin("city");
        assertThat(origin).isPresent();
        assertThat(origin.get().getOriginalExpression()).isEqualTo("city");
    }

    // --- FieldOrigin: non-ExpressionField (IterableField) ---

    @Test
    void resolve_givenIterableField_usesAbsoluteNameAsOriginalExpression() {
        when(iterableField.getFieldName()).thenReturn("items");
        when(iterableField.getFields()).thenReturn(Set.of());
        when(logicalView.getFields()).thenReturn(Set.of(iterableField));
        when(triplesMap.getLogicalSource()).thenReturn(logicalView);

        var result = MappingResolver.resolve(Set.of(triplesMap));

        var origin = result.get(0).getFieldOrigin("items");
        assertThat(origin).isPresent();
        assertThat(origin.get().getOriginalExpression()).isEqualTo("items");
    }

    // --- FieldOrigin: field is associated with the correct TriplesMap ---

    @Test
    void resolve_givenExpressionField_fieldOriginPointsToCorrectTriplesMap() {
        when(expressionField.getFieldName()).thenReturn("name");
        when(expressionField.getReference()).thenReturn("$.name");
        when(expressionField.getFields()).thenReturn(Set.of());
        when(logicalView.getFields()).thenReturn(Set.of(expressionField));
        when(triplesMap.getLogicalSource()).thenReturn(logicalView);

        var result = MappingResolver.resolve(Set.of(triplesMap));

        assertThat(result.get(0).getFieldOrigin("name"))
                .map(FieldOrigin::getOriginatingTriplesMap)
                .containsSame(triplesMap);
    }

    // --- FieldOrigin: field object is recorded correctly ---

    @Test
    void resolve_givenExpressionField_fieldOriginRecordsFieldObject() {
        when(expressionField.getFieldName()).thenReturn("id");
        when(expressionField.getReference()).thenReturn("$.id");
        when(expressionField.getFields()).thenReturn(Set.of());
        when(logicalView.getFields()).thenReturn(Set.of(expressionField));
        when(triplesMap.getLogicalSource()).thenReturn(logicalView);

        var result = MappingResolver.resolve(Set.of(triplesMap));

        assertThat(result.get(0).getFieldOrigin("id"))
                .map(FieldOrigin::getField)
                .containsSame(expressionField);
    }

    // --- FieldOrigin: unknown field name ---

    @Test
    void resolve_givenUnknownFieldName_returnsEmptyOrigin() {
        when(logicalView.getFields()).thenReturn(Set.of());
        when(triplesMap.getLogicalSource()).thenReturn(logicalView);

        var result = MappingResolver.resolve(Set.of(triplesMap));

        assertThat(result.get(0).getFieldOrigin("nonexistent")).isNotPresent();
    }

    // --- Null fields in view ---

    @Test
    void resolve_givenViewWithNullFields_doesNotThrow() {
        when(logicalView.getFields()).thenReturn(null);
        when(triplesMap.getLogicalSource()).thenReturn(logicalView);

        var result = MappingResolver.resolve(Set.of(triplesMap));

        assertThat(result).hasSize(1);
    }

    // --- Nested fields: dot-separated path ---

    @Test
    void resolve_givenNestedExpressionField_recordsDotSeparatedPath() {
        when(nestedExpressionField.getFieldName()).thenReturn("street");
        when(nestedExpressionField.getReference()).thenReturn("$.street");
        when(nestedExpressionField.getFields()).thenReturn(Set.of());

        when(iterableField.getFieldName()).thenReturn("address");
        when(iterableField.getFields()).thenReturn(Set.of(nestedExpressionField));
        when(logicalView.getFields()).thenReturn(Set.of(iterableField));
        when(triplesMap.getLogicalSource()).thenReturn(logicalView);

        var result = MappingResolver.resolve(Set.of(triplesMap));

        // Parent field recorded at "address"
        assertThat(result.get(0).getFieldOrigin("address")).isPresent();
        // Nested field recorded at "address.street"
        assertThat(result.get(0).getFieldOrigin("address.street")).isPresent();
    }

    @Test
    void resolve_givenNestedExpressionField_nestedOriginUsesReference() {
        when(nestedExpressionField.getFieldName()).thenReturn("zip");
        when(nestedExpressionField.getReference()).thenReturn("$.zip");
        when(nestedExpressionField.getFields()).thenReturn(Set.of());

        when(iterableField.getFieldName()).thenReturn("location");
        when(iterableField.getFields()).thenReturn(Set.of(nestedExpressionField));
        when(logicalView.getFields()).thenReturn(Set.of(iterableField));
        when(triplesMap.getLogicalSource()).thenReturn(logicalView);

        var result = MappingResolver.resolve(Set.of(triplesMap));

        var nestedOrigin = result.get(0).getFieldOrigin("location.zip");
        assertThat(nestedOrigin).isPresent();
        assertThat(nestedOrigin.get().getOriginalExpression()).isEqualTo("$.zip");
    }

    @Test
    void resolve_givenNestedExpressionField_parentOriginUsesAbsoluteName() {
        when(nestedExpressionField.getFieldName()).thenReturn("zip");
        when(nestedExpressionField.getReference()).thenReturn("$.zip");
        when(nestedExpressionField.getFields()).thenReturn(Set.of());

        when(iterableField.getFieldName()).thenReturn("location");
        when(iterableField.getFields()).thenReturn(Set.of(nestedExpressionField));
        when(logicalView.getFields()).thenReturn(Set.of(iterableField));
        when(triplesMap.getLogicalSource()).thenReturn(logicalView);

        var result = MappingResolver.resolve(Set.of(triplesMap));

        // IterableField is not an ExpressionField, so it falls back to absoluteName
        var parentOrigin = result.get(0).getFieldOrigin("location");
        assertThat(parentOrigin).isPresent();
        assertThat(parentOrigin.get().getOriginalExpression()).isEqualTo("location");
    }

    // --- EvaluationContext: explicit view ---

    @Test
    void resolve_givenExplicitView_evaluationContextIsNonNull() {
        when(triplesMap.getLogicalSource()).thenReturn(logicalView);
        when(triplesMap.getReferenceExpressionSet()).thenReturn(Set.of());

        var result = MappingResolver.resolve(Set.of(triplesMap));

        assertThat(result.get(0).getEvaluationContext()).isNotNull();
    }

    @Test
    void resolve_givenExplicitView_projectedFieldsMatchReferenceExpressionSet() {
        when(triplesMap.getLogicalSource()).thenReturn(logicalView);
        when(triplesMap.getReferenceExpressionSet()).thenReturn(Set.of("name", "age"));

        var result = MappingResolver.resolve(Set.of(triplesMap));

        assertThat(result.get(0).getEvaluationContext().getProjectedFields()).isEqualTo(Set.of("name", "age"));
    }

    @Test
    void resolve_givenExplicitViewWithNoReferences_projectedFieldsAreEmpty() {
        when(triplesMap.getLogicalSource()).thenReturn(logicalView);
        when(triplesMap.getReferenceExpressionSet()).thenReturn(Set.of());

        var result = MappingResolver.resolve(Set.of(triplesMap));

        assertThat(result.get(0).getEvaluationContext().getProjectedFields()).isEmpty();
    }

    @Test
    void resolve_givenExplicitView_dedupStrategyIsNone() {
        when(triplesMap.getLogicalSource()).thenReturn(logicalView);
        when(triplesMap.getReferenceExpressionSet()).thenReturn(Set.of());

        var result = MappingResolver.resolve(Set.of(triplesMap));

        assertThat(result.get(0).getEvaluationContext().getDedupStrategy())
                .isInstanceOf(DedupStrategy.none().getClass());
    }

    @Test
    void resolve_givenExplicitView_limitIsEmpty() {
        when(triplesMap.getLogicalSource()).thenReturn(logicalView);
        when(triplesMap.getReferenceExpressionSet()).thenReturn(Set.of());

        var result = MappingResolver.resolve(Set.of(triplesMap));

        assertThat(result.get(0).getEvaluationContext().getLimit()).isNotPresent();
    }

    @Test
    void resolve_givenExplicitView_joinWindowDurationIsEmpty() {
        when(triplesMap.getLogicalSource()).thenReturn(logicalView);
        when(triplesMap.getReferenceExpressionSet()).thenReturn(Set.of());

        var result = MappingResolver.resolve(Set.of(triplesMap));

        assertThat(result.get(0).getEvaluationContext().getJoinWindowDuration()).isEmpty();
    }

    @Test
    void resolve_givenExplicitView_joinWindowCountIsEmpty() {
        when(triplesMap.getLogicalSource()).thenReturn(logicalView);
        when(triplesMap.getReferenceExpressionSet()).thenReturn(Set.of());

        var result = MappingResolver.resolve(Set.of(triplesMap));

        assertThat(result.get(0).getEvaluationContext().getJoinWindowCount()).isEmpty();
    }

    // --- EvaluationContext: implicit view ---

    @Test
    void resolve_givenImplicitView_evaluationContextIsNonNull() {
        when(triplesMap.getLogicalSource()).thenReturn(logicalSource);
        when(triplesMap.getReferenceExpressionSet()).thenReturn(Set.of());

        var result = MappingResolver.resolve(Set.of(triplesMap));

        assertThat(result.get(0).getEvaluationContext()).isNotNull();
    }

    @Test
    void resolve_givenImplicitView_projectedFieldsAreEmpty() {
        when(triplesMap.getLogicalSource()).thenReturn(logicalSource);
        when(triplesMap.getReferenceExpressionSet()).thenReturn(Set.of("$.name", "$.age"));

        var result = MappingResolver.resolve(Set.of(triplesMap));

        assertThat(result.get(0).getEvaluationContext().getProjectedFields()).isEmpty();
    }

    @Test
    void resolve_givenImplicitView_dedupStrategyIsNone() {
        when(triplesMap.getLogicalSource()).thenReturn(logicalSource);
        when(triplesMap.getReferenceExpressionSet()).thenReturn(Set.of());

        var result = MappingResolver.resolve(Set.of(triplesMap));

        assertThat(result.get(0).getEvaluationContext().getDedupStrategy())
                .isInstanceOf(DedupStrategy.none().getClass());
    }

    @Test
    void resolve_givenImplicitView_limitIsEmpty() {
        when(triplesMap.getLogicalSource()).thenReturn(logicalSource);
        when(triplesMap.getReferenceExpressionSet()).thenReturn(Set.of());

        var result = MappingResolver.resolve(Set.of(triplesMap));

        assertThat(result.get(0).getEvaluationContext().getLimit()).isNotPresent();
    }

    @Test
    void resolve_givenImplicitView_joinWindowDurationIsEmpty() {
        when(triplesMap.getLogicalSource()).thenReturn(logicalSource);
        when(triplesMap.getReferenceExpressionSet()).thenReturn(Set.of());

        var result = MappingResolver.resolve(Set.of(triplesMap));

        assertThat(result.get(0).getEvaluationContext().getJoinWindowDuration()).isEmpty();
    }

    @Test
    void resolve_givenImplicitView_joinWindowCountIsEmpty() {
        when(triplesMap.getLogicalSource()).thenReturn(logicalSource);
        when(triplesMap.getReferenceExpressionSet()).thenReturn(Set.of());

        var result = MappingResolver.resolve(Set.of(triplesMap));

        assertThat(result.get(0).getEvaluationContext().getJoinWindowCount()).isEmpty();
    }

    // --- FieldOrigin: TermMap association for implicit views ---

    @Test
    void resolve_givenImplicitViewWithSubjectMapReference_fieldOriginCarriesSubjectMapAsTermMap() {
        var subjectMap = mock(SubjectMap.class);
        when(subjectMap.getExpressionMapExpressionSet()).thenReturn(Set.of("$.name"));
        when(subjectMap.getGraphMaps()).thenReturn(Set.of());

        when(triplesMap.getLogicalSource()).thenReturn(logicalSource);
        when(triplesMap.getSubjectMaps()).thenReturn(Set.of(subjectMap));
        when(triplesMap.getPredicateObjectMaps()).thenReturn(Set.of());
        when(triplesMap.getReferenceExpressionSet()).thenReturn(Set.of("$.name"));

        var result = MappingResolver.resolve(Set.of(triplesMap));

        var origin = result.get(0).getFieldOrigin("$.name");
        assertThat(origin).isPresent();
        assertThat(origin.get().getOriginatingTermMap()).isPresent();
        assertThat(origin.get().getOriginatingTermMap()).containsSame(subjectMap);
    }

    @Test
    void resolve_givenImplicitViewWithObjectMapReference_fieldOriginCarriesObjectMapAsTermMap() {
        var subjectMap = mock(SubjectMap.class);
        when(subjectMap.getExpressionMapExpressionSet()).thenReturn(Set.of());
        when(subjectMap.getGraphMaps()).thenReturn(Set.of());

        var objectMap = mock(ObjectMap.class);
        when(objectMap.getExpressionMapExpressionSet()).thenReturn(Set.of("$.age"));

        var pom = mock(PredicateObjectMap.class);
        when(pom.getPredicateMaps()).thenReturn(Set.of());
        when(pom.getObjectMaps()).thenReturn(Set.of(objectMap));
        when(pom.getGraphMaps()).thenReturn(Set.of());

        when(triplesMap.getLogicalSource()).thenReturn(logicalSource);
        when(triplesMap.getSubjectMaps()).thenReturn(Set.of(subjectMap));
        when(triplesMap.getPredicateObjectMaps()).thenReturn(Set.of(pom));
        when(triplesMap.getReferenceExpressionSet()).thenReturn(Set.of("$.age"));

        var result = MappingResolver.resolve(Set.of(triplesMap));

        var origin = result.get(0).getFieldOrigin("$.age");
        assertThat(origin).isPresent();
        assertThat(origin.get().getOriginatingTermMap()).isPresent();
        assertThat(origin.get().getOriginatingTermMap()).containsSame(objectMap);
    }

    @Test
    void resolve_givenExplicitView_fieldOriginHasNoTermMap() {
        when(triplesMap.getLogicalSource()).thenReturn(logicalView);
        when(expressionField.getFieldName()).thenReturn("name");
        when(expressionField.getReference()).thenReturn("$.name");
        when(expressionField.getFields()).thenReturn(Set.of());
        when(logicalView.getFields()).thenReturn(Set.of(expressionField));
        when(triplesMap.getReferenceExpressionSet()).thenReturn(Set.of("name"));

        var result = MappingResolver.resolve(Set.of(triplesMap));

        var origin = result.get(0).getFieldOrigin("name");
        assertThat(origin).isPresent();
        assertThat(origin.get().getOriginatingTermMap()).isNotPresent();
    }

    // --- Limit parameter flow ---

    @Test
    void resolve_givenExplicitViewWithLimit_evaluationContextContainsLimit() {
        when(triplesMap.getLogicalSource()).thenReturn(logicalView);
        when(triplesMap.getReferenceExpressionSet()).thenReturn(Set.of());

        var result = MappingResolver.resolve(Set.of(triplesMap), 100L);

        assertThat(result.get(0).getEvaluationContext().getLimit()).isEqualTo(Optional.of(100L));
    }

    @Test
    void resolve_givenExplicitViewWithNullLimit_evaluationContextLimitIsEmpty() {
        when(triplesMap.getLogicalSource()).thenReturn(logicalView);
        when(triplesMap.getReferenceExpressionSet()).thenReturn(Set.of());

        var result = MappingResolver.resolve(Set.of(triplesMap), null);

        assertThat(result.get(0).getEvaluationContext().getLimit()).isNotPresent();
    }

    @Test
    void resolve_givenImplicitViewWithLimit_evaluationContextContainsLimit() {
        when(triplesMap.getLogicalSource()).thenReturn(logicalSource);
        when(triplesMap.getReferenceExpressionSet()).thenReturn(Set.of());

        var result = MappingResolver.resolve(Set.of(triplesMap), 50L);

        assertThat(result.get(0).getEvaluationContext().getLimit()).isEqualTo(Optional.of(50L));
    }

    @Test
    void resolve_givenImplicitViewWithNullLimit_evaluationContextLimitIsEmpty() {
        when(triplesMap.getLogicalSource()).thenReturn(logicalSource);
        when(triplesMap.getReferenceExpressionSet()).thenReturn(Set.of());

        var result = MappingResolver.resolve(Set.of(triplesMap), null);

        assertThat(result.get(0).getEvaluationContext().getLimit()).isNotPresent();
    }

    @Test
    void resolve_noArgOverload_delegatesToResolveWithNullLimit() {
        when(triplesMap.getLogicalSource()).thenReturn(logicalView);
        when(triplesMap.getReferenceExpressionSet()).thenReturn(Set.of());

        var triplesMaps = Set.of(triplesMap);
        var noArgResult = MappingResolver.resolve(triplesMaps);
        var nullLimitResult = MappingResolver.resolve(triplesMaps, null);

        assertThat(noArgResult).hasSameSizeAs(nullLimitResult);
        assertThat(noArgResult.get(0).getEvaluationContext().getLimit())
                .isEqualTo(nullLimitResult.get(0).getEvaluationContext().getLimit());
    }

    // --- View decomposition ---

    @Nested
    class ViewDecompositionTests {

        @Test
        void resolve_givenDecomposableView_returnsMultipleResolvedMappings() {
            // PK on {id, studentId}, FK on {studentId} -> parent view
            // Join from parent view gives us studentName
            // POM1 uses "name" (determined by full PK)
            // POM2 uses "studentName" (determined by FK subset {studentId})
            var idField = mockField("id");
            var studentIdField = mockField("studentId");
            var nameField = mockField("name");

            var pk = mock(PrimaryKeyAnnotation.class);
            when(pk.getOnFields()).thenReturn(List.of(idField, studentIdField));

            var parentView = mock(LogicalView.class);
            var joinField = mockExpressionField("studentName");
            var join = mock(LogicalViewJoin.class);
            lenient().when(join.getParentLogicalView()).thenReturn(parentView);
            lenient().when(join.getFields()).thenReturn(Set.of(joinField));

            var fk = mock(ForeignKeyAnnotation.class);
            lenient().when(fk.getOnFields()).thenReturn(List.of(studentIdField));
            lenient().when(fk.getTargetView()).thenReturn(parentView);
            linkOnKey(join, fk, "studentId");

            var view = mockLogicalViewForDecomposition(
                    Set.of(idField, studentIdField, nameField), Set.of(pk, fk), Set.of(join));

            var pom1 = mockPom(Set.of("name"), false);
            var pom2 = mockPom(Set.of("studentName"), false);

            var tm = mockTriplesMapForDecomposition(
                    view,
                    Set.of(pom1, pom2),
                    Set.of("id", "studentId"),
                    Set.of("id", "studentId", "name", "studentName"));

            var result = MappingResolver.resolve(Set.of(tm));

            // Should produce 2 resolved mappings due to different determinants
            assertThat(result).hasSize(2);

            // Exactly one emits class triples
            var classTripleCount =
                    result.stream().filter(ResolvedMapping::emitsClassTriples).count();
            assertThat(classTripleCount).isEqualTo(1L);

            // Each has different non-empty activePredicateObjectMaps
            for (var mapping : result) {
                assertThat(mapping.getActivePredicateObjectMaps())
                        .as("activePredicateObjectMaps must not be empty")
                        .isNotEmpty();
            }
            assertThat(result.get(0).getActivePredicateObjectMaps())
                    .as("activePredicateObjectMaps must differ across sub-groups")
                    .isNotEqualTo(result.get(1).getActivePredicateObjectMaps());

            // Each has different projectedFields in its EvaluationContext
            assertThat(result.get(0).getEvaluationContext().getProjectedFields())
                    .as("projectedFields must differ across sub-groups")
                    .isNotEqualTo(result.get(1).getEvaluationContext().getProjectedFields());
        }

        private ExpressionField mockExpressionField(String fieldName) {
            var field = mock(ExpressionField.class);
            lenient().when(field.getFieldName()).thenReturn(fieldName);
            lenient().when(field.getFields()).thenReturn(Set.of());
            return field;
        }

        private Field mockField(String fieldName) {
            var field = mock(Field.class);
            lenient().when(field.getFieldName()).thenReturn(fieldName);
            lenient().when(field.getFields()).thenReturn(Set.of());
            return field;
        }

        private PredicateObjectMap mockPom(Set<String> referenceExpressions, boolean hasJoinCondition) {
            var pom = mock(PredicateObjectMap.class);
            lenient().when(pom.getReferenceExpressionSet()).thenReturn(referenceExpressions);
            lenient().when(pom.getPredicateMaps()).thenReturn(Set.of());
            lenient().when(pom.getGraphMaps()).thenReturn(Set.of());

            if (hasJoinCondition) {
                var joinCondition = mock(Join.class);
                var refObjectMap = mock(RefObjectMap.class);
                lenient().when(refObjectMap.getJoinConditions()).thenReturn(Set.of(joinCondition));
                lenient().when(pom.getObjectMaps()).thenReturn(Set.of(refObjectMap));
            } else {
                lenient().when(pom.getObjectMaps()).thenReturn(Set.of());
            }

            return pom;
        }

        private LogicalView mockLogicalViewForDecomposition(
                Set<Field> fields, Set<? extends StructuralAnnotation> annotations, Set<LogicalViewJoin> leftJoins) {
            var view = mock(LogicalView.class);
            lenient().when(view.getViewOn()).thenReturn(logicalSource);
            lenient().when(view.getFields()).thenReturn(fields);
            @SuppressWarnings("unchecked")
            var typedAnnotations = (Set<StructuralAnnotation>) annotations;
            lenient().when(view.getStructuralAnnotations()).thenReturn(typedAnnotations);
            lenient().when(view.getLeftJoins()).thenReturn(leftJoins);
            lenient().when(view.getInnerJoins()).thenReturn(Set.of());
            return view;
        }

        private TriplesMap mockTriplesMapForDecomposition(
                LogicalView view,
                Set<PredicateObjectMap> poms,
                Set<String> subjectExpressions,
                Set<String> allExpressions) {
            var tm = mock(TriplesMap.class);
            lenient().when(tm.getLogicalSource()).thenReturn(view);
            lenient().when(tm.getPredicateObjectMaps()).thenReturn(poms);
            lenient().when(tm.getReferenceExpressionSet()).thenReturn(allExpressions);

            var subjectMap = mock(SubjectMap.class);
            lenient().when(subjectMap.getReferenceExpressionSet()).thenReturn(subjectExpressions);
            lenient().when(tm.getSubjectMaps()).thenReturn(Set.of(subjectMap));

            // Set up per-POM reference expression set
            for (var pom : poms) {
                var pomExprs = pom.getReferenceExpressionSet();
                var subjectAndPomExprs = new java.util.LinkedHashSet<>(subjectExpressions);
                subjectAndPomExprs.addAll(pomExprs);
                lenient().when(tm.getReferenceExpressionSet(Set.of(pom))).thenReturn(Set.copyOf(subjectAndPomExprs));
            }

            // Also set up for any combination of POMs (for the single-group case)
            lenient().when(tm.getReferenceExpressionSet(poms)).thenReturn(allExpressions);

            return tm;
        }
    }

    // --- Cycle detection: viewOn cycles ---

    @Test
    void validateViewAndFieldNoCycles_givenViewOnCycle_throwsRuntimeException() {
        var viewA = mock(LogicalView.class);
        var viewB = mock(LogicalView.class);

        when(viewA.getResourceName()).thenReturn("viewA");
        when(viewA.getViewOn()).thenReturn(viewB);
        lenient().when(viewA.getLeftJoins()).thenReturn(Set.of());
        lenient().when(viewA.getInnerJoins()).thenReturn(Set.of());
        lenient().when(viewA.getFields()).thenReturn(Set.of());

        when(viewB.getResourceName()).thenReturn("viewB");
        when(viewB.getViewOn()).thenReturn(viewA);
        lenient().when(viewB.getLeftJoins()).thenReturn(Set.of());
        lenient().when(viewB.getInnerJoins()).thenReturn(Set.of());

        var exception =
                assertThrows(RmlMapperException.class, () -> MappingResolver.validateViewAndFieldNoCycles(viewA));

        assertThat(exception.getMessage()).contains("Cycle detected in logical view structure");
        assertThat(exception.getMessage()).contains("viewA");
        assertThat(exception.getMessage()).contains("viewB");
    }

    // --- Cycle detection: join cycles ---

    @Test
    void validateViewAndFieldNoCycles_givenJoinCycle_throwsRuntimeException() {
        var viewA = mock(LogicalView.class);
        var viewB = mock(LogicalView.class);
        var joinAtoB = mock(LogicalViewJoin.class);
        var joinBtoA = mock(LogicalViewJoin.class);

        when(viewA.getResourceName()).thenReturn("viewA");
        when(viewA.getViewOn()).thenReturn(mock(LogicalSource.class));
        when(viewA.getLeftJoins()).thenReturn(Set.of(joinAtoB));
        when(viewA.getInnerJoins()).thenReturn(Set.of());
        lenient().when(viewA.getFields()).thenReturn(Set.of());

        when(joinAtoB.getParentLogicalView()).thenReturn(viewB);

        when(viewB.getResourceName()).thenReturn("viewB");
        when(viewB.getViewOn()).thenReturn(mock(LogicalSource.class));
        when(viewB.getLeftJoins()).thenReturn(Set.of(joinBtoA));
        lenient().when(viewB.getInnerJoins()).thenReturn(Set.of());

        when(joinBtoA.getParentLogicalView()).thenReturn(viewA);

        var exception =
                assertThrows(RmlMapperException.class, () -> MappingResolver.validateViewAndFieldNoCycles(viewA));

        assertThat(exception.getMessage()).contains("Cycle detected in logical view structure");
        assertThat(exception.getMessage()).contains("viewA");
        assertThat(exception.getMessage()).contains("viewB");
    }

    // --- Cycle detection: self-join cycles ---

    @Test
    void validateViewAndFieldNoCycles_givenSelfJoin_throwsRuntimeException() {
        var view = mock(LogicalView.class);
        var selfJoin = mock(LogicalViewJoin.class);

        when(view.getResourceName()).thenReturn("selfView");
        when(view.getViewOn()).thenReturn(mock(LogicalSource.class));
        when(view.getLeftJoins()).thenReturn(Set.of(selfJoin));
        lenient().when(view.getInnerJoins()).thenReturn(Set.of());
        lenient().when(view.getFields()).thenReturn(Set.of());

        when(selfJoin.getParentLogicalView()).thenReturn(view);

        var exception =
                assertThrows(RmlMapperException.class, () -> MappingResolver.validateViewAndFieldNoCycles(view));

        assertThat(exception.getMessage()).contains("Cycle detected in logical view structure");
        assertThat(exception.getMessage()).contains("selfView");
    }

    // --- Cycle detection: field cycles ---

    @Test
    void validateViewAndFieldNoCycles_givenFieldCycle_throwsRuntimeException() {
        var view = mock(LogicalView.class);
        var field1 = mock(Field.class);
        var field2 = mock(Field.class);

        when(view.getViewOn()).thenReturn(mock(LogicalSource.class));
        when(view.getLeftJoins()).thenReturn(Set.of());
        when(view.getInnerJoins()).thenReturn(Set.of());
        when(view.getFields()).thenReturn(Set.of(field1));

        when(field1.getFieldName()).thenReturn("field1");
        when(field1.getFields()).thenReturn(Set.of(field2));

        when(field2.getFieldName()).thenReturn("field2");
        when(field2.getFields()).thenReturn(Set.of(field1));

        var exception =
                assertThrows(RmlMapperException.class, () -> MappingResolver.validateViewAndFieldNoCycles(view));

        assertThat(exception.getMessage()).contains("Cycle detected in field tree");
        assertThat(exception.getMessage()).contains("field1");
        assertThat(exception.getMessage()).contains("field2");
    }

    // --- Cycle detection: valid view (no cycle) ---

    @Test
    void validateViewAndFieldNoCycles_givenValidView_doesNotThrow() {
        var view = mock(LogicalView.class);
        var field = mock(Field.class);

        when(view.getViewOn()).thenReturn(mock(LogicalSource.class));
        when(view.getLeftJoins()).thenReturn(Set.of());
        when(view.getInnerJoins()).thenReturn(Set.of());
        when(view.getFields()).thenReturn(Set.of(field));

        when(field.getFieldName()).thenReturn("name");
        when(field.getFields()).thenReturn(Set.of());

        assertDoesNotThrow(() -> MappingResolver.validateViewAndFieldNoCycles(view));
    }

    // --- Cycle detection: deep chain without cycle ---

    @Test
    void validateViewAndFieldNoCycles_givenDeepViewOnChainWithoutCycle_doesNotThrow() {
        var viewA = mock(LogicalView.class);
        var viewB = mock(LogicalView.class);
        var viewC = mock(LogicalView.class);

        when(viewA.getResourceName()).thenReturn("viewA");
        when(viewA.getViewOn()).thenReturn(viewB);
        when(viewA.getLeftJoins()).thenReturn(Set.of());
        when(viewA.getInnerJoins()).thenReturn(Set.of());
        when(viewA.getFields()).thenReturn(Set.of());

        when(viewB.getResourceName()).thenReturn("viewB");
        when(viewB.getViewOn()).thenReturn(viewC);
        when(viewB.getLeftJoins()).thenReturn(Set.of());
        when(viewB.getInnerJoins()).thenReturn(Set.of());

        when(viewC.getResourceName()).thenReturn("viewC");
        when(viewC.getViewOn()).thenReturn(mock(LogicalSource.class));
        when(viewC.getLeftJoins()).thenReturn(Set.of());
        when(viewC.getInnerJoins()).thenReturn(Set.of());

        assertDoesNotThrow(() -> MappingResolver.validateViewAndFieldNoCycles(viewA));
    }

    @Test
    void validateViewAndFieldNoCycles_givenDeepFieldTreeWithoutCycle_doesNotThrow() {
        var view = mock(LogicalView.class);
        var parent = mock(Field.class);
        var child = mock(Field.class);
        var grandchild = mock(Field.class);

        when(view.getViewOn()).thenReturn(mock(LogicalSource.class));
        when(view.getLeftJoins()).thenReturn(Set.of());
        when(view.getInnerJoins()).thenReturn(Set.of());
        when(view.getFields()).thenReturn(Set.of(parent));

        when(parent.getFieldName()).thenReturn("parent");
        when(parent.getFields()).thenReturn(Set.of(child));

        when(child.getFieldName()).thenReturn("child");
        when(child.getFields()).thenReturn(Set.of(grandchild));

        when(grandchild.getFieldName()).thenReturn("grandchild");
        when(grandchild.getFields()).thenReturn(Set.of());

        assertDoesNotThrow(() -> MappingResolver.validateViewAndFieldNoCycles(view));
    }

    // --- Name collision detection ---

    @Test
    void validateNoNameCollisions_givenDuplicateFieldsOnSameParent_throws() {
        var view = mock(LogicalView.class);
        var field1 = mock(Field.class);
        var field2 = mock(Field.class);

        when(view.getResourceName()).thenReturn("testView");
        when(field1.getFieldName()).thenReturn("name");
        lenient().when(field1.getFields()).thenReturn(Set.of());
        when(field2.getFieldName()).thenReturn("name");
        lenient().when(field2.getFields()).thenReturn(Set.of());
        when(view.getFields()).thenReturn(Set.of(field1, field2));
        lenient().when(view.getLeftJoins()).thenReturn(Set.of());
        lenient().when(view.getInnerJoins()).thenReturn(Set.of());

        var exception = assertThrows(RmlMapperException.class, () -> MappingResolver.validateNoNameCollisions(view));

        assertThat(exception.getMessage()).contains("collision");
        assertThat(exception.getMessage()).contains("name");
    }

    @Test
    void validateNoNameCollisions_givenJoinFieldCollidesWithBaseField_throws() {
        var view = mock(LogicalView.class);
        var baseField = mock(Field.class);
        var joinField = mock(ExpressionField.class);
        var join = mock(LogicalViewJoin.class);

        when(view.getResourceName()).thenReturn("csvView");
        when(baseField.getFieldName()).thenReturn("name");
        when(baseField.getFields()).thenReturn(Set.of());
        when(view.getFields()).thenReturn(Set.of(baseField));
        when(joinField.getFieldName()).thenReturn("name");
        when(join.getFields()).thenReturn(Set.of(joinField));
        when(view.getLeftJoins()).thenReturn(Set.of(join));
        when(view.getInnerJoins()).thenReturn(Set.of());

        var exception = assertThrows(RmlMapperException.class, () -> MappingResolver.validateNoNameCollisions(view));

        assertThat(exception.getMessage()).contains("collision");
        assertThat(exception.getMessage()).contains("name");
    }

    @Test
    void validateNoNameCollisions_givenCrossJoinCollision_throws() {
        var view = mock(LogicalView.class);
        var baseField = mock(Field.class);
        var joinField1 = mock(ExpressionField.class);
        var joinField2 = mock(ExpressionField.class);
        var join1 = mock(LogicalViewJoin.class);
        var join2 = mock(LogicalViewJoin.class);

        when(view.getResourceName()).thenReturn("csvView");
        when(baseField.getFieldName()).thenReturn("id");
        when(baseField.getFields()).thenReturn(Set.of());
        when(view.getFields()).thenReturn(Set.of(baseField));
        when(joinField1.getFieldName()).thenReturn("item");
        when(join1.getFields()).thenReturn(Set.of(joinField1));
        when(joinField2.getFieldName()).thenReturn("item");
        when(join2.getFields()).thenReturn(Set.of(joinField2));
        when(view.getLeftJoins()).thenReturn(Set.of(join1, join2));
        when(view.getInnerJoins()).thenReturn(Set.of());

        var exception = assertThrows(RmlMapperException.class, () -> MappingResolver.validateNoNameCollisions(view));

        assertThat(exception.getMessage()).contains("collision");
        assertThat(exception.getMessage()).contains("item");
    }

    @Test
    void validateNoNameCollisions_givenNestedDuplicates_throws() {
        var view = mock(LogicalView.class);
        var parent1 = mock(Field.class);
        var parent2 = mock(Field.class);
        var child1 = mock(Field.class);
        var child2 = mock(Field.class);

        when(view.getResourceName()).thenReturn("testView");
        when(parent1.getFieldName()).thenReturn("parent");
        lenient().when(child1.getFieldName()).thenReturn("child");
        lenient().when(child1.getFields()).thenReturn(Set.of());
        lenient().when(parent1.getFields()).thenReturn(Set.of(child1));

        when(parent2.getFieldName()).thenReturn("parent");
        lenient().when(child2.getFieldName()).thenReturn("child");
        lenient().when(child2.getFields()).thenReturn(Set.of());
        lenient().when(parent2.getFields()).thenReturn(Set.of(child2));

        when(view.getFields()).thenReturn(Set.of(parent1, parent2));
        lenient().when(view.getLeftJoins()).thenReturn(Set.of());
        lenient().when(view.getInnerJoins()).thenReturn(Set.of());

        var exception = assertThrows(RmlMapperException.class, () -> MappingResolver.validateNoNameCollisions(view));

        assertThat(exception.getMessage()).contains("collision");
        // Should detect duplicate at "parent" level already
        assertThat(exception.getMessage()).contains("parent");
    }

    @Test
    void validateNoNameCollisions_givenDuplicateChildrenUnderSameParent_throws() {
        var view = mock(LogicalView.class);
        var parent = mock(Field.class);
        var child1 = mock(Field.class);
        var child2 = mock(Field.class);

        when(view.getResourceName()).thenReturn("testView");
        when(parent.getFieldName()).thenReturn("address");
        when(child1.getFieldName()).thenReturn("street");
        lenient().when(child1.getFields()).thenReturn(Set.of());
        when(child2.getFieldName()).thenReturn("street");
        lenient().when(child2.getFields()).thenReturn(Set.of());
        when(parent.getFields()).thenReturn(Set.of(child1, child2));
        when(view.getFields()).thenReturn(Set.of(parent));
        lenient().when(view.getLeftJoins()).thenReturn(Set.of());
        lenient().when(view.getInnerJoins()).thenReturn(Set.of());

        var exception = assertThrows(RmlMapperException.class, () -> MappingResolver.validateNoNameCollisions(view));

        assertThat(exception.getMessage()).contains("collision");
        assertThat(exception.getMessage()).contains("address.street");
    }

    @Test
    void validateNoNameCollisions_givenInnerJoinFieldCollidesWithBaseField_throws() {
        var view = mock(LogicalView.class);
        var baseField = mock(Field.class);
        var joinField = mock(ExpressionField.class);
        var join = mock(LogicalViewJoin.class);

        when(view.getResourceName()).thenReturn("testView");
        when(baseField.getFieldName()).thenReturn("name");
        when(baseField.getFields()).thenReturn(Set.of());
        when(view.getFields()).thenReturn(Set.of(baseField));
        when(joinField.getFieldName()).thenReturn("name");
        when(join.getFields()).thenReturn(Set.of(joinField));
        when(view.getLeftJoins()).thenReturn(Set.of());
        when(view.getInnerJoins()).thenReturn(Set.of(join));

        var exception = assertThrows(RmlMapperException.class, () -> MappingResolver.validateNoNameCollisions(view));

        assertThat(exception.getMessage()).contains("collision");
        assertThat(exception.getMessage()).contains("name");
    }

    @Test
    void validateNoNameCollisions_givenUniqueFields_doesNotThrow() {
        var view = mock(LogicalView.class);
        var field1 = mock(Field.class);
        var field2 = mock(Field.class);

        when(field1.getFieldName()).thenReturn("name");
        when(field1.getFields()).thenReturn(Set.of());
        when(field2.getFieldName()).thenReturn("age");
        when(field2.getFields()).thenReturn(Set.of());
        when(view.getFields()).thenReturn(Set.of(field1, field2));
        when(view.getLeftJoins()).thenReturn(Set.of());
        when(view.getInnerJoins()).thenReturn(Set.of());

        assertDoesNotThrow(() -> MappingResolver.validateNoNameCollisions(view));
    }

    @Test
    void validateNoNameCollisions_givenJoinFieldsUniqueFromBaseFields_doesNotThrow() {
        var view = mock(LogicalView.class);
        var baseField = mock(Field.class);
        var joinField = mock(ExpressionField.class);
        var join = mock(LogicalViewJoin.class);

        when(baseField.getFieldName()).thenReturn("name");
        when(baseField.getFields()).thenReturn(Set.of());
        when(view.getFields()).thenReturn(Set.of(baseField));
        when(joinField.getFieldName()).thenReturn("familyName");
        when(join.getFields()).thenReturn(Set.of(joinField));
        when(view.getLeftJoins()).thenReturn(Set.of(join));
        when(view.getInnerJoins()).thenReturn(Set.of());

        assertDoesNotThrow(() -> MappingResolver.validateNoNameCollisions(view));
    }

    // --- Cycle detection: inner join cycle ---

    @Test
    void validateViewAndFieldNoCycles_givenInnerJoinCycle_throwsRuntimeException() {
        var viewA = mock(LogicalView.class);
        var viewB = mock(LogicalView.class);
        var innerJoin = mock(LogicalViewJoin.class);

        when(viewA.getResourceName()).thenReturn("viewA");
        when(viewA.getViewOn()).thenReturn(mock(LogicalSource.class));
        when(viewA.getLeftJoins()).thenReturn(Set.of());
        when(viewA.getInnerJoins()).thenReturn(Set.of(innerJoin));
        lenient().when(viewA.getFields()).thenReturn(Set.of());

        when(innerJoin.getParentLogicalView()).thenReturn(viewB);

        when(viewB.getResourceName()).thenReturn("viewB");
        when(viewB.getViewOn()).thenReturn(viewA);
        lenient().when(viewB.getLeftJoins()).thenReturn(Set.of());
        lenient().when(viewB.getInnerJoins()).thenReturn(Set.of());

        var exception =
                assertThrows(RmlMapperException.class, () -> MappingResolver.validateViewAndFieldNoCycles(viewA));

        assertThat(exception.getMessage()).contains("Cycle detected in logical view structure");
    }

    // --- Dedup strategy selection ---

    @Nested
    class DedupStrategySelectionTests {

        @Test
        void selectDedupStrategy_givenNoAnnotations_returnsNone() {
            var view = mock(LogicalView.class);
            when(view.getStructuralAnnotations()).thenReturn(Set.of());

            var result = MappingResolver.selectDedupStrategy(view, Set.of("name"));

            assertThat(result).isInstanceOf(DedupStrategy.none().getClass());
        }

        @Test
        void selectDedupStrategy_givenNullAnnotations_returnsNone() {
            var view = mock(LogicalView.class);
            when(view.getStructuralAnnotations()).thenReturn(null);

            var result = MappingResolver.selectDedupStrategy(view, Set.of("name"));

            assertThat(result).isInstanceOf(DedupStrategy.none().getClass());
        }

        @Test
        void selectDedupStrategy_givenPkCoveringProjectedFields_returnsNone() {
            var view = mock(LogicalView.class);
            var pk = mock(PrimaryKeyAnnotation.class);
            var idField = mock(Field.class);
            when(idField.getFieldName()).thenReturn("id");
            when(pk.getOnFields()).thenReturn(List.of(idField));
            when(view.getStructuralAnnotations()).thenReturn(Set.of(pk));

            var result = MappingResolver.selectDedupStrategy(view, Set.of("id", "name"));

            assertThat(result).isInstanceOf(DedupStrategy.none().getClass());
        }

        @Test
        void selectDedupStrategy_givenPkNotCoveringProjectedFields_returnsExact() {
            var view = mock(LogicalView.class);
            var pk = mock(PrimaryKeyAnnotation.class);
            var idField = mock(Field.class);
            when(idField.getFieldName()).thenReturn("id");
            when(pk.getOnFields()).thenReturn(List.of(idField));
            when(view.getStructuralAnnotations()).thenReturn(Set.of(pk));

            var result = MappingResolver.selectDedupStrategy(view, Set.of("name"));

            assertThat(result).isInstanceOf(DedupStrategy.exact().getClass());
        }

        @Test
        void selectDedupStrategy_givenEmptyProjectedFieldsWithPk_returnsNone() {
            var view = mock(LogicalView.class);
            var pk = mock(PrimaryKeyAnnotation.class);
            var idField = mock(Field.class);
            when(idField.getFieldName()).thenReturn("id");
            when(pk.getOnFields()).thenReturn(List.of(idField));
            when(view.getStructuralAnnotations()).thenReturn(Set.of(pk));

            var result = MappingResolver.selectDedupStrategy(view, Set.of());

            assertThat(result).isInstanceOf(DedupStrategy.none().getClass());
        }

        @Test
        void selectDedupStrategy_givenUniquePlusNotNullCoveringProjectedFields_returnsNone() {
            var view = mock(LogicalView.class);
            var unique = mock(UniqueAnnotation.class);
            var notNull = mock(NotNullAnnotation.class);
            var emailField = mock(Field.class);
            when(emailField.getFieldName()).thenReturn("email");
            when(unique.getOnFields()).thenReturn(List.of(emailField));
            when(notNull.getOnFields()).thenReturn(List.of(emailField));
            when(view.getStructuralAnnotations()).thenReturn(Set.of(unique, notNull));

            var result = MappingResolver.selectDedupStrategy(view, Set.of("email", "name"));

            assertThat(result).isInstanceOf(DedupStrategy.none().getClass());
        }

        @Test
        void selectDedupStrategy_givenUniqueWithoutNotNull_returnsExact() {
            var view = mock(LogicalView.class);
            var unique = mock(UniqueAnnotation.class);
            var emailField = mock(Field.class);
            when(emailField.getFieldName()).thenReturn("email");
            when(unique.getOnFields()).thenReturn(List.of(emailField));
            when(view.getStructuralAnnotations()).thenReturn(Set.of(unique));

            var result = MappingResolver.selectDedupStrategy(view, Set.of("email", "name"));

            assertThat(result).isInstanceOf(DedupStrategy.exact().getClass());
        }

        @Test
        void selectDedupStrategy_givenOnlyIriSafeAnnotation_returnsExact() {
            var view = mock(LogicalView.class);
            var iriSafe = mock(IriSafeAnnotation.class);
            when(view.getStructuralAnnotations()).thenReturn(Set.of(iriSafe));

            var result = MappingResolver.selectDedupStrategy(view, Set.of("name"));

            assertThat(result).isInstanceOf(DedupStrategy.exact().getClass());
        }

        @Test
        void resolve_givenExplicitViewWithPkAnnotation_dedupStrategyIsNone() {
            var pk = mock(PrimaryKeyAnnotation.class);
            var idField = mock(Field.class);
            when(idField.getFieldName()).thenReturn("id");
            when(pk.getOnFields()).thenReturn(List.of(idField));

            when(logicalView.getStructuralAnnotations()).thenReturn(Set.of(pk));
            when(triplesMap.getLogicalSource()).thenReturn(logicalView);
            when(triplesMap.getReferenceExpressionSet()).thenReturn(Set.of("id", "name"));

            var result = MappingResolver.resolve(Set.of(triplesMap));

            assertThat(result.get(0).getEvaluationContext().getDedupStrategy())
                    .isInstanceOf(DedupStrategy.none().getClass());
        }

        @Test
        void resolve_givenExplicitViewWithoutCoveringAnnotation_dedupStrategyIsExact() {
            var pk = mock(PrimaryKeyAnnotation.class);
            var idField = mock(Field.class);
            when(idField.getFieldName()).thenReturn("id");
            when(pk.getOnFields()).thenReturn(List.of(idField));

            when(logicalView.getStructuralAnnotations()).thenReturn(Set.of(pk));
            when(triplesMap.getLogicalSource()).thenReturn(logicalView);
            when(triplesMap.getReferenceExpressionSet()).thenReturn(Set.of("name"));

            var result = MappingResolver.resolve(Set.of(triplesMap));

            assertThat(result.get(0).getEvaluationContext().getDedupStrategy())
                    .isInstanceOf(DedupStrategy.exact().getClass());
        }

        @Test
        void selectDedupStrategy_givenPkWithEmptyOnFields_returnsExact() {
            var view = mock(LogicalView.class);
            var pk = mock(PrimaryKeyAnnotation.class);
            when(pk.getOnFields()).thenReturn(List.of());
            when(view.getStructuralAnnotations()).thenReturn(Set.of(pk));

            var result = MappingResolver.selectDedupStrategy(view, Set.of("id"));

            assertThat(result).isInstanceOf(DedupStrategy.exact().getClass());
        }

        @Test
        void selectDedupStrategy_givenUniqueWithEmptyOnFields_returnsExact() {
            var view = mock(LogicalView.class);
            var unique = mock(UniqueAnnotation.class);
            var notNull = mock(NotNullAnnotation.class);
            when(unique.getOnFields()).thenReturn(List.of());
            when(notNull.getOnFields()).thenReturn(List.of());
            when(view.getStructuralAnnotations()).thenReturn(Set.of(unique, notNull));

            var result = MappingResolver.selectDedupStrategy(view, Set.of("email"));

            assertThat(result).isInstanceOf(DedupStrategy.exact().getClass());
        }

        @Test
        void selectDedupStrategy_givenPkWithNullOnFields_returnsExact() {
            var view = mock(LogicalView.class);
            var pk = mock(PrimaryKeyAnnotation.class);
            when(pk.getOnFields()).thenReturn(null);
            when(view.getStructuralAnnotations()).thenReturn(Set.of(pk));

            var result = MappingResolver.selectDedupStrategy(view, Set.of("id"));

            assertThat(result).isInstanceOf(DedupStrategy.exact().getClass());
        }

        @Test
        void selectDedupStrategy_givenUniqueWithPartialNotNullCoverage_returnsExact() {
            var view = mock(LogicalView.class);
            var unique = mock(UniqueAnnotation.class);
            var notNull = mock(NotNullAnnotation.class);
            var emailField = mock(Field.class);
            var usernameField = mock(Field.class);
            when(emailField.getFieldName()).thenReturn("email");
            when(usernameField.getFieldName()).thenReturn("username");
            when(unique.getOnFields()).thenReturn(List.of(emailField, usernameField));
            when(notNull.getOnFields()).thenReturn(List.of(emailField));
            when(view.getStructuralAnnotations()).thenReturn(Set.of(unique, notNull));

            var result = MappingResolver.selectDedupStrategy(view, Set.of("email", "username", "name"));

            assertThat(result).isInstanceOf(DedupStrategy.exact().getClass());
        }

        @Test
        void selectDedupStrategy_givenUniqueNotCoveringProjectedFields_returnsExact() {
            var view = mock(LogicalView.class);
            var unique = mock(UniqueAnnotation.class);
            var notNull = mock(NotNullAnnotation.class);
            var emailField = mock(Field.class);
            when(emailField.getFieldName()).thenReturn("email");
            when(unique.getOnFields()).thenReturn(List.of(emailField));
            when(notNull.getOnFields()).thenReturn(List.of(emailField));
            when(view.getStructuralAnnotations()).thenReturn(Set.of(unique, notNull));

            var result = MappingResolver.selectDedupStrategy(view, Set.of("name", "age"));

            assertThat(result).isInstanceOf(DedupStrategy.exact().getClass());
        }

        @Test
        void selectDedupStrategy_givenNotNullOnAllProjected_returnsSimpleEquality() {
            var view = mock(LogicalView.class);
            var notNull = mock(NotNullAnnotation.class);
            var nameField = mock(Field.class);
            var ageField = mock(Field.class);
            when(nameField.getFieldName()).thenReturn("name");
            when(ageField.getFieldName()).thenReturn("age");
            when(notNull.getOnFields()).thenReturn(List.of(nameField, ageField));
            var iriSafe = mock(IriSafeAnnotation.class);
            when(view.getStructuralAnnotations()).thenReturn(Set.of(notNull, iriSafe));

            var result = MappingResolver.selectDedupStrategy(view, Set.of("name", "age"));

            assertThat(result).isInstanceOf(DedupStrategy.simpleEquality().getClass());
        }

        @Test
        void selectDedupStrategy_givenNotNullPartialCoverage_returnsExact() {
            var view = mock(LogicalView.class);
            var notNull = mock(NotNullAnnotation.class);
            var nameField = mock(Field.class);
            when(nameField.getFieldName()).thenReturn("name");
            when(notNull.getOnFields()).thenReturn(List.of(nameField));
            var iriSafe = mock(IriSafeAnnotation.class);
            when(view.getStructuralAnnotations()).thenReturn(Set.of(notNull, iriSafe));

            var result = MappingResolver.selectDedupStrategy(view, Set.of("name", "age"));

            assertThat(result).isInstanceOf(DedupStrategy.exact().getClass());
        }

        @Test
        void selectDedupStrategy_givenFkOnOtherFieldThanJoin_returnsExact() {
            var view = mock(LogicalView.class);
            var parentView = mock(LogicalView.class);

            var pk = mock(PrimaryKeyAnnotation.class);
            var idField = mock(Field.class);
            lenient().when(idField.getFieldName()).thenReturn("id");
            lenient().when(pk.getOnFields()).thenReturn(List.of(idField));

            var fk = mock(ForeignKeyAnnotation.class);
            lenient().when(fk.getTargetView()).thenReturn(parentView);
            when(view.getStructuralAnnotations()).thenReturn(Set.of(pk, fk));

            var join = mock(LogicalViewJoin.class);
            lenient().when(join.getParentLogicalView()).thenReturn(parentView);
            var joinField = mock(ExpressionField.class);
            lenient().when(joinField.getFieldName()).thenReturn("parentName");
            lenient().when(join.getFields()).thenReturn(Set.of(joinField));
            // The key is declared on parentId, but the join to the same parent is on altParentId
            var fkField = mock(Field.class);
            lenient().when(fkField.getFieldName()).thenReturn("parentId");
            lenient().when(fk.getOnFields()).thenReturn(List.of(fkField));
            linkOnKey(join, fk, "altParentId");

            lenient().when(view.getLeftJoins()).thenReturn(Set.of(join));
            lenient().when(view.getInnerJoins()).thenReturn(null);

            // The key does not cover the join, so parentName is not stripped and the PK on id does
            // not cover the projection: dedup must stay
            var result = MappingResolver.selectDedupStrategy(view, Set.of("parentName"));

            assertThat(result).isInstanceOf(DedupStrategy.exact().getClass());
        }

        @Test
        void selectDedupStrategy_givenFkJoinAndPkOnOwnFields_returnsNone() {
            var view = mock(LogicalView.class);
            var parentView = mock(LogicalView.class);

            // PK on own field "id" — but "id" is NOT in projected set
            var pk = mock(PrimaryKeyAnnotation.class);
            var idField = mock(Field.class);
            lenient().when(idField.getFieldName()).thenReturn("id");
            when(pk.getOnFields()).thenReturn(List.of(idField));

            // FK referencing parentView
            var fk = mock(ForeignKeyAnnotation.class);
            lenient().when(fk.getTargetView()).thenReturn(parentView);

            when(view.getStructuralAnnotations()).thenReturn(Set.of(pk, fk));

            // Join with parentView contributing "parentName" data field
            var join = mock(LogicalViewJoin.class);
            lenient().when(join.getParentLogicalView()).thenReturn(parentView);
            linkOnKey(join, fk, "parentId");
            var joinField = mock(ExpressionField.class);
            when(joinField.getFieldName()).thenReturn("parentName");
            lenient().when(join.getFields()).thenReturn(Set.of(joinField));

            when(view.getLeftJoins()).thenReturn(Set.of(join));
            lenient().when(view.getInnerJoins()).thenReturn(null);

            // Projected: only "parentName" — PK(id) fails because "id" not projected
            // FK strips "parentName" → effective is empty → none()
            var result = MappingResolver.selectDedupStrategy(view, Set.of("parentName"));

            assertThat(result).isInstanceOf(DedupStrategy.none().getClass());
        }

        @Test
        void selectDedupStrategy_givenFkJoinButNoOwnFieldCoverage_returnsExact() {
            var view = mock(LogicalView.class);
            var parentView = mock(LogicalView.class);

            // No PK or Unique covering own fields — only FK + IriSafe
            var fk = mock(ForeignKeyAnnotation.class);
            lenient().when(fk.getTargetView()).thenReturn(parentView);
            var iriSafe = mock(IriSafeAnnotation.class);
            when(view.getStructuralAnnotations()).thenReturn(Set.of(fk, iriSafe));

            var join = mock(LogicalViewJoin.class);
            lenient().when(join.getParentLogicalView()).thenReturn(parentView);
            linkOnKey(join, fk, "parentId");
            var joinField = mock(ExpressionField.class);
            when(joinField.getFieldName()).thenReturn("parentName");
            lenient().when(join.getFields()).thenReturn(Set.of(joinField));

            when(view.getLeftJoins()).thenReturn(Set.of(join));
            lenient().when(view.getInnerJoins()).thenReturn(null);

            // FK strips "parentName" → effective is {"ownField"}, but no PK/Unique covers it
            var result = MappingResolver.selectDedupStrategy(view, Set.of("ownField", "parentName"));

            assertThat(result).isInstanceOf(DedupStrategy.exact().getClass());
        }
    }

    // --- Self-join elimination ---

    @Nested
    class SelfJoinEliminationTests {

        @Test
        void eliminateSelfJoins_givenSameSourcePkAndIdentityConditions_eliminatesJoin() {
            var sharedSource = mock(LogicalSource.class);

            // Child fields: id → $.id, name → $.name
            var childIdField = mock(ExpressionField.class);
            when(childIdField.getFieldName()).thenReturn("id");
            when(childIdField.getReference()).thenReturn("$.id");

            var childNameField = mock(ExpressionField.class);
            when(childNameField.getFieldName()).thenReturn("name");
            lenient().when(childNameField.getReference()).thenReturn("$.name");

            // Parent fields: id → $.id, age → $.age
            var parentIdField = mock(ExpressionField.class);
            when(parentIdField.getFieldName()).thenReturn("id");
            when(parentIdField.getReference()).thenReturn("$.id");

            var parentAgeField = mock(ExpressionField.class);
            when(parentAgeField.getFieldName()).thenReturn("age");
            when(parentAgeField.getReference()).thenReturn("$.age");

            // PK on parent covering "id"
            var pk = mock(PrimaryKeyAnnotation.class);
            var pkField = mock(Field.class);
            when(pkField.getFieldName()).thenReturn("id");
            when(pk.getOnFields()).thenReturn(List.of(pkField));

            // Parent view
            var parentView = mock(LogicalView.class);
            when(parentView.getViewOn()).thenReturn(sharedSource);
            when(parentView.getFields()).thenReturn(Set.of(parentIdField, parentAgeField));
            when(parentView.getStructuralAnnotations()).thenReturn(Set.of(pk));

            // Join condition: child("id") = parent("id")
            var childMap = mock(ChildMap.class);
            when(childMap.getReference()).thenReturn("id");
            var parentMap = mock(ParentMap.class);
            when(parentMap.getReference()).thenReturn("id");
            var joinCondition = mock(Join.class);
            when(joinCondition.getChildMap()).thenReturn(childMap);
            when(joinCondition.getParentMap()).thenReturn(parentMap);

            // Join data field: "parentAge" referencing "age" on parent
            var joinDataField = mock(ExpressionField.class);
            when(joinDataField.getFieldName()).thenReturn("parentAge");
            when(joinDataField.getReference()).thenReturn("age");

            // LogicalViewJoin
            var join = mock(LogicalViewJoin.class);
            when(join.getParentLogicalView()).thenReturn(parentView);
            when(join.getJoinConditions()).thenReturn(Set.of(joinCondition));
            when(join.getFields()).thenReturn(Set.of(joinDataField));

            // Child view
            var childView = mock(LogicalView.class);
            when(childView.getViewOn()).thenReturn(sharedSource);
            when(childView.getFields()).thenReturn(Set.of(childIdField, childNameField));
            when(childView.getLeftJoins()).thenReturn(Set.of(join));
            when(childView.getInnerJoins()).thenReturn(Set.of());
            when(childView.getStructuralAnnotations()).thenReturn(Set.of());

            var result = MappingResolver.eliminateSelfJoins(childView);

            assertThat(nullSafe(result.getLeftJoins())).isEmpty();
            assertThat(result.getFields()).hasSize(3);

            var inlinedField = result.getFields().stream()
                    .filter(f -> f.getFieldName().equals("parentAge"))
                    .findFirst();
            assertThat(inlinedField).isPresent();
            assertThat(((ExpressionField) inlinedField.get()).getReference()).isEqualTo("$.age");
        }

        @Test
        void eliminateSelfJoins_givenDifferentSources_preservesJoin() {
            var source1 = mock(LogicalSource.class);
            var source2 = mock(LogicalSource.class);

            var childIdField = mock(ExpressionField.class);
            when(childIdField.getFieldName()).thenReturn("id");
            lenient().when(childIdField.getReference()).thenReturn("$.id");

            var parentIdField = mock(ExpressionField.class);
            lenient().when(parentIdField.getFieldName()).thenReturn("id");
            lenient().when(parentIdField.getReference()).thenReturn("$.id");

            var parentView = mock(LogicalView.class);
            when(parentView.getViewOn()).thenReturn(source2);
            lenient().when(parentView.getFields()).thenReturn(Set.of(parentIdField));
            lenient().when(parentView.getStructuralAnnotations()).thenReturn(Set.of());

            var childMap = mock(ChildMap.class);
            lenient().when(childMap.getReference()).thenReturn("id");
            var parentMap = mock(ParentMap.class);
            lenient().when(parentMap.getReference()).thenReturn("id");
            var joinCondition = mock(Join.class);
            lenient().when(joinCondition.getChildMap()).thenReturn(childMap);
            lenient().when(joinCondition.getParentMap()).thenReturn(parentMap);

            var join = mock(LogicalViewJoin.class);
            when(join.getParentLogicalView()).thenReturn(parentView);
            lenient().when(join.getJoinConditions()).thenReturn(Set.of(joinCondition));
            lenient().when(join.getFields()).thenReturn(Set.of());

            var childView = mock(LogicalView.class);
            when(childView.getViewOn()).thenReturn(source1);
            when(childView.getFields()).thenReturn(Set.of(childIdField));
            when(childView.getLeftJoins()).thenReturn(Set.of(join));
            when(childView.getInnerJoins()).thenReturn(Set.of());

            var result = MappingResolver.eliminateSelfJoins(childView);

            assertThat(result).isSameAs(childView);
        }

        @Test
        void eliminateSelfJoins_givenNoPkOnParent_preservesJoin() {
            var sharedSource = mock(LogicalSource.class);

            var childIdField = mock(ExpressionField.class);
            when(childIdField.getFieldName()).thenReturn("id");
            when(childIdField.getReference()).thenReturn("$.id");

            var parentIdField = mock(ExpressionField.class);
            when(parentIdField.getFieldName()).thenReturn("id");
            when(parentIdField.getReference()).thenReturn("$.id");

            // No annotations on parent
            var parentView = mock(LogicalView.class);
            when(parentView.getViewOn()).thenReturn(sharedSource);
            when(parentView.getFields()).thenReturn(Set.of(parentIdField));
            when(parentView.getStructuralAnnotations()).thenReturn(Set.of());

            var childMap = mock(ChildMap.class);
            when(childMap.getReference()).thenReturn("id");
            var parentMap = mock(ParentMap.class);
            when(parentMap.getReference()).thenReturn("id");
            var joinCondition = mock(Join.class);
            when(joinCondition.getChildMap()).thenReturn(childMap);
            when(joinCondition.getParentMap()).thenReturn(parentMap);

            var join = mock(LogicalViewJoin.class);
            when(join.getParentLogicalView()).thenReturn(parentView);
            when(join.getJoinConditions()).thenReturn(Set.of(joinCondition));
            lenient().when(join.getFields()).thenReturn(Set.of());

            var childView = mock(LogicalView.class);
            when(childView.getViewOn()).thenReturn(sharedSource);
            when(childView.getFields()).thenReturn(Set.of(childIdField));
            when(childView.getLeftJoins()).thenReturn(Set.of(join));
            when(childView.getInnerJoins()).thenReturn(Set.of());

            var result = MappingResolver.eliminateSelfJoins(childView);

            assertThat(result).isSameAs(childView);
        }

        @Test
        void eliminateSelfJoins_givenDifferentSourceExpressions_preservesJoin() {
            var sharedSource = mock(LogicalSource.class);

            // Child "id" has reference "$.id"
            var childIdField = mock(ExpressionField.class);
            when(childIdField.getFieldName()).thenReturn("id");
            when(childIdField.getReference()).thenReturn("$.id");

            // Parent "id" has reference "$.identifier" (different!)
            var parentIdField = mock(ExpressionField.class);
            when(parentIdField.getFieldName()).thenReturn("id");
            when(parentIdField.getReference()).thenReturn("$.identifier");

            var pk = mock(PrimaryKeyAnnotation.class);
            var pkField = mock(Field.class);
            lenient().when(pkField.getFieldName()).thenReturn("id");
            lenient().when(pk.getOnFields()).thenReturn(List.of(pkField));

            var parentView = mock(LogicalView.class);
            when(parentView.getViewOn()).thenReturn(sharedSource);
            when(parentView.getFields()).thenReturn(Set.of(parentIdField));
            lenient().when(parentView.getStructuralAnnotations()).thenReturn(Set.of(pk));

            var childMap = mock(ChildMap.class);
            when(childMap.getReference()).thenReturn("id");
            var parentMap = mock(ParentMap.class);
            when(parentMap.getReference()).thenReturn("id");
            var joinCondition = mock(Join.class);
            when(joinCondition.getChildMap()).thenReturn(childMap);
            when(joinCondition.getParentMap()).thenReturn(parentMap);

            var join = mock(LogicalViewJoin.class);
            when(join.getParentLogicalView()).thenReturn(parentView);
            when(join.getJoinConditions()).thenReturn(Set.of(joinCondition));
            lenient().when(join.getFields()).thenReturn(Set.of());

            var childView = mock(LogicalView.class);
            when(childView.getViewOn()).thenReturn(sharedSource);
            when(childView.getFields()).thenReturn(Set.of(childIdField));
            when(childView.getLeftJoins()).thenReturn(Set.of(join));
            when(childView.getInnerJoins()).thenReturn(Set.of());

            var result = MappingResolver.eliminateSelfJoins(childView);

            assertThat(result).isSameAs(childView);
        }

        @Test
        void eliminateSelfJoins_givenUniqueAndNotNullOnParent_eliminatesJoin() {
            var sharedSource = mock(LogicalSource.class);

            var childIdField = mock(ExpressionField.class);
            when(childIdField.getFieldName()).thenReturn("id");
            when(childIdField.getReference()).thenReturn("$.id");

            var parentIdField = mock(ExpressionField.class);
            when(parentIdField.getFieldName()).thenReturn("id");
            when(parentIdField.getReference()).thenReturn("$.id");

            var parentAgeField = mock(ExpressionField.class);
            when(parentAgeField.getFieldName()).thenReturn("age");
            when(parentAgeField.getReference()).thenReturn("$.age");

            // Unique + NotNull instead of PK
            var unique = mock(UniqueAnnotation.class);
            var uniqueField = mock(Field.class);
            when(uniqueField.getFieldName()).thenReturn("id");
            when(unique.getOnFields()).thenReturn(List.of(uniqueField));

            var notNull = mock(NotNullAnnotation.class);
            var notNullField = mock(Field.class);
            when(notNullField.getFieldName()).thenReturn("id");
            when(notNull.getOnFields()).thenReturn(List.of(notNullField));

            var parentView = mock(LogicalView.class);
            when(parentView.getViewOn()).thenReturn(sharedSource);
            when(parentView.getFields()).thenReturn(Set.of(parentIdField, parentAgeField));
            when(parentView.getStructuralAnnotations()).thenReturn(Set.of(unique, notNull));

            var childMap = mock(ChildMap.class);
            when(childMap.getReference()).thenReturn("id");
            var parentMap = mock(ParentMap.class);
            when(parentMap.getReference()).thenReturn("id");
            var joinCondition = mock(Join.class);
            when(joinCondition.getChildMap()).thenReturn(childMap);
            when(joinCondition.getParentMap()).thenReturn(parentMap);

            var joinDataField = mock(ExpressionField.class);
            when(joinDataField.getFieldName()).thenReturn("parentAge");
            when(joinDataField.getReference()).thenReturn("age");

            var join = mock(LogicalViewJoin.class);
            when(join.getParentLogicalView()).thenReturn(parentView);
            when(join.getJoinConditions()).thenReturn(Set.of(joinCondition));
            when(join.getFields()).thenReturn(Set.of(joinDataField));

            var childView = mock(LogicalView.class);
            when(childView.getViewOn()).thenReturn(sharedSource);
            when(childView.getFields()).thenReturn(Set.of(childIdField));
            when(childView.getLeftJoins()).thenReturn(Set.of(join));
            when(childView.getInnerJoins()).thenReturn(Set.of());
            when(childView.getStructuralAnnotations()).thenReturn(Set.of());

            var result = MappingResolver.eliminateSelfJoins(childView);

            assertThat(nullSafe(result.getLeftJoins())).isEmpty();
            assertThat(result.getFields()).hasSize(2);

            var inlinedField = result.getFields().stream()
                    .filter(f -> f.getFieldName().equals("parentAge"))
                    .findFirst();
            assertThat(inlinedField).isPresent();
            assertThat(((ExpressionField) inlinedField.get()).getReference()).isEqualTo("$.age");
        }

        @Test
        void eliminateSelfJoins_givenInnerJoin_eliminatesJoin() {
            var sharedSource = mock(LogicalSource.class);

            var childIdField = mock(ExpressionField.class);
            when(childIdField.getFieldName()).thenReturn("id");
            when(childIdField.getReference()).thenReturn("$.id");

            var parentIdField = mock(ExpressionField.class);
            when(parentIdField.getFieldName()).thenReturn("id");
            when(parentIdField.getReference()).thenReturn("$.id");

            var parentAgeField = mock(ExpressionField.class);
            when(parentAgeField.getFieldName()).thenReturn("age");
            when(parentAgeField.getReference()).thenReturn("$.age");

            var pk = mock(PrimaryKeyAnnotation.class);
            var pkField = mock(Field.class);
            when(pkField.getFieldName()).thenReturn("id");
            when(pk.getOnFields()).thenReturn(List.of(pkField));

            var parentView = mock(LogicalView.class);
            when(parentView.getViewOn()).thenReturn(sharedSource);
            when(parentView.getFields()).thenReturn(Set.of(parentIdField, parentAgeField));
            when(parentView.getStructuralAnnotations()).thenReturn(Set.of(pk));

            var childMap = mock(ChildMap.class);
            when(childMap.getReference()).thenReturn("id");
            var parentMap = mock(ParentMap.class);
            when(parentMap.getReference()).thenReturn("id");
            var joinCondition = mock(Join.class);
            when(joinCondition.getChildMap()).thenReturn(childMap);
            when(joinCondition.getParentMap()).thenReturn(parentMap);

            var joinDataField = mock(ExpressionField.class);
            when(joinDataField.getFieldName()).thenReturn("parentAge");
            when(joinDataField.getReference()).thenReturn("age");

            var join = mock(LogicalViewJoin.class);
            when(join.getParentLogicalView()).thenReturn(parentView);
            when(join.getJoinConditions()).thenReturn(Set.of(joinCondition));
            when(join.getFields()).thenReturn(Set.of(joinDataField));

            // Inner join instead of left join
            var childView = mock(LogicalView.class);
            when(childView.getViewOn()).thenReturn(sharedSource);
            when(childView.getFields()).thenReturn(Set.of(childIdField));
            when(childView.getLeftJoins()).thenReturn(Set.of());
            when(childView.getInnerJoins()).thenReturn(Set.of(join));
            when(childView.getStructuralAnnotations()).thenReturn(Set.of());

            var result = MappingResolver.eliminateSelfJoins(childView);

            assertThat(nullSafe(result.getInnerJoins())).isEmpty();
            assertThat(result.getFields()).hasSize(2);

            var inlinedField = result.getFields().stream()
                    .filter(f -> f.getFieldName().equals("parentAge"))
                    .findFirst();
            assertThat(inlinedField).isPresent();
            assertThat(((ExpressionField) inlinedField.get()).getReference()).isEqualTo("$.age");
        }

        @Test
        void eliminateSelfJoins_givenNoJoins_returnsOriginalView() {
            var childView = mock(LogicalView.class);
            when(childView.getViewOn()).thenReturn(mock(LogicalSource.class));
            when(childView.getFields()).thenReturn(Set.of());
            when(childView.getLeftJoins()).thenReturn(Set.of());
            when(childView.getInnerJoins()).thenReturn(Set.of());

            var result = MappingResolver.eliminateSelfJoins(childView);

            assertThat(result).isSameAs(childView);
        }

        private static <T> Set<T> nullSafe(Set<T> set) {
            return set != null ? set : Set.of();
        }
    }

    // --- TriplesMap dependency graph ---

    @Nested
    class DependencyGraphTests {

        private TriplesMap createTriplesMapWithDeps(String name, TriplesMap... parentTriplesMaps) {
            var tm = mock(TriplesMap.class);
            when(tm.getLogicalSource()).thenReturn(mock(LogicalSource.class));
            when(tm.getReferenceExpressionSet()).thenReturn(Set.of());
            when(tm.getResourceName()).thenReturn(name);

            when(tm.getSubjectMaps()).thenReturn(Set.of());

            if (parentTriplesMaps.length == 0) {
                when(tm.getPredicateObjectMaps()).thenReturn(Set.of());
            } else {
                var pom = mock(PredicateObjectMap.class);
                var objectMaps = new java.util.LinkedHashSet<BaseObjectMap>();
                for (var parent : parentTriplesMaps) {
                    var rom = mock(RefObjectMap.class);
                    when(rom.getParentTriplesMap()).thenReturn(parent);
                    objectMaps.add(rom);
                }
                when(pom.getObjectMaps()).thenReturn(objectMaps);
                when(pom.getPredicateMaps()).thenReturn(Set.of());
                when(pom.getGraphMaps()).thenReturn(Set.of());
                when(tm.getPredicateObjectMaps()).thenReturn(Set.of(pom));
            }

            return tm;
        }

        @Test
        void resolve_givenIndependentTriplesMaps_allHaveEmptyDependencies() {
            var tmA = createTriplesMapWithDeps("A");
            var tmB = createTriplesMapWithDeps("B");

            var result = MappingResolver.resolve(Set.of(tmA, tmB));

            assertThat(result).hasSize(2);
            for (var mapping : result) {
                assertThat(mapping.getDependencies()).isEmpty();
            }
        }

        @Test
        void resolve_givenLinearChain_ordersInDependencyOrder() {
            // C has no deps, B depends on C, A depends on B
            var tmC = createTriplesMapWithDeps("C");
            var tmB = createTriplesMapWithDeps("B", tmC);
            var tmA = createTriplesMapWithDeps("A", tmB);

            var result = MappingResolver.resolve(Set.of(tmA, tmB, tmC));

            assertThat(result).hasSize(3);

            // C must come before B, B must come before A
            var order =
                    result.stream().map(ResolvedMapping::getOriginalTriplesMap).toList();
            assertThat(order.indexOf(tmC)).isLessThan(order.indexOf(tmB));
            assertThat(order.indexOf(tmB)).isLessThan(order.indexOf(tmA));
        }

        @Test
        void resolve_givenDiamond_ordersDFirst_aLast() {
            // D has no deps, B depends on D, C depends on D, A depends on B and C
            var tmD = createTriplesMapWithDeps("D");
            var tmB = createTriplesMapWithDeps("B", tmD);
            var tmC = createTriplesMapWithDeps("C", tmD);
            var tmA = createTriplesMapWithDeps("A", tmB, tmC);

            var result = MappingResolver.resolve(Set.of(tmA, tmB, tmC, tmD));

            assertThat(result).hasSize(4);

            var order =
                    result.stream().map(ResolvedMapping::getOriginalTriplesMap).toList();
            // D must come before B and C
            assertThat(order.indexOf(tmD)).isLessThan(order.indexOf(tmB));
            assertThat(order.indexOf(tmD)).isLessThan(order.indexOf(tmC));
            // B and C must come before A
            assertThat(order.indexOf(tmB)).isLessThan(order.indexOf(tmA));
            assertThat(order.indexOf(tmC)).isLessThan(order.indexOf(tmA));
        }

        @Test
        void resolve_givenTwoWayCycle_throwsWithCyclePath() {
            // A -> B -> A
            var tmA = mock(TriplesMap.class);
            var tmB = mock(TriplesMap.class);
            when(tmA.getResourceName()).thenReturn("A");
            when(tmB.getResourceName()).thenReturn("B");

            var romAtoB = mock(RefObjectMap.class);
            when(romAtoB.getParentTriplesMap()).thenReturn(tmB);
            var pomA = mock(PredicateObjectMap.class);
            when(pomA.getObjectMaps()).thenReturn(Set.of(romAtoB));
            when(tmA.getPredicateObjectMaps()).thenReturn(Set.of(pomA));

            var romBtoA = mock(RefObjectMap.class);
            when(romBtoA.getParentTriplesMap()).thenReturn(tmA);
            var pomB = mock(PredicateObjectMap.class);
            when(pomB.getObjectMaps()).thenReturn(Set.of(romBtoA));
            when(tmB.getPredicateObjectMaps()).thenReturn(Set.of(pomB));
            var tmaps = Set.of(tmA, tmB);

            var exception = assertThrows(RmlMapperException.class, () -> MappingResolver.resolve(tmaps));

            assertThat(exception.getMessage()).contains("Cycle detected in TriplesMap dependencies");
            assertThat(exception.getMessage()).contains("A");
            assertThat(exception.getMessage()).contains("B");
        }

        @Test
        void resolve_givenThreeWayCycle_throwsWithCyclePath() {
            // A -> B -> C -> A
            var tmA = mock(TriplesMap.class);
            var tmB = mock(TriplesMap.class);
            var tmC = mock(TriplesMap.class);
            when(tmA.getResourceName()).thenReturn("A");
            when(tmB.getResourceName()).thenReturn("B");
            when(tmC.getResourceName()).thenReturn("C");

            var romAtoB = mock(RefObjectMap.class);
            when(romAtoB.getParentTriplesMap()).thenReturn(tmB);
            var pomA = mock(PredicateObjectMap.class);
            when(pomA.getObjectMaps()).thenReturn(Set.of(romAtoB));
            when(tmA.getPredicateObjectMaps()).thenReturn(Set.of(pomA));

            var romBtoC = mock(RefObjectMap.class);
            when(romBtoC.getParentTriplesMap()).thenReturn(tmC);
            var pomB = mock(PredicateObjectMap.class);
            when(pomB.getObjectMaps()).thenReturn(Set.of(romBtoC));
            when(tmB.getPredicateObjectMaps()).thenReturn(Set.of(pomB));

            var romCtoA = mock(RefObjectMap.class);
            when(romCtoA.getParentTriplesMap()).thenReturn(tmA);
            var pomC = mock(PredicateObjectMap.class);
            when(pomC.getObjectMaps()).thenReturn(Set.of(romCtoA));
            when(tmC.getPredicateObjectMaps()).thenReturn(Set.of(pomC));
            var tmaps = Set.of(tmA, tmB, tmC);

            var exception = assertThrows(RmlMapperException.class, () -> MappingResolver.resolve(tmaps));

            assertThat(exception.getMessage()).contains("Cycle detected in TriplesMap dependencies");
        }

        @Test
        void resolve_givenSelfReferencingTriplesMap_succeedsWithNoDependencies() {
            // A -> A (self-referencing join is valid in RML)
            var tmA = createTriplesMapWithDeps("A");

            // Add a self-referencing RefObjectMap
            var romSelf = mock(RefObjectMap.class);
            when(romSelf.getParentTriplesMap()).thenReturn(tmA);
            var pomA = mock(PredicateObjectMap.class);
            when(pomA.getObjectMaps()).thenReturn(Set.of(romSelf));
            when(pomA.getPredicateMaps()).thenReturn(Set.of());
            when(pomA.getGraphMaps()).thenReturn(Set.of());
            when(tmA.getPredicateObjectMaps()).thenReturn(Set.of(pomA));

            var result = MappingResolver.resolve(Set.of(tmA));

            assertThat(result).hasSize(1);
            assertThat(result.get(0).getDependencies()).isEmpty();
        }

        @Test
        void resolve_givenExternalParent_doesNotTreatAsDependency() {
            var externalTm = mock(TriplesMap.class);
            lenient().when(externalTm.getResourceName()).thenReturn("External");
            lenient().when(externalTm.getLogicalSource()).thenReturn(logicalSource);

            // tmA references externalTm, but externalTm is NOT in the input set
            var tmA = createTriplesMapWithDeps("A", externalTm);

            var result = MappingResolver.resolve(Set.of(tmA));

            assertThat(result).hasSize(1);
            assertThat(result.get(0).getDependencies()).isEmpty();
        }

        @Test
        void resolve_givenDependency_dependenciesStoredOnResolvedMapping() {
            var tmB = createTriplesMapWithDeps("B");
            var tmA = createTriplesMapWithDeps("A", tmB);

            var result = MappingResolver.resolve(Set.of(tmA, tmB));

            var mappingA = result.stream()
                    .filter(m -> m.getOriginalTriplesMap() == tmA)
                    .findFirst()
                    .orElseThrow();
            var mappingB = result.stream()
                    .filter(m -> m.getOriginalTriplesMap() == tmB)
                    .findFirst()
                    .orElseThrow();

            assertThat(mappingA.getDependencies()).hasSize(1);
            assertThat(mappingA.getDependencies()).contains(tmB);
            assertThat(mappingB.getDependencies()).isEmpty();
        }
    }

    /**
     * Joins the child field to the parent field "id". Sets the foreign key on the same field pair. If
     * the test already set the fields of the key, this method keeps them.
     */
    private static void linkOnKey(LogicalViewJoin join, ForeignKeyAnnotation fk, String childField) {
        var childMap = mock(ChildMap.class);
        lenient().when(childMap.getReference()).thenReturn(childField);
        var parentMap = mock(ParentMap.class);
        lenient().when(parentMap.getReference()).thenReturn("id");
        var condition = mock(Join.class);
        lenient().when(condition.getChildMap()).thenReturn(childMap);
        lenient().when(condition.getParentMap()).thenReturn(parentMap);
        lenient().when(join.getJoinConditions()).thenReturn(Set.of(condition));
        if (fk.getOnFields() == null || fk.getOnFields().isEmpty()) {
            var childKeyField = mock(Field.class);
            lenient().when(childKeyField.getFieldName()).thenReturn(childField);
            lenient().when(fk.getOnFields()).thenReturn(List.of(childKeyField));
        }
        var parentIdField = mock(Field.class);
        lenient().when(parentIdField.getFieldName()).thenReturn("id");
        lenient().when(fk.getTargetFields()).thenReturn(List.of(parentIdField));
    }

    @Test
    void resolve_givenFieldNameWithOtherCharacter_throwsException() {
        lenient().when(triplesMap.getLogicalSource()).thenReturn(logicalView);
        lenient().when(expressionField.getFieldName()).thenReturn("first_name");
        lenient().when(logicalView.getFields()).thenReturn(Set.of(expressionField));

        var triplesMaps = Set.of(triplesMap);
        var exception = assertThrows(RmlMapperException.class, () -> MappingResolver.resolve(triplesMaps));

        assertThat(exception).hasMessageContaining("Invalid field name 'first_name'");
    }

    @Test
    void resolve_givenNestedFieldNameWithOtherCharacter_throwsException() {
        lenient().when(triplesMap.getLogicalSource()).thenReturn(logicalView);
        lenient().when(iterableField.getFieldName()).thenReturn("items");
        lenient().when(nestedExpressionField.getFieldName()).thenReturn("item.name");
        lenient().when(iterableField.getFields()).thenReturn(Set.of(nestedExpressionField));
        lenient().when(logicalView.getFields()).thenReturn(Set.of(iterableField));

        var triplesMaps = Set.of(triplesMap);
        var exception = assertThrows(RmlMapperException.class, () -> MappingResolver.resolve(triplesMaps));

        assertThat(exception).hasMessageContaining("Invalid field name 'item.name'");
    }
}
