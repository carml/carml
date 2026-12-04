package io.carml.logicalview;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.carml.model.ChildMap;
import io.carml.model.ExpressionField;
import io.carml.model.Field;
import io.carml.model.ForeignKeyAnnotation;
import io.carml.model.Join;
import io.carml.model.LogicalView;
import io.carml.model.LogicalViewJoin;
import io.carml.model.NotNullAnnotation;
import io.carml.model.ParentMap;
import io.carml.model.PrimaryKeyAnnotation;
import io.carml.model.UniqueAnnotation;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
class FieldDependencyResolverTest {

    @Test
    void resolveDependencies_givenPk_returnsDependency() {
        var idField = mockField("id");
        var nameField = mockField("name");
        var ageField = mockField("age");

        var pk = mock(PrimaryKeyAnnotation.class);
        when(pk.getOnFields()).thenReturn(List.of(idField));

        var view = mockView(Set.of(idField, nameField, ageField), Set.of(pk));

        var dependencies = FieldDependencyResolver.resolveDependencies(view);

        assertThat(dependencies).hasSize(1);
        var dep = dependencies.iterator().next();
        assertThat(dep.determinant()).isEqualTo(Set.of("id"));
        assertThat(dep.dependent()).isEqualTo(Set.of("name", "age"));
    }

    @Test
    void resolveDependencies_givenUniqueAndNotNull_returnsDependency() {
        var emailField = mockField("email");
        var nameField = mockField("name");
        var ageField = mockField("age");

        var unique = mock(UniqueAnnotation.class);
        when(unique.getOnFields()).thenReturn(List.of(emailField));

        var notNull = mock(NotNullAnnotation.class);
        when(notNull.getOnFields()).thenReturn(List.of(emailField));

        var view = mockView(Set.of(emailField, nameField, ageField), Set.of(unique, notNull));

        var dependencies = FieldDependencyResolver.resolveDependencies(view);

        assertThat(dependencies).hasSize(1);
        var dep = dependencies.iterator().next();
        assertThat(dep.determinant()).isEqualTo(Set.of("email"));
        assertThat(dep.dependent()).isEqualTo(Set.of("name", "age"));
    }

    @Test
    void resolveDependencies_givenNoAnnotations_returnsEmpty() {
        var view = mockView(Set.of(mockField("name")), Set.of());

        var dependencies = FieldDependencyResolver.resolveDependencies(view);

        assertThat(dependencies).isEmpty();
    }

    @Test
    void resolveDependencies_givenUniqueWithoutNotNull_returnsEmpty() {
        var emailField = mockField("email");
        var nameField = mockField("name");

        var unique = mock(UniqueAnnotation.class);
        when(unique.getOnFields()).thenReturn(List.of(emailField));

        var view = mockView(Set.of(emailField, nameField), Set.of(unique));

        var dependencies = FieldDependencyResolver.resolveDependencies(view);

        assertThat(dependencies).isEmpty();
    }

    @Test
    void resolveTransitiveCoverage_givenChainedDependencies() {
        // A -> B, B -> C => coverage({A}) = {A, B, C}
        var dep1 = new FieldDependencyResolver.FieldDependency(Set.of("A"), Set.of("B"));
        var dep2 = new FieldDependencyResolver.FieldDependency(Set.of("B"), Set.of("C"));

        var coverage = FieldDependencyResolver.resolveTransitiveCoverage(Set.of("A"), Set.of(dep1, dep2));

        assertThat(coverage).isEqualTo(Set.of("A", "B", "C"));
    }

    @Test
    void resolveTransitiveCoverage_givenMultiStep() {
        // {A, D} -> E, A -> B, B -> C => coverage({A, D}) = {A, B, C, D, E}
        var dep1 = new FieldDependencyResolver.FieldDependency(Set.of("A", "D"), Set.of("E"));
        var dep2 = new FieldDependencyResolver.FieldDependency(Set.of("A"), Set.of("B"));
        var dep3 = new FieldDependencyResolver.FieldDependency(Set.of("B"), Set.of("C"));

        var coverage = FieldDependencyResolver.resolveTransitiveCoverage(Set.of("A", "D"), Set.of(dep1, dep2, dep3));

        assertThat(coverage).isEqualTo(Set.of("A", "B", "C", "D", "E"));
    }

    @Test
    void isFullyCoveredByKey_givenPkCoverageViaTransitiveDep() {
        // View fields: {id, name, age}
        // PK on {id} => dependency: {id} -> {name, age}
        // Selected: {name, age} — key field "id" not in projection, but PK({id}) determines {name, age}
        var idField = mockField("id");
        var nameField = mockField("name");
        var ageField = mockField("age");

        var pk = mock(PrimaryKeyAnnotation.class);
        when(pk.getOnFields()).thenReturn(List.of(idField));

        var view = mockView(Set.of(idField, nameField, ageField), Set.of(pk));

        assertThat(FieldDependencyResolver.isFullyCoveredByKey(view, Set.of("name", "age")))
                .isTrue();
    }

    @Test
    void isFullyCoveredByKey_givenCompositeKeyWithPartialKeyInSelected_returnsFalse() {
        // PK on {id, region}, selected {id, name} — region not projected, so PK doesn't
        // guarantee uniqueness. "id" is a key field excluded from determined set.
        var idField = mockField("id");
        var regionField = mockField("region");
        var nameField = mockField("name");

        var pk = mock(PrimaryKeyAnnotation.class);
        when(pk.getOnFields()).thenReturn(List.of(idField, regionField));

        var view = mockView(Set.of(idField, regionField, nameField), Set.of(pk));

        assertThat(FieldDependencyResolver.isFullyCoveredByKey(view, Set.of("id", "name")))
                .isFalse();
    }

    @Test
    void isFullyCoveredByKey_givenNoCandidateKey_returnsFalse() {
        var nameField = mockField("name");
        var ageField = mockField("age");

        var view = mockView(Set.of(nameField, ageField), Set.of());

        assertThat(FieldDependencyResolver.isFullyCoveredByKey(view, Set.of("name", "age")))
                .isFalse();
    }

    @Test
    void isFullyCoveredByKey_givenEmptySelectedFields_returnsTrue() {
        var idField = mockField("id");
        var nameField = mockField("name");

        var pk = mock(PrimaryKeyAnnotation.class);
        when(pk.getOnFields()).thenReturn(List.of(idField));

        var view = mockView(Set.of(idField, nameField), Set.of(pk));

        // Empty selectedFields means "all fields" — any candidate key is sufficient
        assertThat(FieldDependencyResolver.isFullyCoveredByKey(view, Set.of())).isTrue();
    }

    @Test
    void resolveDependencies_givenForeignKey_returnsDependency() {
        var studentIdField = mockField("student_id");
        var nameField = mockField("name");

        var parentView = mock(LogicalView.class);

        var joinField = mockExpressionField("_join0.student_name");
        var join = mock(LogicalViewJoin.class);
        lenient().when(join.getParentLogicalView()).thenReturn(parentView);
        lenient().when(join.getFields()).thenReturn(Set.of(joinField));

        var fk = mock(ForeignKeyAnnotation.class);
        lenient().when(fk.getOnFields()).thenReturn(List.of(studentIdField));
        lenient().when(fk.getTargetView()).thenReturn(parentView);
        linkOnKey(join, fk, "student_id");

        var view = mockView(Set.of(studentIdField, nameField), Set.of(fk));
        when(view.getLeftJoins()).thenReturn(Set.of(join));
        when(view.getInnerJoins()).thenReturn(Set.of());

        var dependencies = FieldDependencyResolver.resolveDependencies(view);

        assertThat(dependencies).hasSize(1);
        var dep = dependencies.iterator().next();
        assertThat(dep.determinant()).isEqualTo(Set.of("student_id"));
        assertThat(dep.dependent()).isEqualTo(Set.of("_join0.student_name"));
    }

    @Test
    void resolveDependencies_givenForeignKeyWithNoMatchingJoin_returnsEmpty() {
        var studentIdField = mockField("student_id");

        var parentView = mock(LogicalView.class);
        var otherView = mock(LogicalView.class);

        var joinField = mockExpressionField("_join0.student_name");
        var join = mock(LogicalViewJoin.class);
        lenient().when(join.getParentLogicalView()).thenReturn(otherView);
        lenient().when(join.getFields()).thenReturn(Set.of(joinField));

        var fk = mock(ForeignKeyAnnotation.class);
        lenient().when(fk.getOnFields()).thenReturn(List.of(studentIdField));
        lenient().when(fk.getTargetView()).thenReturn(parentView);
        linkOnKey(join, fk, "student_id");

        var view = mockView(Set.of(studentIdField), Set.of(fk));
        when(view.getLeftJoins()).thenReturn(Set.of(join));
        when(view.getInnerJoins()).thenReturn(Set.of());

        var dependencies = FieldDependencyResolver.resolveDependencies(view);

        assertThat(dependencies).isEmpty();
    }

    @Test
    void resolveDependencies_givenForeignKeyOnOtherFieldThanJoin_returnsEmpty() {
        var studentIdField = mockField("student_id");
        var advisorIdField = mockField("advisor_id");

        var parentView = mock(LogicalView.class);

        var joinField = mockExpressionField("_join0.advisor_name");
        var join = mock(LogicalViewJoin.class);
        lenient().when(join.getParentLogicalView()).thenReturn(parentView);
        lenient().when(join.getFields()).thenReturn(Set.of(joinField));

        // The key is on student_id, but the join to the same parent is on advisor_id
        var fk = mock(ForeignKeyAnnotation.class);
        lenient().when(fk.getOnFields()).thenReturn(List.of(studentIdField));
        lenient().when(fk.getTargetView()).thenReturn(parentView);
        linkOnKey(join, fk, "advisor_id");

        var view = mockView(Set.of(studentIdField, advisorIdField), Set.of(fk));
        lenient().when(view.getLeftJoins()).thenReturn(Set.of(join));
        lenient().when(view.getInnerJoins()).thenReturn(Set.of());

        var dependencies = FieldDependencyResolver.resolveDependencies(view);

        assertThat(dependencies).isEmpty();
    }

    @Test
    void resolveDependencies_givenForeignKeyWithNullTargetView_returnsEmpty() {
        var studentIdField = mockField("student_id");

        var fk = mock(ForeignKeyAnnotation.class);
        lenient().when(fk.getOnFields()).thenReturn(List.of(studentIdField));
        lenient().when(fk.getTargetView()).thenReturn(null);

        var view = mockView(Set.of(studentIdField), Set.of(fk));

        var dependencies = FieldDependencyResolver.resolveDependencies(view);

        assertThat(dependencies).isEmpty();
    }

    @Test
    void resolveDependencies_givenForeignKeyWithEmptyOnFields_returnsEmpty() {
        var parentView = mock(LogicalView.class);

        var fk = mock(ForeignKeyAnnotation.class);
        lenient().when(fk.getOnFields()).thenReturn(List.of());
        lenient().when(fk.getTargetView()).thenReturn(parentView);

        var view = mockView(Set.of(mockField("a")), Set.of(fk));

        var dependencies = FieldDependencyResolver.resolveDependencies(view);

        assertThat(dependencies).isEmpty();
    }

    @Test
    void resolveDependencies_givenPkAndForeignKey_returnsBothDependencies() {
        var idField = mockField("id");
        var studentIdField = mockField("student_id");
        var nameField = mockField("name");

        var parentView = mock(LogicalView.class);

        var joinField = mockExpressionField("_join0.student_name");
        var join = mock(LogicalViewJoin.class);
        lenient().when(join.getParentLogicalView()).thenReturn(parentView);
        lenient().when(join.getFields()).thenReturn(Set.of(joinField));

        var pk = mock(PrimaryKeyAnnotation.class);
        when(pk.getOnFields()).thenReturn(List.of(idField, studentIdField));

        var fk = mock(ForeignKeyAnnotation.class);
        lenient().when(fk.getOnFields()).thenReturn(List.of(studentIdField));
        lenient().when(fk.getTargetView()).thenReturn(parentView);
        linkOnKey(join, fk, "student_id");

        var view = mockView(Set.of(idField, studentIdField, nameField), Set.of(pk, fk));
        when(view.getLeftJoins()).thenReturn(Set.of(join));
        when(view.getInnerJoins()).thenReturn(Set.of());

        var dependencies = FieldDependencyResolver.resolveDependencies(view);

        assertThat(dependencies).hasSize(2);
    }

    @Test
    void resolveDependencies_givenForeignKeyWithInnerJoin_returnsDependency() {
        var studentIdField = mockField("student_id");

        var parentView = mock(LogicalView.class);

        var joinField = mockExpressionField("_join0.student_name");
        var join = mock(LogicalViewJoin.class);
        lenient().when(join.getParentLogicalView()).thenReturn(parentView);
        lenient().when(join.getFields()).thenReturn(Set.of(joinField));

        var fk = mock(ForeignKeyAnnotation.class);
        lenient().when(fk.getOnFields()).thenReturn(List.of(studentIdField));
        lenient().when(fk.getTargetView()).thenReturn(parentView);
        linkOnKey(join, fk, "student_id");

        var view = mockView(Set.of(studentIdField), Set.of(fk));
        when(view.getLeftJoins()).thenReturn(Set.of());
        when(view.getInnerJoins()).thenReturn(Set.of(join));

        var dependencies = FieldDependencyResolver.resolveDependencies(view);

        assertThat(dependencies).hasSize(1);
        var dep = dependencies.iterator().next();
        assertThat(dep.determinant()).isEqualTo(Set.of("student_id"));
        assertThat(dep.dependent()).isEqualTo(Set.of("_join0.student_name"));
    }

    private static ExpressionField mockExpressionField(String fieldName) {
        var field = mock(ExpressionField.class);
        lenient().when(field.getFieldName()).thenReturn(fieldName);
        return field;
    }

    private static Field mockField(String fieldName) {
        var field = mock(Field.class);
        lenient().when(field.getFieldName()).thenReturn(fieldName);
        return field;
    }

    private static LogicalView mockView(
            Set<Field> fields, Set<? extends io.carml.model.StructuralAnnotation> annotations) {
        var view = mock(LogicalView.class);
        lenient().when(view.getFields()).thenReturn(fields);
        @SuppressWarnings("unchecked")
        var typedAnnotations = (Set<io.carml.model.StructuralAnnotation>) annotations;
        lenient().when(view.getStructuralAnnotations()).thenReturn(typedAnnotations);
        return view;
    }

    /** Joins the child field to the parent field "id". Sets the foreign key on the same field pair. */
    private static void linkOnKey(LogicalViewJoin join, ForeignKeyAnnotation fk, String childField) {
        var childMap = mock(ChildMap.class);
        lenient().when(childMap.getReference()).thenReturn(childField);
        var parentMap = mock(ParentMap.class);
        lenient().when(parentMap.getReference()).thenReturn("id");
        var condition = mock(Join.class);
        lenient().when(condition.getChildMap()).thenReturn(childMap);
        lenient().when(condition.getParentMap()).thenReturn(parentMap);
        lenient().when(join.getJoinConditions()).thenReturn(Set.of(condition));
        var parentIdField = mock(Field.class);
        lenient().when(parentIdField.getFieldName()).thenReturn("id");
        lenient().when(fk.getTargetFields()).thenReturn(List.of(parentIdField));
    }
}
