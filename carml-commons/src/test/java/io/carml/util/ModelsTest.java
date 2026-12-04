package io.carml.util;

import static org.assertj.core.api.Assertions.assertThat;
import static org.eclipse.rdf4j.model.util.Statements.statement;
import static org.eclipse.rdf4j.model.util.Values.getValueFactory;
import static org.eclipse.rdf4j.model.util.Values.iri;
import static org.eclipse.rdf4j.model.util.Values.literal;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

import io.carml.testing.assertion.ModelAssert;
import java.util.Objects;
import java.util.Set;
import java.util.function.Consumer;
import java.util.function.UnaryOperator;
import java.util.stream.Stream;
import org.eclipse.rdf4j.model.IRI;
import org.eclipse.rdf4j.model.Model;
import org.eclipse.rdf4j.model.Resource;
import org.eclipse.rdf4j.model.Statement;
import org.eclipse.rdf4j.model.Value;
import org.eclipse.rdf4j.model.util.ModelBuilder;
import org.eclipse.rdf4j.model.util.ModelCollector;
import org.eclipse.rdf4j.rio.RDFFormat;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
class ModelsTest {

    private static final IRI DEFAULT_IRI = iri("http://example.com/default");

    private static final UnaryOperator<Resource> DEFAULT_GRAPH_MODIFIER =
            graph -> graph.equals(DEFAULT_IRI) ? null : graph;

    @Mock
    private Consumer<Statement> statementConsumer1;

    @Mock
    private Consumer<Statement> statementConsumer2;

    @Test
    void givenDeepModel_whenDescribeResource_thenReturnDeepDescription() {
        // Given
        Model model = Models.parse(
                Objects.requireNonNull(ModelsTest.class.getResourceAsStream("toDescribeDeep.ttl")), RDFFormat.TURTLE);
        IRI resource = iri("http://example.com/Fourth");

        // When
        Model described = Models.describeResource(model, resource);

        // Then
        ModelAssert.assertThat(described)
                .isIsomorphicWith(Models.parse(
                        Objects.requireNonNull(ModelsTest.class.getResourceAsStream("describedDeep.ttl")),
                        RDFFormat.TURTLE));
    }

    @Test
    void givenShallowModel_whenDescribeResource_thenReturnShallowDescription() {
        // Given
        Model model = Models.parse(
                Objects.requireNonNull(ModelsTest.class.getResourceAsStream("toDescribeShallow.ttl")),
                RDFFormat.TURTLE);
        IRI resource = iri("http://example.com/Fourth");

        // When
        Model described = Models.describeResource(model, resource);

        // Then
        ModelAssert.assertThat(described)
                .isIsomorphicWith(Models.parse(
                        Objects.requireNonNull(ModelsTest.class.getResourceAsStream("describedShallow.ttl")),
                        RDFFormat.TURTLE));
    }

    @Test
    void givenDeepModel_whenReverseDescribeResource_thenReturnDeepReverseDescription() {
        // Given
        Model model = Models.parse(
                Objects.requireNonNull(ModelsTest.class.getResourceAsStream("toDescribeDeep.ttl")), RDFFormat.TURTLE);
        IRI resource = iri("http://example.com/Fourth");

        // When
        Model described = Models.reverseDescribeResource(model, resource);

        // Then
        ModelAssert.assertThat(described)
                .isIsomorphicWith(Models.parse(
                        Objects.requireNonNull(ModelsTest.class.getResourceAsStream("reverseDescribedDeep.ttl")),
                        RDFFormat.TURTLE));
    }

    @Test
    void givenShallowModel_whenReverseDescribeResource_thenReturnShallowReverseDescription() {
        // Given
        Model model = Models.parse(
                Objects.requireNonNull(ModelsTest.class.getResourceAsStream("toDescribeShallow.ttl")),
                RDFFormat.TURTLE);
        IRI resource = iri("http://example.com/Fourth");

        // When
        Model described = Models.reverseDescribeResource(model, resource);

        // Then
        ModelAssert.assertThat(described)
                .isIsomorphicWith(Models.parse(
                        Objects.requireNonNull(ModelsTest.class.getResourceAsStream("reverseDescribedShallow.ttl")),
                        RDFFormat.TURTLE));
    }

    @Test
    void givenDeepModel_whenSymmetricDescribeResource_thenReturnDeepSymmetricDescription() {
        // Given
        Model model = Models.parse(
                Objects.requireNonNull(ModelsTest.class.getResourceAsStream("toDescribeDeep.ttl")), RDFFormat.TURTLE);
        IRI resource = iri("http://example.com/Fourth");

        // When
        Model described = Models.symmetricDescribeResource(model, resource);

        // Then
        ModelAssert.assertThat(described)
                .isIsomorphicWith(Models.parse(
                        Objects.requireNonNull(ModelsTest.class.getResourceAsStream("symmetricDescribedDeep.ttl")),
                        RDFFormat.TURTLE));
    }

    @Test
    void givenShallowModel_whenSymmetricDescribeResource_thenReturnShallowSymmetricDescription() {
        // Given
        Model model = Models.parse(
                Objects.requireNonNull(ModelsTest.class.getResourceAsStream("toDescribeShallow.ttl")),
                RDFFormat.TURTLE);
        IRI resource = iri("http://example.com/Fourth");

        // When
        Model described = Models.symmetricDescribeResource(model, resource);

        // Then
        ModelAssert.assertThat(described)
                .isIsomorphicWith(Models.parse(
                        Objects.requireNonNull(ModelsTest.class.getResourceAsStream("symmetricDescribedShallow.ttl")),
                        RDFFormat.TURTLE));
    }

    @Test
    void givenValues_whenAllArgsCreateStatement_thenReturnStatement() {
        // Given
        Value subjectValue = iri("http://example.com/subject");
        Value predicateValue = iri("http://example.com/predicate");
        Value objectValue = literal("object");
        Value graphValue = iri("http://example.com/graph");

        // When
        Statement statement = Models.createStatement(
                subjectValue,
                predicateValue,
                objectValue,
                graphValue,
                DEFAULT_GRAPH_MODIFIER,
                getValueFactory(),
                statementConsumer1,
                statementConsumer2);

        // Then
        Statement expected = statement(
                iri("http://example.com/subject"),
                iri("http://example.com/predicate"),
                literal("object"),
                iri("http://example.com/graph"));
        assertThat(statement).isEqualTo(expected);
        verify(statementConsumer1).accept(any());
        verify(statementConsumer2).accept(any());
    }

    @Test
    void givenValuesWithGraphMatchingModifier_whenAllArgsCreateStatement_thenReturnStatement() {
        // Given
        Value subjectValue = iri("http://example.com/subject");
        Value predicateValue = iri("http://example.com/predicate");
        Value objectValue = literal("object");
        Value graphValue = iri("http://example.com/default");

        // When
        Statement statement = Models.createStatement(
                subjectValue,
                predicateValue,
                objectValue,
                graphValue,
                DEFAULT_GRAPH_MODIFIER,
                getValueFactory(),
                statementConsumer1,
                statementConsumer2);

        // Then
        Statement expected = statement(
                iri("http://example.com/subject"), iri("http://example.com/predicate"), literal("object"), null);
        assertThat(statement).isEqualTo(expected);
        verify(statementConsumer1).accept(any());
        verify(statementConsumer2).accept(any());
    }

    @Test
    void givenValues_whenCreateStatement_thenReturnStatement() {
        // Given
        Value subjectValue = iri("http://example.com/subject");
        Value predicateValue = iri("http://example.com/predicate");
        Value objectValue = literal("object");
        Value graphValue = iri("http://example.com/graph");

        // When
        Statement statement = Models.createStatement(subjectValue, predicateValue, objectValue, graphValue);

        // Then
        Statement expected = statement(
                iri("http://example.com/subject"),
                iri("http://example.com/predicate"),
                literal("object"),
                iri("http://example.com/graph"));
        assertThat(statement).isEqualTo(expected);
    }

    @Test
    void givenValuesWithoutGraph_whenCreateStatement_thenReturnStatement() {
        // Given
        Value subjectValue = iri("http://example.com/subject");
        Value predicateValue = iri("http://example.com/predicate");
        Value objectValue = literal("object");

        // When
        Statement statement = Models.createStatement(subjectValue, predicateValue, objectValue, null);

        // Then
        Statement expected = statement(
                iri("http://example.com/subject"), iri("http://example.com/predicate"), literal("object"), null);
        assertThat(statement).isEqualTo(expected);
    }

    @Test
    void givenIncorrectSubject_whenCreateStatement_thenThrowException() {
        // Given
        Value subjectValue = literal("subject");
        Value predicateValue = iri("http://example.com/predicate");
        Value objectValue = literal("object");
        Value graphValue = iri("http://example.com/graph");

        // When
        Throwable modelsException = assertThrows(
                ModelsException.class,
                () -> Models.createStatement(subjectValue, predicateValue, objectValue, graphValue));

        // Then
        assertThat(modelsException.getMessage())
                .isEqualTo("Expected subjectValue `\"subject\"` to be instance of Resource, "
                        + "but was org.eclipse.rdf4j.model.impl.SimpleLiteral");
    }

    @Test
    void givenIncorrectPredicate_whenCreateStatement_thenThrowException() {
        // Given
        Value subjectValue = iri("http://example.com/subject");
        Value predicateValue = literal("predicate");
        Value objectValue = literal("object");
        Value graphValue = iri("http://example.com/graph");

        // When
        Throwable modelsException = assertThrows(
                ModelsException.class,
                () -> Models.createStatement(subjectValue, predicateValue, objectValue, graphValue));

        // Then
        assertThat(modelsException.getMessage())
                .isEqualTo("Expected predicateValue `\"predicate\"` to be instance of IRI, "
                        + "but was org.eclipse.rdf4j.model.impl.SimpleLiteral");
    }

    @Test
    void givenIncorrectGraph_whenCreateStatement_thenThrowException() {
        // Given
        Value subjectValue = iri("http://example.com/subject");
        Value predicateValue = iri("http://example.com/predicate");
        Value objectValue = literal("object");
        Value graphValue = literal("graph");

        // When
        Throwable modelsException = assertThrows(
                ModelsException.class,
                () -> Models.createStatement(subjectValue, predicateValue, objectValue, graphValue));

        // Then
        assertThat(modelsException.getMessage())
                .isEqualTo("Expected graphValue `\"graph\"` to be instance of Resource, but "
                        + "was org.eclipse.rdf4j.model.impl.SimpleLiteral");
    }

    @Test
    void givenValueSets_whenAllArgsStreamCartesianProductStatements_thenReturnStatementStream() {
        // Given
        Set<Resource> subjects = Set.of(iri("http://example.com/subject1"), iri("http://example.com/subject2"));
        Set<IRI> predicates = Set.of(iri("http://example.com/predicate1"), iri("http://example.com/predicate2"));
        Set<? extends Value> objects = Set.of(literal("object1"), literal("object2"), literal("object3"));
        Set<Resource> graphs = Set.of(iri("http://example.com/graph1"), iri("http://example.com/graph2"));

        // When
        Stream<Statement> statementStream = Models.streamCartesianProductStatements(
                subjects,
                predicates,
                objects,
                graphs,
                DEFAULT_GRAPH_MODIFIER,
                getValueFactory(),
                statementConsumer1,
                statementConsumer2);

        // Then
        Model expected = new ModelBuilder()
                .namedGraph(iri("http://example.com/graph1"))
                .subject(iri("http://example.com/subject1"))
                .add(iri("http://example.com/predicate1"), literal("object1"))
                .add(iri("http://example.com/predicate1"), literal("object2"))
                .add(iri("http://example.com/predicate1"), literal("object3"))
                .add(iri("http://example.com/predicate2"), literal("object1"))
                .add(iri("http://example.com/predicate2"), literal("object2"))
                .add(iri("http://example.com/predicate2"), literal("object3"))
                .subject(iri("http://example.com/subject2"))
                .add(iri("http://example.com/predicate1"), literal("object1"))
                .add(iri("http://example.com/predicate1"), literal("object2"))
                .add(iri("http://example.com/predicate1"), literal("object3"))
                .add(iri("http://example.com/predicate2"), literal("object1"))
                .add(iri("http://example.com/predicate2"), literal("object2"))
                .add(iri("http://example.com/predicate2"), literal("object3"))
                .namedGraph(iri("http://example.com/graph2"))
                .subject(iri("http://example.com/subject1"))
                .add(iri("http://example.com/predicate1"), literal("object1"))
                .add(iri("http://example.com/predicate1"), literal("object2"))
                .add(iri("http://example.com/predicate1"), literal("object3"))
                .add(iri("http://example.com/predicate2"), literal("object1"))
                .add(iri("http://example.com/predicate2"), literal("object2"))
                .add(iri("http://example.com/predicate2"), literal("object3"))
                .subject(iri("http://example.com/subject2"))
                .add(iri("http://example.com/predicate1"), literal("object1"))
                .add(iri("http://example.com/predicate1"), literal("object2"))
                .add(iri("http://example.com/predicate1"), literal("object3"))
                .add(iri("http://example.com/predicate2"), literal("object1"))
                .add(iri("http://example.com/predicate2"), literal("object2"))
                .add(iri("http://example.com/predicate2"), literal("object3"))
                .build();

        assertThat(statementStream.collect(ModelCollector.toModel())).isEqualTo(expected);
        verify(statementConsumer1, times(24)).accept(any());
        verify(statementConsumer2, times(24)).accept(any());
    }

    @Test
    void givenValueSetsWithoutGraphs_whenAllArgsStreamCartesianProductStatements_thenReturnStatementStream() {
        // Given
        Set<Resource> subjects = Set.of(iri("http://example.com/subject1"), iri("http://example.com/subject2"));
        Set<IRI> predicates = Set.of(iri("http://example.com/predicate1"), iri("http://example.com/predicate2"));
        Set<? extends Value> objects = Set.of(literal("object1"), literal("object2"), literal("object3"));
        Set<Resource> graphs = Set.of();

        // When
        Stream<Statement> statementStream = Models.streamCartesianProductStatements(
                subjects,
                predicates,
                objects,
                graphs,
                DEFAULT_GRAPH_MODIFIER,
                getValueFactory(),
                statementConsumer1,
                statementConsumer2);

        // Then
        Model expected = new ModelBuilder()
                .subject(iri("http://example.com/subject1"))
                .add(iri("http://example.com/predicate1"), literal("object1"))
                .add(iri("http://example.com/predicate1"), literal("object2"))
                .add(iri("http://example.com/predicate1"), literal("object3"))
                .add(iri("http://example.com/predicate2"), literal("object1"))
                .add(iri("http://example.com/predicate2"), literal("object2"))
                .add(iri("http://example.com/predicate2"), literal("object3"))
                .subject(iri("http://example.com/subject2"))
                .add(iri("http://example.com/predicate1"), literal("object1"))
                .add(iri("http://example.com/predicate1"), literal("object2"))
                .add(iri("http://example.com/predicate1"), literal("object3"))
                .add(iri("http://example.com/predicate2"), literal("object1"))
                .add(iri("http://example.com/predicate2"), literal("object2"))
                .add(iri("http://example.com/predicate2"), literal("object3"))
                .build();

        assertThat(statementStream.collect(ModelCollector.toModel())).isEqualTo(expected);
        verify(statementConsumer1, times(12)).accept(any());
        verify(statementConsumer2, times(12)).accept(any());
    }

    @Test
    void givenValueSets_whenStreamCartesianProductStatements_thenReturnStatementStream() {
        // Given
        Set<Resource> subjects = Set.of(iri("http://example.com/subject1"), iri("http://example.com/subject2"));
        Set<IRI> predicates = Set.of(iri("http://example.com/predicate1"), iri("http://example.com/predicate2"));
        Set<? extends Value> objects = Set.of(literal("object1"), literal("object2"), literal("object3"));
        Set<Resource> graphs = Set.of(iri("http://example.com/graph1"), iri("http://example.com/graph2"));

        // When
        Stream<Statement> statementStream =
                Models.streamCartesianProductStatements(subjects, predicates, objects, graphs);

        // Then
        Model expected = new ModelBuilder()
                .namedGraph(iri("http://example.com/graph1"))
                .subject(iri("http://example.com/subject1"))
                .add(iri("http://example.com/predicate1"), literal("object1"))
                .add(iri("http://example.com/predicate1"), literal("object2"))
                .add(iri("http://example.com/predicate1"), literal("object3"))
                .add(iri("http://example.com/predicate2"), literal("object1"))
                .add(iri("http://example.com/predicate2"), literal("object2"))
                .add(iri("http://example.com/predicate2"), literal("object3"))
                .subject(iri("http://example.com/subject2"))
                .add(iri("http://example.com/predicate1"), literal("object1"))
                .add(iri("http://example.com/predicate1"), literal("object2"))
                .add(iri("http://example.com/predicate1"), literal("object3"))
                .add(iri("http://example.com/predicate2"), literal("object1"))
                .add(iri("http://example.com/predicate2"), literal("object2"))
                .add(iri("http://example.com/predicate2"), literal("object3"))
                .namedGraph(iri("http://example.com/graph2"))
                .subject(iri("http://example.com/subject1"))
                .add(iri("http://example.com/predicate1"), literal("object1"))
                .add(iri("http://example.com/predicate1"), literal("object2"))
                .add(iri("http://example.com/predicate1"), literal("object3"))
                .add(iri("http://example.com/predicate2"), literal("object1"))
                .add(iri("http://example.com/predicate2"), literal("object2"))
                .add(iri("http://example.com/predicate2"), literal("object3"))
                .subject(iri("http://example.com/subject2"))
                .add(iri("http://example.com/predicate1"), literal("object1"))
                .add(iri("http://example.com/predicate1"), literal("object2"))
                .add(iri("http://example.com/predicate1"), literal("object3"))
                .add(iri("http://example.com/predicate2"), literal("object1"))
                .add(iri("http://example.com/predicate2"), literal("object2"))
                .add(iri("http://example.com/predicate2"), literal("object3"))
                .build();

        assertThat(statementStream.collect(ModelCollector.toModel())).isEqualTo(expected);
    }

    @Test
    void givenEmptyTripleValueSet_whenCreateStatement_thenThrowException() {
        // Given
        Set<Resource> subjects = Set.of();
        Set<IRI> predicates = Set.of(iri("http://example.com/predicate1"), iri("http://example.com/predicate2"));
        Set<? extends Value> objects = Set.of(literal("object1"), literal("object2"), literal("object3"));
        Set<Resource> graphs = Set.of();
        var valueFactory = getValueFactory();

        // When
        Throwable modelsException = assertThrows(
                ModelsException.class,
                () -> Models.streamCartesianProductStatements(
                        subjects,
                        predicates,
                        objects,
                        graphs,
                        DEFAULT_GRAPH_MODIFIER,
                        valueFactory,
                        statementConsumer1,
                        statementConsumer2));

        // Then
        assertThat(modelsException.getMessage())
                .isEqualTo("Could not create cartesian product statements because at least "
                        + "one of subjects, predicates or objects was empty.");
    }

    @Test
    void remapBlanksForGraph_remapsAllBlankNodes_andPlacesInGraph() {
        // Given
        var vf = getValueFactory();
        var bnode1 = vf.createBNode("b1");
        var bnode2 = vf.createBNode("b2");
        var graph = iri("http://example.com/graph1");

        var model = Stream.of(
                        vf.createStatement(
                                bnode1, iri("http://www.w3.org/1999/02/22-rdf-syntax-ns#first"), literal("1")),
                        vf.createStatement(bnode1, iri("http://www.w3.org/1999/02/22-rdf-syntax-ns#rest"), bnode2),
                        vf.createStatement(
                                bnode2, iri("http://www.w3.org/1999/02/22-rdf-syntax-ns#first"), literal("2")),
                        vf.createStatement(
                                bnode2,
                                iri("http://www.w3.org/1999/02/22-rdf-syntax-ns#rest"),
                                iri("http://www.w3.org/1999/02/22-rdf-syntax-ns#nil")))
                .collect(ModelCollector.toModel());

        // When
        var result = Models.remapBlanksForGraph(model, graph, vf);
        var bnodeMap = result.getKey();
        var remappedModel = result.getValue();

        // Then
        // All blank nodes should be remapped
        assertThat(bnodeMap)
                .hasSize(2)
                .containsKey(bnode1)
                .containsKey(bnode2)
                // Remapped blank nodes should be different from originals
                .doesNotContainEntry(bnode1, bnode1)
                .doesNotContainEntry(bnode2, bnode2);

        // All statements should be in the target graph
        assertThat(remappedModel)
                .hasSize(4)
                .allMatch(stmt -> graph.equals(stmt.getContext()))
                .noneMatch(stmt -> stmt.getSubject().equals(bnode1)
                        || stmt.getSubject().equals(bnode2)
                        || stmt.getObject().equals(bnode1)
                        || stmt.getObject().equals(bnode2));
    }

    @Test
    void remapBlanksForGraph_preservesNonBlankNodes() {
        // Given
        var vf = getValueFactory();
        var subject = iri("http://example.com/subject");
        var bnode = vf.createBNode("b1");
        var graph = iri("http://example.com/graph1");

        var model = Stream.of(
                        vf.createStatement(subject, iri("http://example.com/pred"), bnode),
                        vf.createStatement(bnode, iri("http://example.com/val"), literal("v")))
                .collect(ModelCollector.toModel());

        // When
        var result = Models.remapBlanksForGraph(model, graph, vf);
        var remappedModel = result.getValue();

        // Then
        // IRI subject should be preserved
        assertThat(remappedModel.stream().anyMatch(stmt -> stmt.getSubject().equals(subject)))
                .isTrue();
        // Literal object should be preserved
        assertThat(remappedModel.stream().anyMatch(stmt -> stmt.getObject().equals(literal("v"))))
                .isTrue();
    }
}
