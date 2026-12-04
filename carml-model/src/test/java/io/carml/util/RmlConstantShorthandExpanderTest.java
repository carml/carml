package io.carml.util;

import static org.assertj.core.api.Assertions.assertThat;

import com.google.common.collect.Iterators;
import io.carml.vocab.Rdf.Rr;
import org.eclipse.rdf4j.model.BNode;
import org.eclipse.rdf4j.model.IRI;
import org.eclipse.rdf4j.model.Model;
import org.eclipse.rdf4j.model.Resource;
import org.eclipse.rdf4j.model.Statement;
import org.eclipse.rdf4j.model.ValueFactory;
import org.eclipse.rdf4j.model.impl.LinkedHashModel;
import org.eclipse.rdf4j.model.impl.SimpleValueFactory;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class RmlConstantShorthandExpanderTest {

    private static final RmlConstantShorthandExpander SHORTHAND_EXPANDER = new RmlConstantShorthandExpander();

    private static final ValueFactory VF = SimpleValueFactory.getInstance();

    private static final String NS = "http://test.org/";

    private static final IRI TM = VF.createIRI(NS + "someTriplesMap");

    private static final IRI SM = VF.createIRI(NS + "someSubjectMap");

    private static final IRI POM = VF.createIRI(NS + "somePredicateObjectMap");

    Model model;

    @BeforeEach
    void setupModel() {
        model = new LinkedHashModel();
    }

    @Test
    void expander_givenSubjectShorthand_ShouldExpandCorrectly() {
        Statement toExpand = VF.createStatement(TM, Rr.subject, SM);
        expandAndTestShorthandStatement(toExpand, Rr.subjectMap);
    }

    @Test
    void expander_givenPredicateShorthand_ShouldExpandCorrectly() {
        IRI predicateMapValue = VF.createIRI(NS + "somePredicateMap");
        Statement toExpand = VF.createStatement(POM, Rr.predicate, predicateMapValue);
        expandAndTestShorthandStatement(toExpand, Rr.predicateMap);
    }

    @Test
    void expander_givenObjectShorthand_ShouldExpandCorrectly() {
        IRI objectMapValue = VF.createIRI(NS + "someObjectMap");
        Statement toExpand = VF.createStatement(POM, Rr.object, objectMapValue);
        expandAndTestShorthandStatement(toExpand, Rr.objectMap);
    }

    @Test
    void expander_givenGraphShorthand_ShouldExpandCorrectly() {
        IRI graphMapValue = VF.createIRI(NS + "someGraphMap");
        Statement toExpand = VF.createStatement(SM, Rr.graph, graphMapValue);
        expandAndTestShorthandStatement(toExpand, Rr.graphMap);
    }

    @Test
    void expander_givenShorthandWithContext_ShouldHaveContextOnExpandedStatements() {
        IRI context = VF.createIRI(NS + "someContext");
        Statement toExpand = VF.createStatement(TM, Rr.subject, SM, context);
        Model expanded = expandAndTestShorthandStatement(toExpand, Rr.subjectMap);

        int nrOfStatementsWithContext =
                (int) expanded.stream().filter(st -> st.getContext() != null).count();

        assertThat(nrOfStatementsWithContext).isEqualTo(2);

        assertThat(expanded.contexts()).hasSize(1).contains(context);
    }

    private Model expandAndTestShorthandStatement(Statement toExpand, IRI expandedPredicate) {
        model.add(toExpand);
        Model expanded = SHORTHAND_EXPANDER.apply(model);
        assertThat(expanded).hasSize(2);

        Statement firstStatement = Iterators.getOnlyElement(
                expanded.filter(null, expandedPredicate, null).iterator());
        assertThat(firstStatement.getSubject()).isEqualTo(toExpand.getSubject());
        assertThat(firstStatement.getObject()).isInstanceOf(BNode.class);

        Statement otherSt = Iterators.getOnlyElement(expanded.filter((Resource) firstStatement.getObject(), null, null)
                .iterator());
        assertThat(otherSt.getPredicate()).isEqualTo(Rr.constant);
        assertThat(otherSt.getObject()).isEqualTo(toExpand.getObject());

        return expanded;
    }
}
