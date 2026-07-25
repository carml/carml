package io.carml.engine.rdf;

import static org.assertj.core.api.Assertions.assertThat;
import static org.eclipse.rdf4j.model.util.Values.iri;

import io.carml.engine.TermGeneratorFactoryException;
import io.carml.logicalsourceresolver.DatatypeMapper;
import io.carml.logicalsourceresolver.ExpressionEvaluation;
import io.carml.model.PredicateMap;
import io.carml.model.impl.CarmlPredicateMap;
import io.carml.model.impl.template.TemplateParser;
import java.text.Normalizer;
import java.util.List;
import java.util.Optional;
import org.eclipse.rdf4j.common.net.ParsedIRI;
import org.eclipse.rdf4j.model.impl.SimpleValueFactory;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

/**
 * That the fast path actually <em>engages</em> — as opposed to producing the right answer, which the
 * validating path does too.
 *
 * <p>This exists because no other always-run test can tell the difference. Stubbing the
 * classification to return {@link IriTermStrategy#VALIDATE} for everything — disabling the
 * optimization outright — leaves the whole equivalence sweep and every fast-path generation test
 * green, since both paths generate the same terms by construction. What distinguishes them is
 * observable only as work not done, so it is asserted here directly: a claimed template must
 * construct no {@link ParsedIRI} per row.
 *
 * <p>The generators are built outside the intercepting scope on purpose. Classifying a template
 * parses probe IRIs, and that is exactly the once-per-term-map cost the per-row saving buys.
 */
class IriTermFastPathEngagementTest {

    private static final int ROWS = 50;

    private static final DatatypeMapper NO_DATATYPE = reference -> Optional.empty();

    private static final RdfTermGeneratorFactory FACTORY = RdfTermGeneratorFactory.of(RdfTermGeneratorConfig.builder()
            .baseIri(iri("http://example.org/"))
            .valueFactory(SimpleValueFactory.getInstance())
            .normalizationForm(Normalizer.Form.NFC)
            .iriUpperCasePercentEncoding(true)
            .build());

    private static PredicateMap templateMap(String template) {
        return CarmlPredicateMap.builder()
                .template(TemplateParser.getInstance().parse(template))
                .build();
    }

    private static long parsedIrisConstructedPerRow(PredicateMap termMap) {
        var generator = FACTORY.getPredicateGenerator(termMap);

        try (var parsedIris = Mockito.mockConstruction(ParsedIRI.class)) {
            for (var row = 0; row < ROWS; row++) {
                try {
                    generator.apply(rowEvaluation(row), NO_DATATYPE);
                } catch (TermGeneratorFactoryException expected) {
                    // Every lexical form reads as invalid while ParsedIRI is intercepted, so the
                    // validating path fails. Only how often it was reached matters here.
                }
            }
            return parsedIris.constructed().size() / ROWS;
        }
    }

    private static ExpressionEvaluation rowEvaluation(int row) {
        return reference -> Optional.of(List.of(String.valueOf(row)));
    }

    @Test
    void absoluteTemplate_parsesNoIriPerRow() {
        assertThat(parsedIrisConstructedPerRow(templateMap("http://example.org/person/{id}")))
                .isZero();
    }

    @Test
    void basePrefixedTemplate_parsesNoIriPerRow() {
        assertThat(parsedIrisConstructedPerRow(templateMap("person/{id}"))).isZero();
    }

    @Test
    void unprovableTemplate_stillParsesPerRow() {
        // The control: without this, a classification that claims nothing at all would satisfy the
        // two assertions above.
        assertThat(parsedIrisConstructedPerRow(templateMap("http://example.org:{id}/person")))
                .isPositive();
    }

    @Test
    void referenceTermMap_stillParsesPerRow() {
        // References are deliberately never claimed: their values reach the lexical form unencoded,
        // so validating them is a real data check rather than a foregone conclusion.
        assertThat(parsedIrisConstructedPerRow(
                        CarmlPredicateMap.builder().reference("id").build()))
                .isPositive();
    }
}
