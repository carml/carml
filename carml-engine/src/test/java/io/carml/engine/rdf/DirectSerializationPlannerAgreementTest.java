package io.carml.engine.rdf;

import static org.assertj.core.api.Assertions.assertThat;

import io.carml.logicalview.EvaluationContext;
import io.carml.logicalview.directserialization.DirectPlanRequest;
import io.carml.logicalview.directserialization.DirectSerializationPlanner;
import io.carml.logicalview.directserialization.FieldKind;
import io.carml.logicalview.directserialization.FieldTypeOracle;
import io.carml.logicalview.directserialization.Ineligibility;
import io.carml.logicalview.directserialization.IneligibilityReason;
import io.carml.logicalview.directserialization.OutputFormat;
import io.carml.model.SubjectMap;
import io.carml.model.TriplesMap;
import io.carml.model.impl.CarmlLogicalView;
import io.carml.model.impl.CarmlObjectMap;
import io.carml.model.impl.CarmlPredicateMap;
import io.carml.model.impl.CarmlPredicateObjectMap;
import io.carml.model.impl.CarmlSubjectMap;
import io.carml.model.impl.CarmlTriplesMap;
import io.carml.model.impl.template.TemplateParser;
import java.text.Normalizer;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Stream;
import org.eclipse.rdf4j.model.BNode;
import org.eclipse.rdf4j.model.IRI;
import org.eclipse.rdf4j.model.ValueFactory;
import org.eclipse.rdf4j.model.impl.SimpleValueFactory;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * The planner in {@code carml-logical-view} reimplements two questions the engine already answers,
 * because the engine depends on that module and not the other way round. This test is the only place
 * that sees both, so it is where the two are held together.
 *
 * <p>Only one direction is asserted. The planner is deliberately the stricter of the pair — it probes
 * a wider value alphabet — so a template it accepts must be one the engine would emit as-is, while a
 * template the engine proves absolute may still be refused by the planner. Refusal costs a fallback;
 * the converse would cost wrong output.
 */
class DirectSerializationPlannerAgreementTest {

    /** Asserts every field is a plain string column, which the corpus's fixtures satisfy. */
    private static final FieldTypeOracle ALL_VARCHAR = fieldName -> FieldKind.VARCHAR;

    private static final ValueFactory VF = SimpleValueFactory.getInstance();

    private static final IRI BASE_IRI = VF.createIRI("http://base.example.org/");

    private static final List<String> TEMPLATE_CORPUS = List.of(
            "http://example.org/item/{id}",
            "http://example.org/{a}/{b}",
            "http://example.org/item/{id}?q={q}#{f}",
            "https://example.org:8080/x/{id}",
            "urn:example:{id}",
            "item/{id}",
            "{id}",
            "http://{host}.example.org/item",
            "http://example.org/{a}/{b}/{c}/{d}/{e}/{f}/{g}/{h}",
            "http://example.org/{a}/{b}/{c}/{d}/{e}/{f}/{g}/{h}/{i}",
            "htt{p}://example.org/item",
            "http:{a}//{b}",
            "http://example.org/%4{x}",
            "http://example.org/fixed");

    private final DirectSerializationPlanner planner = DirectSerializationPlanner.create();

    static Stream<String> templateCorpus() {
        return TEMPLATE_CORPUS.stream();
    }

    /**
     * Without this, the implication below would hold vacuously if the planner started refusing
     * everything: its assertion only runs on the templates the planner accepts.
     */
    @Test
    void templateCorpus_containsBothVerdicts() {
        var eligible = TEMPLATE_CORPUS.stream()
                .filter(templateString -> isEligible(triplesMapWith(templateSubject(templateString))))
                .toList();

        assertThat(eligible).isNotEmpty();
        assertThat(eligible).hasSizeLessThan(TEMPLATE_CORPUS.size());
    }

    @ParameterizedTest
    @MethodSource("templateCorpus")
    void plannerAcceptingATemplate_impliesTheEngineProvesItAbsolute(String templateString) {
        var subjectMap = templateSubject(templateString);

        if (!isEligible(triplesMapWith(subjectMap))) {
            return;
        }

        assertThat(IriTermStrategy.classify(subjectMap, BASE_IRI, Set.of()))
                .as("the planner accepted '%s', so the engine must emit its rendered form as-is", templateString)
                .isEqualTo(IriTermStrategy.ABSOLUTE);
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "template-with-expression",
                "template-without-expression",
                "reference",
                "constant",
                "absent-expression"
            })
    void plannerBlankNodeSubjectVerdict_matchesWhatTheEngineGenerates(String shape) {
        var subjectMap = subjectMapOfShape(shape);

        var plannerSaysBlankNode =
                reasonsOf(triplesMapWith(subjectMap)).contains(IneligibilityReason.GENERATED_BLANK_NODE_SUBJECT);

        assertThat(plannerSaysBlankNode)
                .as("subject map shape '%s'", shape)
                .isEqualTo(engineGeneratesBlankNode(subjectMap));
    }

    /**
     * Applies the engine's own subject generator against a row in which nothing evaluates. A subject
     * map the engine treats as blank yields one freshly generated blank node regardless of the row;
     * every other shape yields either its constant or nothing at all.
     */
    private static boolean engineGeneratesBlankNode(SubjectMap subjectMap) {
        var config = RdfTermGeneratorConfig.builder()
                .baseIri(BASE_IRI)
                .valueFactory(VF)
                .normalizationForm(Normalizer.Form.NFC)
                .iriUpperCasePercentEncoding(true)
                .build();

        var terms = RdfTermGeneratorFactory.of(config)
                .getSubjectGenerator(subjectMap)
                .apply(expression -> Optional.empty(), null);

        return terms.size() == 1 && terms.get(0).getValue() instanceof BNode;
    }

    private static SubjectMap subjectMapOfShape(String shape) {
        return switch (shape) {
            case "template-with-expression" -> templateSubject("http://example.org/item/{id}");
            case "template-without-expression" -> templateSubject("http://example.org/fixed");
            case "reference" -> CarmlSubjectMap.builder().reference("id").build();
            case "constant" ->
                CarmlSubjectMap.builder()
                        .constant(VF.createIRI("http://example.org/item/1"))
                        .build();
            case "absent-expression" -> CarmlSubjectMap.builder().build();
            default -> throw new IllegalArgumentException("unknown shape " + shape);
        };
    }

    private static SubjectMap templateSubject(String templateString) {
        return CarmlSubjectMap.builder()
                .template(TemplateParser.getInstance().parse(templateString))
                .build();
    }

    /** The predicate-object map is only here so the mapping has a statement to plan. */
    private static TriplesMap triplesMapWith(SubjectMap subjectMap) {
        return CarmlTriplesMap.builder()
                .subjectMap(subjectMap)
                .predicateObjectMap(CarmlPredicateObjectMap.builder()
                        .predicateMap(CarmlPredicateMap.builder()
                                .constant(VF.createIRI("http://example.org/name"))
                                .build())
                        .objectMap(CarmlObjectMap.builder().reference("name").build())
                        .build())
                .build();
    }

    private boolean isEligible(TriplesMap triplesMap) {
        return planner.plan(request(triplesMap)).isEligible();
    }

    private List<IneligibilityReason> reasonsOf(TriplesMap triplesMap) {
        return planner.plan(request(triplesMap)).ineligibilities().stream()
                .map(Ineligibility::reason)
                .toList();
    }

    private static DirectPlanRequest request(TriplesMap triplesMap) {
        return new DirectPlanRequest(
                triplesMap,
                CarmlLogicalView.builder().build(),
                EvaluationContext.defaults(),
                triplesMap.getPredicateObjectMaps(),
                OutputFormat.NTRIPLES,
                ALL_VARCHAR,
                true);
    }
}
