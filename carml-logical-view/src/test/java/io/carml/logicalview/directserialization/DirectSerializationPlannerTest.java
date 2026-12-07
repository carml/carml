package io.carml.logicalview.directserialization;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

import io.carml.logicalview.DedupStrategy;
import io.carml.logicalview.EvaluationContext;
import io.carml.model.BaseObjectMap;
import io.carml.model.Condition;
import io.carml.model.LogicalTarget;
import io.carml.model.LogicalView;
import io.carml.model.LogicalViewJoin;
import io.carml.model.PredicateObjectMap;
import io.carml.model.SubjectMap;
import io.carml.model.Template;
import io.carml.model.TermType;
import io.carml.model.TriplesMap;
import io.carml.model.impl.CarmlDatatypeMap;
import io.carml.model.impl.CarmlExpressionField;
import io.carml.model.impl.CarmlGraphMap;
import io.carml.model.impl.CarmlIriSafeAnnotation;
import io.carml.model.impl.CarmlLanguageMap;
import io.carml.model.impl.CarmlLogicalView;
import io.carml.model.impl.CarmlObjectMap;
import io.carml.model.impl.CarmlPredicateMap;
import io.carml.model.impl.CarmlPredicateObjectMap;
import io.carml.model.impl.CarmlRefObjectMap;
import io.carml.model.impl.CarmlSubjectMap;
import io.carml.model.impl.CarmlTriplesMap;
import io.carml.model.impl.template.TemplateParser;
import io.carml.util.RdfValues;
import io.carml.vocab.Rdf;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import org.eclipse.rdf4j.model.IRI;
import org.eclipse.rdf4j.model.ValueFactory;
import org.eclipse.rdf4j.model.impl.SimpleValueFactory;
import org.eclipse.rdf4j.model.vocabulary.RDF;
import org.eclipse.rdf4j.model.vocabulary.XSD;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

class DirectSerializationPlannerTest {

    /**
     * Asserts every field is a plain string column. True of the fixtures here, and deliberately not
     * offered by the SPI: only the view's own schema can answer this for a real source.
     */
    private static final FieldTypeOracle ALL_VARCHAR = fieldName -> FieldKind.VARCHAR;

    private static final ValueFactory VF = SimpleValueFactory.getInstance();

    private static final IRI EX_NAME = VF.createIRI("http://example.org/name");

    private static final IRI EX_ITEM = VF.createIRI("http://example.org/Item");

    private static final IRI EX_THING = VF.createIRI("http://example.org/Thing");

    private static final IRI EX_VALUE = VF.createIRI("http://example.org/value");

    private static final IRI EX_GRAPH = VF.createIRI("http://example.org/graph");

    private final DirectSerializationPlanner planner = DirectSerializationPlanner.create();

    // ------------------------------------------------------------ the KROWN flat shape

    @Test
    void plan_krownFlatCsvMapping_isEligibleWithExactlyTwoGuards() {
        var triplesMap = CarmlTriplesMap.builder()
                .subjectMap(templateSubject("http://example.org/item/{id}"))
                .predicateObjectMap(
                        pom(RDF.TYPE, CarmlObjectMap.builder().constant(EX_ITEM).build()))
                .predicateObjectMap(
                        pom(EX_NAME, CarmlObjectMap.builder().reference("name").build()))
                .predicateObjectMap(pom(
                        EX_VALUE,
                        CarmlObjectMap.builder()
                                .reference("value")
                                .datatypeMap(CarmlDatatypeMap.builder()
                                        .constant(XSD.INTEGER)
                                        .build())
                                .build()))
                .build();

        var result = planner.plan(request(triplesMap));

        assertThat(result.isEligible()).isTrue();
        var plan = result.plan().orElseThrow();
        assertThat(plan.subject()).isInstanceOf(TermRecipe.TemplateIri.class);
        assertThat(plan.branches()).hasSize(3);
        assertThat(plan.dedup()).isEqualTo(DedupPlan.NONE);
        assertThat(plan.guards())
                .containsExactlyInAnyOrder(
                        new Guard(GuardKind.IRI_SAFE_ASCII, "id"), new Guard(GuardKind.CANONICAL_XSD_INTEGER, "value"));
    }

    @Test
    void plan_krownFlatCsvMapping_marksEveryReferencedFieldNonNullPerBranch() {
        var triplesMap = CarmlTriplesMap.builder()
                .subjectMap(templateSubject("http://example.org/item/{id}"))
                .predicateObjectMap(
                        pom(EX_NAME, CarmlObjectMap.builder().reference("name").build()))
                .build();

        var plan = planner.plan(request(triplesMap)).plan().orElseThrow();

        assertThat(plan.branches()).hasSize(1);
        assertThat(plan.branches().get(0).requiredNonNullFields()).containsExactlyInAnyOrder("id", "name");
    }

    @Test
    void plan_templatePredicateMap_marksItsFieldNonNull() {
        var triplesMap = CarmlTriplesMap.builder()
                .subjectMap(templateSubject("http://example.org/item/{id}"))
                .predicateObjectMap(CarmlPredicateObjectMap.builder()
                        .predicateMap(CarmlPredicateMap.builder()
                                .template(template("http://example.org/p/{pid}"))
                                .build())
                        .objectMap(CarmlObjectMap.builder().reference("name").build())
                        .build())
                .build();

        var plan = planner.plan(request(triplesMap)).plan().orElseThrow();

        assertThat(plan.branches().get(0).requiredNonNullFields()).containsExactlyInAnyOrder("id", "pid", "name");
        assertThat(plan.guards())
                .contains(new Guard(GuardKind.IRI_SAFE_ASCII, "pid"), new Guard(GuardKind.IRI_SAFE_ASCII, "id"));
    }

    @Test
    void plan_templateGraphMap_marksItsFieldNonNull() {
        var triplesMap = CarmlTriplesMap.builder()
                .subjectMap(templateSubject("http://example.org/item/{id}"))
                .predicateObjectMap(CarmlPredicateObjectMap.builder()
                        .predicateMap(
                                CarmlPredicateMap.builder().constant(EX_NAME).build())
                        .objectMap(CarmlObjectMap.builder().reference("name").build())
                        .graphMap(CarmlGraphMap.builder()
                                .template(template("http://example.org/g/{gid}"))
                                .build())
                        .build())
                .build();

        var plan = planner.plan(request(triplesMap, OutputFormat.NQUADS)).plan().orElseThrow();

        assertThat(plan.branches().get(0).requiredNonNullFields()).containsExactlyInAnyOrder("id", "name", "gid");
        assertThat(plan.guards()).contains(new Guard(GuardKind.IRI_SAFE_ASCII, "gid"));
    }

    @Test
    void plan_subjectTemplateFieldUsedByEveryBranch_yieldsOneGuard() {
        var triplesMap = CarmlTriplesMap.builder()
                .subjectMap(templateSubject("http://example.org/item/{id}"))
                .predicateObjectMap(
                        pom(EX_NAME, CarmlObjectMap.builder().reference("a").build()))
                .predicateObjectMap(
                        pom(EX_VALUE, CarmlObjectMap.builder().reference("b").build()))
                .build();

        var plan = planner.plan(request(triplesMap)).plan().orElseThrow();

        assertThat(plan.guards()).containsExactly(new Guard(GuardKind.IRI_SAFE_ASCII, "id"));
    }

    // ----------------------------------------------------------------- class triples

    @Test
    void plan_subjectMapWithClasses_addsTypeBranches() {
        var triplesMap = CarmlTriplesMap.builder()
                .subjectMap(CarmlSubjectMap.builder()
                        .template(template("http://example.org/item/{id}"))
                        .clazz(EX_ITEM)
                        .build())
                .predicateObjectMap(
                        pom(EX_NAME, CarmlObjectMap.builder().reference("name").build()))
                .build();

        var plan = planner.plan(request(triplesMap)).plan().orElseThrow();

        assertThat(plan.branches()).hasSize(2);
        assertThat(plan.branches().get(0).predicate()).isEqualTo(new TermRecipe.ConstantIri(RDF.TYPE.stringValue()));
        assertThat(plan.branches().get(0).object()).isEqualTo(new TermRecipe.ConstantIri(EX_ITEM.stringValue()));
        assertThat(plan.branches().get(0).requiredNonNullFields()).containsExactly("id");
    }

    @Test
    void plan_subjectMapWithTwoClasses_addsOneTypeBranchEach() {
        var triplesMap = CarmlTriplesMap.builder()
                .subjectMap(CarmlSubjectMap.builder()
                        .template(template("http://example.org/item/{id}"))
                        .clazz(EX_ITEM)
                        .clazz(EX_THING)
                        .build())
                .build();

        var plan = planner.plan(request(triplesMap)).plan().orElseThrow();

        assertThat(plan.branches()).hasSize(2);
        assertThat(plan.branches())
                .extracting(PomBranch::object)
                .containsExactlyInAnyOrder(
                        new TermRecipe.ConstantIri(EX_ITEM.stringValue()),
                        new TermRecipe.ConstantIri(EX_THING.stringValue()));
    }

    @Test
    void plan_decompositionGroupThatDoesNotEmitClassTriples_omitsTypeBranches() {
        var triplesMap = CarmlTriplesMap.builder()
                .subjectMap(CarmlSubjectMap.builder()
                        .template(template("http://example.org/item/{id}"))
                        .clazz(EX_ITEM)
                        .build())
                .predicateObjectMap(
                        pom(EX_NAME, CarmlObjectMap.builder().reference("name").build()))
                .build();

        var plan = planner.plan(request(triplesMap, OutputFormat.NTRIPLES, ALL_VARCHAR, false))
                .plan()
                .orElseThrow();

        assertThat(plan.branches()).hasSize(1);
    }

    @Test
    void plan_noClassesAndNoPredicateObjectMaps_isIneligible() {
        var triplesMap = CarmlTriplesMap.builder()
                .subjectMap(templateSubject("http://example.org/item/{id}"))
                .build();

        assertThat(reasonsOf(planner.plan(request(triplesMap))))
                .containsExactly(IneligibilityReason.MAPPING_PRODUCES_NO_STATEMENTS);
    }

    /** Classes alone are statements, so a mapping with no predicate-object maps is still plannable. */
    @Test
    void plan_classesButNoPredicateObjectMaps_isEligible() {
        var triplesMap = CarmlTriplesMap.builder()
                .subjectMap(CarmlSubjectMap.builder()
                        .template(template("http://example.org/item/{id}"))
                        .clazz(EX_ITEM)
                        .build())
                .build();

        assertThat(planner.plan(request(triplesMap)).plan().orElseThrow().branches())
                .hasSize(1);
    }

    @Test
    void plan_classTriplesSuppressedLeavingNothingToEmit_isIneligible() {
        var triplesMap = CarmlTriplesMap.builder()
                .subjectMap(CarmlSubjectMap.builder()
                        .template(template("http://example.org/item/{id}"))
                        .clazz(EX_ITEM)
                        .build())
                .build();

        assertThat(reasonsOf(planner.plan(request(triplesMap, OutputFormat.NTRIPLES, ALL_VARCHAR, false))))
                .containsExactly(IneligibilityReason.MAPPING_PRODUCES_NO_STATEMENTS);
    }

    // ------------------------------------------------------------------- eligible rows

    @ParameterizedTest
    @MethodSource
    void plan_eligibleObjectMap_producesExpectedRecipe(String label, CarmlObjectMap objectMap, TermRecipe expected) {
        var triplesMap = CarmlTriplesMap.builder()
                .subjectMap(templateSubject("http://example.org/item/{id}"))
                .predicateObjectMap(pom(EX_NAME, objectMap))
                .build();

        var result = planner.plan(request(triplesMap));

        assertThat(result.ineligibilities()).as(label).isEmpty();
        assertThat(result.plan().orElseThrow().branches().get(0).object()).isEqualTo(expected);
    }

    static Stream<Arguments> plan_eligibleObjectMap_producesExpectedRecipe() {
        var customDatatype = VF.createIRI("http://example.org/myType");
        return Stream.of(
                Arguments.of(
                        "plain reference",
                        CarmlObjectMap.builder().reference("name").build(),
                        new TermRecipe.ReferenceLiteral("name", Optional.empty(), Optional.empty())),
                Arguments.of(
                        "reference with constant language",
                        CarmlObjectMap.builder()
                                .reference("name")
                                .languageMap(CarmlLanguageMap.builder()
                                        .constant(VF.createLiteral("en"))
                                        .build())
                                .build(),
                        new TermRecipe.ReferenceLiteral("name", Optional.of("en"), Optional.empty())),
                Arguments.of(
                        "reference with xsd:string",
                        CarmlObjectMap.builder()
                                .reference("name")
                                .datatypeMap(CarmlDatatypeMap.builder()
                                        .constant(XSD.STRING)
                                        .build())
                                .build(),
                        new TermRecipe.ReferenceLiteral(
                                "name", Optional.empty(), Optional.of(XSD.STRING.stringValue()))),
                Arguments.of(
                        "reference with a non-XSD datatype",
                        CarmlObjectMap.builder()
                                .reference("name")
                                .datatypeMap(CarmlDatatypeMap.builder()
                                        .constant(customDatatype)
                                        .build())
                                .build(),
                        new TermRecipe.ReferenceLiteral(
                                "name", Optional.empty(), Optional.of(customDatatype.stringValue()))),
                Arguments.of(
                        "constant IRI object",
                        CarmlObjectMap.builder().constant(EX_ITEM).build(),
                        new TermRecipe.ConstantIri(EX_ITEM.stringValue())),
                Arguments.of(
                        "constant plain literal object",
                        CarmlObjectMap.builder()
                                .constant(VF.createLiteral("hello"))
                                .build(),
                        new TermRecipe.ConstantLiteral(
                                "hello", Optional.empty(), Optional.of(XSD.STRING.stringValue()))),
                Arguments.of(
                        "constant language literal object",
                        CarmlObjectMap.builder()
                                .constant(VF.createLiteral("hello", "en"))
                                .build(),
                        new TermRecipe.ConstantLiteral("hello", Optional.of("en"), Optional.empty())),
                Arguments.of(
                        "template in literal position",
                        CarmlObjectMap.builder()
                                .template(template("{first} {last}"))
                                .termType(TermType.LITERAL)
                                .build(),
                        new TermRecipe.TemplateLiteral(
                                List.of(
                                        new TemplatePart.FieldRef("first"),
                                        new TemplatePart.Literal(" "),
                                        new TemplatePart.FieldRef("last")),
                                Optional.empty(),
                                Optional.empty())),
                Arguments.of(
                        "template in IRI object position",
                        CarmlObjectMap.builder()
                                .template(template("http://example.org/other/{ref}"))
                                .build(),
                        new TermRecipe.TemplateIri(List.of(
                                new TemplatePart.Literal("http://example.org/other/"),
                                new TemplatePart.FieldRef("ref")))),
                Arguments.of(
                        "template with only literal text",
                        CarmlObjectMap.builder()
                                .template(template("http://example.org/fixed"))
                                .build(),
                        new TermRecipe.TemplateIri(List.of(new TemplatePart.Literal("http://example.org/fixed")))));
    }

    /** A language tag makes the declared datatype unreachable, so it must not contribute a guard either. */
    @Test
    void plan_languageAndDatatypeBothDeclared_keepsTheLanguageAndDropsTheDatatype() {
        var triplesMap = withObjectMap(CarmlObjectMap.builder()
                .reference("name")
                .languageMap(CarmlLanguageMap.builder()
                        .constant(VF.createLiteral("en"))
                        .build())
                .datatypeMap(CarmlDatatypeMap.builder().constant(XSD.INTEGER).build())
                .build());

        var plan = planner.plan(request(triplesMap)).plan().orElseThrow();

        assertThat(plan.branches().get(0).object())
                .isEqualTo(new TermRecipe.ReferenceLiteral("name", Optional.of("en"), Optional.empty()));
        assertThat(plan.guards()).doesNotContain(new Guard(GuardKind.CANONICAL_XSD_INTEGER, "name"));
    }

    @Test
    void plan_templateInLiteralPosition_addsNoIriSafeGuard() {
        var triplesMap = CarmlTriplesMap.builder()
                .subjectMap(constantSubject())
                .predicateObjectMap(pom(
                        EX_NAME,
                        CarmlObjectMap.builder()
                                .template(template("{first} {last}"))
                                .termType(TermType.LITERAL)
                                .build()))
                .build();

        var plan = planner.plan(request(triplesMap)).plan().orElseThrow();

        assertThat(plan.guards()).isEmpty();
    }

    /**
     * The cartesian expansion is right for objects and wrong for predicates. The engine collects a row's
     * predicates into a {@code Set} but keeps its objects in a {@code List}, so two predicate maps that
     * render the same IRI for a row give it one statement where a union of branches gives two.
     */
    @Test
    void plan_multipleObjectsUnderOnePredicate_producesOneBranchPerObject() {
        var triplesMap = CarmlTriplesMap.builder()
                .subjectMap(templateSubject("http://example.org/item/{id}"))
                .predicateObjectMap(CarmlPredicateObjectMap.builder()
                        .predicateMap(
                                CarmlPredicateMap.builder().constant(EX_NAME).build())
                        .objectMap(CarmlObjectMap.builder().reference("a").build())
                        .objectMap(CarmlObjectMap.builder().reference("b").build())
                        .build())
                .build();

        var plan = planner.plan(request(triplesMap)).plan().orElseThrow();

        assertThat(plan.branches()).hasSize(2);
    }

    @Test
    void plan_multiplePredicateMaps_isIneligible() {
        var triplesMap = CarmlTriplesMap.builder()
                .subjectMap(templateSubject("http://example.org/item/{id}"))
                .predicateObjectMap(CarmlPredicateObjectMap.builder()
                        .predicateMap(
                                CarmlPredicateMap.builder().constant(EX_NAME).build())
                        .predicateMap(
                                CarmlPredicateMap.builder().constant(EX_VALUE).build())
                        .objectMap(CarmlObjectMap.builder().reference("a").build())
                        .build())
                .build();

        assertThat(reasonsOf(planner.plan(request(triplesMap)))).contains(IneligibilityReason.MULTIPLE_PREDICATE_MAPS);
    }

    // --------------------------------------------------------------------- graph maps

    @Test
    void plan_constantGraphMapUnderNquads_isEligibleAndCarriesTheGraph() {
        var triplesMap = CarmlTriplesMap.builder()
                .subjectMap(CarmlSubjectMap.builder()
                        .template(template("http://example.org/item/{id}"))
                        .graphMap(CarmlGraphMap.builder().constant(EX_GRAPH).build())
                        .build())
                .predicateObjectMap(
                        pom(EX_NAME, CarmlObjectMap.builder().reference("name").build()))
                .build();

        var plan = planner.plan(request(triplesMap, OutputFormat.NQUADS)).plan().orElseThrow();

        assertThat(plan.branches()).hasSize(1);
        assertThat(plan.branches().get(0).graph()).contains(new TermRecipe.ConstantIri(EX_GRAPH.stringValue()));
    }

    /**
     * The class-triple path reaches the planner without passing through the predicate-object-map loop,
     * where the veto used to live alone. A TriplesMap with classes and two graph maps but no
     * predicate-object maps must be refused for the same reason as the case below. The engine collects
     * graph terms into a Set, so two graph maps rendering one IRI produce one statement there and one
     * per branch here.
     */
    @Test
    void plan_classTriplesWithTwoSubjectGraphMapsAndNoPoms_areIneligible() {
        var otherGraph = VF.createIRI("http://example.org/otherGraph");
        var triplesMap = CarmlTriplesMap.builder()
                .subjectMap(CarmlSubjectMap.builder()
                        .template(template("http://example.org/item/{id}"))
                        .clazz(EX_NAME)
                        .graphMap(CarmlGraphMap.builder().constant(EX_GRAPH).build())
                        .graphMap(CarmlGraphMap.builder().constant(otherGraph).build())
                        .build())
                .build();

        assertThat(reasonsOf(planner.plan(request(triplesMap, OutputFormat.NQUADS))))
                .contains(IneligibilityReason.MULTIPLE_GRAPH_MAPS);
    }

    @Test
    void plan_subjectAndPomGraphMaps_areIneligible() {
        var pomGraph = VF.createIRI("http://example.org/pomGraph");
        var triplesMap = CarmlTriplesMap.builder()
                .subjectMap(CarmlSubjectMap.builder()
                        .template(template("http://example.org/item/{id}"))
                        .graphMap(CarmlGraphMap.builder().constant(EX_GRAPH).build())
                        .build())
                .predicateObjectMap(CarmlPredicateObjectMap.builder()
                        .predicateMap(
                                CarmlPredicateMap.builder().constant(EX_NAME).build())
                        .objectMap(CarmlObjectMap.builder().reference("name").build())
                        .graphMap(CarmlGraphMap.builder().constant(pomGraph).build())
                        .build())
                .build();

        assertThat(reasonsOf(planner.plan(request(triplesMap, OutputFormat.NQUADS))))
                .contains(IneligibilityReason.MULTIPLE_GRAPH_MAPS);
    }

    /**
     * A nullable graph map produces two branches, because RML emits the statement whether or not the
     * graph term is present — into the named graph when it is, into the default graph when it is not.
     */
    @Test
    void plan_nullableGraphMap_producesACompanionBranchForTheAbsentCase() {
        var triplesMap = CarmlTriplesMap.builder()
                .subjectMap(CarmlSubjectMap.builder()
                        .template(template("http://example.org/item/{id}"))
                        .graphMap(CarmlGraphMap.builder()
                                .template(template("http://example.org/g/{region}"))
                                .build())
                        .build())
                .predicateObjectMap(
                        pom(EX_NAME, CarmlObjectMap.builder().reference("name").build()))
                .build();

        var plan = planner.plan(request(triplesMap, OutputFormat.NQUADS)).plan().orElseThrow();

        assertThat(plan.branches()).hasSize(2);
        var companion = plan.branches().stream()
                .filter(branch -> branch.graph().isEmpty())
                .findFirst()
                .orElseThrow();
        assertThat(companion.anyNullFields()).containsExactly("region");
        assertThat(companion.requiredNonNullFields()).doesNotContain("region");
    }

    /** A constant graph term is never absent, so no companion branch is added — it would duplicate. */
    @Test
    void plan_constantGraphMap_producesNoCompanionBranch() {
        var triplesMap = CarmlTriplesMap.builder()
                .subjectMap(CarmlSubjectMap.builder()
                        .template(template("http://example.org/item/{id}"))
                        .graphMap(CarmlGraphMap.builder().constant(EX_GRAPH).build())
                        .build())
                .predicateObjectMap(
                        pom(EX_NAME, CarmlObjectMap.builder().reference("name").build()))
                .build();

        var plan = planner.plan(request(triplesMap, OutputFormat.NQUADS)).plan().orElseThrow();

        assertThat(plan.branches()).hasSize(1);
        assertThat(plan.branches().get(0).anyNullFields()).isEmpty();
    }

    /** Only the POM names a graph, so the subject contributes no default-graph branch beside it. */
    @Test
    void plan_pomGraphMapWithoutSubjectGraphMap_producesOnlyTheNamedGraphBranch() {
        var triplesMap = CarmlTriplesMap.builder()
                .subjectMap(templateSubject("http://example.org/item/{id}"))
                .predicateObjectMap(CarmlPredicateObjectMap.builder()
                        .predicateMap(
                                CarmlPredicateMap.builder().constant(EX_NAME).build())
                        .objectMap(CarmlObjectMap.builder().reference("name").build())
                        .graphMap(CarmlGraphMap.builder().constant(EX_GRAPH).build())
                        .build())
                .build();

        var plan = planner.plan(request(triplesMap, OutputFormat.NQUADS)).plan().orElseThrow();

        assertThat(plan.branches()).hasSize(1);
        assertThat(plan.branches().get(0).graph()).contains(new TermRecipe.ConstantIri(EX_GRAPH.stringValue()));
    }

    /**
     * A statement lands in every graph either level names, and the two levels are asked separately —
     * so each combination has to be pinned by branch count as well as by graph, or an asymmetric shape
     * could quietly emit an ungraphed statement beside the graphed one.
     */
    @ParameterizedTest
    @MethodSource
    void plan_graphMapsAtEitherLevel_produceOneBranchPerDistinctGraph(
            String label, IRI subjectGraph, IRI pomGraph, List<Optional<TermRecipe>> expectedGraphs) {
        var subjectMapBuilder = CarmlSubjectMap.builder().template(template("http://example.org/item/{id}"));
        if (subjectGraph != null) {
            subjectMapBuilder.graphMap(
                    CarmlGraphMap.builder().constant(subjectGraph).build());
        }
        var pomBuilder = CarmlPredicateObjectMap.builder()
                .predicateMap(CarmlPredicateMap.builder().constant(EX_NAME).build())
                .objectMap(CarmlObjectMap.builder().reference("name").build());
        if (pomGraph != null) {
            pomBuilder.graphMap(CarmlGraphMap.builder().constant(pomGraph).build());
        }

        var triplesMap = CarmlTriplesMap.builder()
                .subjectMap(subjectMapBuilder.build())
                .predicateObjectMap(pomBuilder.build())
                .build();

        var plan = planner.plan(request(triplesMap, OutputFormat.NQUADS)).plan().orElseThrow();

        assertThat(plan.branches()).as(label).hasSize(expectedGraphs.size());
        assertThat(plan.branches())
                .as(label)
                .extracting(PomBranch::graph)
                .containsExactlyInAnyOrderElementsOf(expectedGraphs);
    }

    static Stream<Arguments> plan_graphMapsAtEitherLevel_produceOneBranchPerDistinctGraph() {
        var pomGraph = VF.createIRI("http://example.org/pomGraph");
        var named = Optional.of(new TermRecipe.ConstantIri(EX_GRAPH.stringValue()));
        var namedPom = Optional.of(new TermRecipe.ConstantIri(pomGraph.stringValue()));
        var defaultGraph = Optional.<TermRecipe>empty();

        return Stream.of(
                Arguments.of("neither level", null, null, List.of(defaultGraph)),
                Arguments.of("subject only, named", EX_GRAPH, null, List.of(named)),
                Arguments.of("subject only, explicit default", Rdf.Rr.defaultGraph, null, List.of(defaultGraph)),
                Arguments.of("pom only, named", null, pomGraph, List.of(namedPom)),
                Arguments.of("pom only, explicit default", null, Rdf.Rr.defaultGraph, List.of(defaultGraph)),
                Arguments.of(
                        "explicit default at both levels",
                        Rdf.Rr.defaultGraph,
                        Rdf.Rr.defaultGraph,
                        List.of(defaultGraph)));
    }

    /**
     * The combinations that put two graph terms on one statement. They were expanded into a branch each
     * until the engine's per-row set semantics were checked: it collects graphs by value, so two graph
     * maps rendering the same IRI give it one statement where a union gives two.
     */
    @ParameterizedTest
    @MethodSource
    void plan_twoGraphTermsOnOneStatement_areIneligible(String label, IRI subjectGraph, IRI pomGraph) {
        var triplesMap = CarmlTriplesMap.builder()
                .subjectMap(CarmlSubjectMap.builder()
                        .template(template("http://example.org/item/{id}"))
                        .graphMap(CarmlGraphMap.builder().constant(subjectGraph).build())
                        .build())
                .predicateObjectMap(CarmlPredicateObjectMap.builder()
                        .predicateMap(
                                CarmlPredicateMap.builder().constant(EX_NAME).build())
                        .objectMap(CarmlObjectMap.builder().reference("name").build())
                        .graphMap(CarmlGraphMap.builder().constant(pomGraph).build())
                        .build())
                .build();

        assertThat(reasonsOf(planner.plan(request(triplesMap, OutputFormat.NQUADS))))
                .as(label)
                .contains(IneligibilityReason.MULTIPLE_GRAPH_MAPS);
    }

    static Stream<Arguments> plan_twoGraphTermsOnOneStatement_areIneligible() {
        var pomGraph = VF.createIRI("http://example.org/pomGraph");
        return Stream.of(
                Arguments.of("both named", EX_GRAPH, pomGraph),
                Arguments.of("named subject, explicit default pom", EX_GRAPH, Rdf.Rr.defaultGraph),
                Arguments.of("explicit default subject, named pom", Rdf.Rr.defaultGraph, pomGraph));
    }

    @ParameterizedTest
    @MethodSource("defaultGraphIris")
    void plan_explicitDefaultGraph_isTheDefaultGraphRatherThanANamedOne(IRI defaultGraph) {
        var triplesMap = CarmlTriplesMap.builder()
                .subjectMap(CarmlSubjectMap.builder()
                        .template(template("http://example.org/item/{id}"))
                        .graphMap(CarmlGraphMap.builder().constant(defaultGraph).build())
                        .build())
                .predicateObjectMap(
                        pom(EX_NAME, CarmlObjectMap.builder().reference("name").build()))
                .build();

        var result = planner.plan(request(triplesMap));

        assertThat(result.ineligibilities()).isEmpty();
        assertThat(result.plan().orElseThrow().branches().get(0).graph()).isEmpty();
    }

    static Stream<IRI> defaultGraphIris() {
        return Stream.of(Rdf.Rr.defaultGraph, Rdf.Rml.defaultGraph);
    }

    @Test
    void plan_namedGraphMapUnderNtriples_isIneligible() {
        var triplesMap = CarmlTriplesMap.builder()
                .subjectMap(CarmlSubjectMap.builder()
                        .template(template("http://example.org/item/{id}"))
                        .graphMap(CarmlGraphMap.builder().constant(EX_GRAPH).build())
                        .build())
                .predicateObjectMap(
                        pom(EX_NAME, CarmlObjectMap.builder().reference("name").build()))
                .build();

        assertThat(reasonsOf(planner.plan(request(triplesMap))))
                .containsExactly(IneligibilityReason.GRAPH_MAP_IN_TRIPLES_OUTPUT);
    }

    // ------------------------------------------------------------- whole-mapping vetoes

    @Test
    void plan_limitSet_isIneligible() {
        var context = new StubEvaluationContext(DedupStrategy.none(), 100L, null, null, Set.of());

        assertThat(reasonsOf(planner.plan(request(simpleTriplesMap(), context))))
                .containsExactly(IneligibilityReason.LIMIT_SET);
    }

    @Test
    void plan_joinWindowDurationSet_isIneligible() {
        var context = new StubEvaluationContext(DedupStrategy.none(), null, Duration.ofSeconds(5), null, Set.of());

        assertThat(reasonsOf(planner.plan(request(simpleTriplesMap(), context))))
                .containsExactly(IneligibilityReason.JOIN_WINDOW_SET);
    }

    @Test
    void plan_joinWindowCountSet_isIneligible() {
        var context = new StubEvaluationContext(DedupStrategy.none(), null, null, 100L, Set.of());

        assertThat(reasonsOf(planner.plan(request(simpleTriplesMap(), context))))
                .containsExactly(IneligibilityReason.JOIN_WINDOW_SET);
    }

    @Test
    void plan_aggregatingJoinDeclared_isIneligible() {
        var context =
                new StubEvaluationContext(DedupStrategy.none(), null, null, null, Set.of(mock(LogicalViewJoin.class)));

        assertThat(reasonsOf(planner.plan(request(simpleTriplesMap(), context))))
                .containsExactly(IneligibilityReason.AGGREGATING_JOIN_DECLARED);
    }

    @Test
    void plan_logicalTargetDeclared_isIneligible() {
        var triplesMap = CarmlTriplesMap.builder()
                .subjectMap(templateSubject("http://example.org/item/{id}"))
                .predicateObjectMap(pom(
                        EX_NAME,
                        CarmlObjectMap.builder()
                                .reference("name")
                                .logicalTargets(Set.of(mock(LogicalTarget.class)))
                                .build()))
                .build();

        assertThat(reasonsOf(planner.plan(request(triplesMap))))
                .containsExactly(IneligibilityReason.LOGICAL_TARGET_DECLARED);
    }

    @Test
    void plan_unsupportedFormat_isIneligible() {
        assertThat(reasonsOf(planner.plan(request(simpleTriplesMap(), OutputFormat.OTHER))))
                .containsExactly(IneligibilityReason.UNSUPPORTED_OUTPUT_FORMAT);
    }

    // ------------------------------------------------------------------------- dedup

    @Test
    void plan_passThroughDedup_plansNoDeduplication() {
        var plan = planner.plan(request(simpleTriplesMap())).plan().orElseThrow();

        assertThat(plan.dedup()).isEqualTo(DedupPlan.NONE);
    }

    /**
     * Exact deduplication drops iterations by key-field tuple; distinct-over-lines would also collapse
     * two iterations that render the same line. Not the same operation, so not planned.
     */
    @Test
    void plan_exactDedup_isIneligible() {
        var context = new StubEvaluationContext(DedupStrategy.exact(), null, null, null, Set.of());

        assertThat(reasonsOf(planner.plan(request(simpleTriplesMap(), context))))
                .containsExactly(IneligibilityReason.EXACT_DEDUP_NOT_EXPRESSIBLE);
    }

    @Test
    void plan_simpleEqualityDedup_isIneligible() {
        var context = new StubEvaluationContext(DedupStrategy.simpleEquality(), null, null, null, Set.of());

        assertThat(reasonsOf(planner.plan(request(simpleTriplesMap(), context))))
                .containsExactly(IneligibilityReason.DEDUP_STRATEGY_UNSUPPORTED);
    }

    /**
     * A strategy that never declares its semantics has to be refused. The failure mode this guards is
     * the silent one: taking such a strategy for pass-through would emit un-deduplicated output.
     */
    @Test
    void plan_dedupStrategyThatDeclaresNoSemantics_isIneligible() {
        DedupStrategy undeclared = (source, keyFields) -> source;
        var context = new StubEvaluationContext(undeclared, null, null, null, Set.of());

        assertThat(undeclared.semantics()).isEqualTo(DedupStrategy.DedupSemantics.UNSUPPORTED);
        assertThat(reasonsOf(planner.plan(request(simpleTriplesMap(), context))))
                .containsExactly(IneligibilityReason.DEDUP_STRATEGY_UNSUPPORTED);
    }

    // ------------------------------------------------------------------ ineligible rows

    @ParameterizedTest
    @MethodSource
    void plan_ineligibleMapping_reportsExpectedReason(
            String label, TriplesMap triplesMap, IneligibilityReason expected) {
        assertThat(reasonsOf(planner.plan(request(triplesMap)))).as(label).contains(expected);
    }

    static Stream<Arguments> plan_ineligibleMapping_reportsExpectedReason() {
        return Stream.of(
                Arguments.of(
                        "FNML function value",
                        withObjectMap(CarmlObjectMap.builder()
                                .functionValue(CarmlTriplesMap.builder().build())
                                .build()),
                        IneligibilityReason.FUNCTION_VALUED_TERM_MAP),
                Arguments.of(
                        "gather map",
                        withObjectMap(CarmlObjectMap.builder()
                                .gathers(List.of(
                                        CarmlObjectMap.builder().reference("a").build()))
                                .build()),
                        IneligibilityReason.GATHER_TERM_MAP),
                Arguments.of(
                        "dynamic language map",
                        withObjectMap(CarmlObjectMap.builder()
                                .reference("name")
                                .languageMap(CarmlLanguageMap.builder()
                                        .reference("lang")
                                        .build())
                                .build()),
                        IneligibilityReason.DYNAMIC_LANGUAGE_MAP),
                Arguments.of(
                        "constant language tag that is not a literal",
                        withObjectMap(CarmlObjectMap.builder()
                                .reference("name")
                                .languageMap(CarmlLanguageMap.builder()
                                        .constant(VF.createIRI("http://example.org/en"))
                                        .build())
                                .build()),
                        IneligibilityReason.LANGUAGE_CONSTANT_NOT_LITERAL),
                Arguments.of(
                        "invalid constant language tag",
                        withObjectMap(CarmlObjectMap.builder()
                                .reference("name")
                                .languageMap(CarmlLanguageMap.builder()
                                        .constant(VF.createLiteral("a-english"))
                                        .build())
                                .build()),
                        IneligibilityReason.INVALID_CONSTANT_LANGUAGE_TAG),
                Arguments.of(
                        "injecting constant language tag",
                        withObjectMap(CarmlObjectMap.builder()
                                .reference("name")
                                .languageMap(CarmlLanguageMap.builder()
                                        .constant(VF.createLiteral("en\" .\n<http://a> <http://b> <http://c> .#"))
                                        .build())
                                .build()),
                        IneligibilityReason.INVALID_CONSTANT_LANGUAGE_TAG),
                Arguments.of(
                        "dynamic datatype map",
                        withObjectMap(CarmlObjectMap.builder()
                                .reference("name")
                                .datatypeMap(CarmlDatatypeMap.builder()
                                        .reference("dt")
                                        .build())
                                .build()),
                        IneligibilityReason.DYNAMIC_DATATYPE_MAP),
                Arguments.of(
                        "constant datatype that is not an IRI",
                        withObjectMap(CarmlObjectMap.builder()
                                .reference("name")
                                .datatypeMap(CarmlDatatypeMap.builder()
                                        .constant(VF.createLiteral("nope"))
                                        .build())
                                .build()),
                        IneligibilityReason.DATATYPE_CONSTANT_NOT_IRI),
                Arguments.of(
                        "rdf:langString without a language tag",
                        withObjectMap(CarmlObjectMap.builder()
                                .reference("name")
                                .datatypeMap(CarmlDatatypeMap.builder()
                                        .constant(RDF.LANGSTRING)
                                        .build())
                                .build()),
                        IneligibilityReason.LANG_STRING_WITHOUT_LANGUAGE_TAG),
                Arguments.of(
                        "unsafe IRI term type",
                        withObjectMap(CarmlObjectMap.builder()
                                .template(template("http://example.org/x/{id}"))
                                .termType(TermType.UNSAFE_IRI)
                                .build()),
                        IneligibilityReason.UNSAFE_IRI_TERM_TYPE),
                Arguments.of(
                        "URI term type",
                        withObjectMap(CarmlObjectMap.builder()
                                .template(template("http://example.org/x/{id}"))
                                .termType(TermType.URI)
                                .build()),
                        IneligibilityReason.URI_TERM_TYPE),
                Arguments.of(
                        "blank node term type",
                        withObjectMap(CarmlObjectMap.builder()
                                .reference("name")
                                .termType(TermType.BLANK_NODE)
                                .build()),
                        IneligibilityReason.BLANK_NODE_TERM_TYPE),
                Arguments.of(
                        "literal term type on a subject map",
                        CarmlTriplesMap.builder()
                                .subjectMap(CarmlSubjectMap.builder()
                                        .template(template("http://example.org/item/{id}"))
                                        .termType(TermType.LITERAL)
                                        .build())
                                .predicateObjectMap(pom(
                                        EX_NAME,
                                        CarmlObjectMap.builder()
                                                .reference("name")
                                                .build()))
                                .build(),
                        IneligibilityReason.LITERAL_TERM_TYPE_IN_IRI_POSITION),
                Arguments.of(
                        "xsd:date datatype",
                        withObjectMap(CarmlObjectMap.builder()
                                .reference("day")
                                .datatypeMap(CarmlDatatypeMap.builder()
                                        .constant(XSD.DATE)
                                        .build())
                                .build()),
                        IneligibilityReason.NON_CANONICAL_XSD_DATATYPE),
                Arguments.of(
                        "xsd:integer on a template literal",
                        withObjectMap(CarmlObjectMap.builder()
                                .template(template("{a}{b}"))
                                .datatypeMap(CarmlDatatypeMap.builder()
                                        .constant(XSD.INTEGER)
                                        .build())
                                .build()),
                        IneligibilityReason.NON_CANONICAL_XSD_DATATYPE),
                Arguments.of(
                        "referencing object map",
                        withObjectMap(CarmlRefObjectMap.builder()
                                .parentTriplesMap(CarmlTriplesMap.builder().build())
                                .build()),
                        IneligibilityReason.REF_OBJECT_MAP_UNSUPPORTED),
                Arguments.of(
                        "inverse expression",
                        withObjectMap(CarmlObjectMap.builder()
                                .reference("name")
                                .inverseExpression("{name}")
                                .build()),
                        IneligibilityReason.INVERSE_EXPRESSION_DECLARED),
                Arguments.of(
                        "conditional term map",
                        withObjectMap(CarmlObjectMap.builder()
                                .reference("name")
                                .condition(mock(Condition.class))
                                .build()),
                        IneligibilityReason.CONDITIONAL_TERM_MAP),
                Arguments.of(
                        "reference in IRI object position",
                        withObjectMap(CarmlObjectMap.builder()
                                .reference("iri")
                                .termType(TermType.IRI)
                                .build()),
                        IneligibilityReason.REFERENCE_IN_IRI_POSITION),
                Arguments.of(
                        "term map with no expression",
                        withObjectMap(CarmlObjectMap.builder()
                                .termType(TermType.LITERAL)
                                .build()),
                        IneligibilityReason.NO_TERM_EXPRESSION),
                Arguments.of(
                        "constant literal with a language map",
                        withObjectMap(CarmlObjectMap.builder()
                                .constant(VF.createLiteral("hello"))
                                .languageMap(CarmlLanguageMap.builder()
                                        .constant(VF.createLiteral("en"))
                                        .build())
                                .build()),
                        IneligibilityReason.CONSTANT_LITERAL_WITH_LANGUAGE_OR_DATATYPE_MAP),
                Arguments.of(
                        "literal constant in predicate position",
                        CarmlTriplesMap.builder()
                                .subjectMap(templateSubject("http://example.org/item/{id}"))
                                .predicateObjectMap(CarmlPredicateObjectMap.builder()
                                        .predicateMap(CarmlPredicateMap.builder()
                                                .constant(VF.createLiteral("nope"))
                                                .build())
                                        .objectMap(CarmlObjectMap.builder()
                                                .reference("name")
                                                .build())
                                        .build())
                                .build(),
                        IneligibilityReason.UNSUPPORTED_CONSTANT_TERM_TYPE),
                Arguments.of(
                        "reference subject map",
                        CarmlTriplesMap.builder()
                                .subjectMap(CarmlSubjectMap.builder()
                                        .reference("id")
                                        .build())
                                .predicateObjectMap(pom(
                                        EX_NAME,
                                        CarmlObjectMap.builder()
                                                .reference("name")
                                                .build()))
                                .build(),
                        IneligibilityReason.REFERENCE_IN_IRI_POSITION),
                Arguments.of(
                        "no subject map",
                        CarmlTriplesMap.builder()
                                .predicateObjectMap(pom(
                                        EX_NAME,
                                        CarmlObjectMap.builder()
                                                .reference("name")
                                                .build()))
                                .build(),
                        IneligibilityReason.NO_SUBJECT_MAP),
                Arguments.of(
                        "expressionless subject map",
                        CarmlTriplesMap.builder()
                                .subjectMap(CarmlSubjectMap.builder().build())
                                .predicateObjectMap(pom(
                                        EX_NAME,
                                        CarmlObjectMap.builder()
                                                .reference("name")
                                                .build()))
                                .build(),
                        IneligibilityReason.GENERATED_BLANK_NODE_SUBJECT),
                Arguments.of(
                        "two subject maps",
                        CarmlTriplesMap.builder()
                                .subjectMap(templateSubject("http://example.org/a/{id}"))
                                .subjectMap(templateSubject("http://example.org/b/{id}"))
                                .predicateObjectMap(pom(
                                        EX_NAME,
                                        CarmlObjectMap.builder()
                                                .reference("name")
                                                .build()))
                                .build(),
                        IneligibilityReason.MULTIPLE_SUBJECT_MAPS));
    }

    // ------------------------------------------------------------------- template shape

    @Test
    void plan_templateThatIsNotAbsolute_isIneligible() {
        var triplesMap = CarmlTriplesMap.builder()
                .subjectMap(templateSubject("item/{id}"))
                .predicateObjectMap(
                        pom(EX_NAME, CarmlObjectMap.builder().reference("name").build()))
                .build();

        assertThat(reasonsOf(planner.plan(request(triplesMap))))
                .containsExactly(IneligibilityReason.TEMPLATE_NOT_ABSOLUTE_IRI);
    }

    @Test
    void plan_emptyTemplateInObjectPosition_isIneligible() {
        var triplesMap =
                withObjectMap(CarmlObjectMap.builder().template(template("")).build());

        assertThat(reasonsOf(planner.plan(request(triplesMap))))
                .containsExactly(IneligibilityReason.TEMPLATE_NOT_ABSOLUTE_IRI);
    }

    /**
     * A subject map whose template has no expression segments has an empty reference-expression set,
     * which is what the engine tests for — so it generates a blank node per row and never renders the
     * template. Surprising, and the planner has to agree with the engine rather than with the
     * template.
     */
    @Test
    void plan_expressionFreeSubjectTemplate_isTreatedAsABlankNodeSubject() {
        var triplesMap = CarmlTriplesMap.builder()
                .subjectMap(templateSubject("http://example.org/fixed"))
                .build();

        assertThat(reasonsOf(planner.plan(request(triplesMap))))
                .containsExactly(IneligibilityReason.GENERATED_BLANK_NODE_SUBJECT);
    }

    @Test
    void plan_templateSubstitutingIntoTheHost_isIneligible() {
        var triplesMap = CarmlTriplesMap.builder()
                .subjectMap(templateSubject("http://{host}.example.org/item"))
                .predicateObjectMap(
                        pom(EX_NAME, CarmlObjectMap.builder().reference("name").build()))
                .build();

        assertThat(reasonsOf(planner.plan(request(triplesMap))))
                .containsExactly(IneligibilityReason.TEMPLATE_NOT_ABSOLUTE_IRI);
    }

    /**
     * A field substituted into the scheme survives an alphabetic probe and breaks on a tilde, which is
     * only reached if the proof probes more than one value class.
     */
    @Test
    void plan_templateSubstitutingIntoTheScheme_isIneligible() {
        assertThat(RdfValues.isValidIri("htta://example.org/item"))
                .as("precondition: an alphabetic value alone leaves the form valid")
                .isTrue();
        assertThat(RdfValues.isValidIri("htt~://example.org/item"))
                .as("precondition: a tilde in the scheme makes it invalid")
                .isFalse();

        var triplesMap = CarmlTriplesMap.builder()
                .subjectMap(templateSubject("htt{p}://example.org/item"))
                .build();

        assertThat(reasonsOf(planner.plan(request(triplesMap))))
                .containsExactly(IneligibilityReason.TEMPLATE_NOT_ABSOLUTE_IRI);
    }

    @Test
    void plan_templateAtTheProvableExpressionLimit_isEligible() {
        var triplesMap = CarmlTriplesMap.builder()
                .subjectMap(
                        templateSubject("http://example.org/" + fieldSegments(AbsoluteIriProof.MAX_PROVABLE_FIELDS)))
                .predicateObjectMap(
                        pom(EX_NAME, CarmlObjectMap.builder().constant(EX_ITEM).build()))
                .build();

        var plan = planner.plan(request(triplesMap)).plan().orElseThrow();

        assertThat(plan.guards()).hasSize(AbsoluteIriProof.MAX_PROVABLE_FIELDS);
    }

    @Test
    void plan_templateOneExpressionOverTheLimit_isIneligible() {
        var triplesMap = CarmlTriplesMap.builder()
                .subjectMap(templateSubject(
                        "http://example.org/" + fieldSegments(AbsoluteIriProof.MAX_PROVABLE_FIELDS + 1)))
                .build();

        assertThat(reasonsOf(planner.plan(request(triplesMap))))
                .containsExactly(IneligibilityReason.TEMPLATE_TOO_MANY_EXPRESSIONS);
    }

    /**
     * {@code rml:IriSafeAnnotation} only swaps the IRI-safe encoder for the identity. The engine still
     * validates the rendered form per row and aborts on an invalid IRI, so the guard is what keeps SQL
     * from emitting a term the engine would have refused.
     */
    @Test
    void plan_templateFieldTheViewDeclaresIriSafe_isGuardedAnyway() {
        var view = CarmlLogicalView.builder()
                .structuralAnnotation(CarmlIriSafeAnnotation.builder()
                        .onField(CarmlExpressionField.builder().fieldName("id").build())
                        .build())
                .build();
        var triplesMap = simpleTriplesMap();

        var request = new DirectPlanRequest(
                triplesMap,
                view,
                EvaluationContext.defaults(),
                triplesMap.getPredicateObjectMaps(),
                OutputFormat.NTRIPLES,
                ALL_VARCHAR,
                true);

        var plan = planner.plan(request).plan().orElseThrow();

        assertThat(plan.guards()).containsExactly(new Guard(GuardKind.IRI_SAFE_ASCII, "id"));
    }

    // ---------------------------------------------------------------------- field kinds

    @Test
    void plan_typedField_isIneligible() {
        assertThat(reasonsOf(planner.plan(
                        request(simpleTriplesMap(), OutputFormat.NTRIPLES, fieldName -> FieldKind.TYPED, true))))
                .contains(IneligibilityReason.NON_VARCHAR_FIELD);
    }

    @Test
    void plan_unknownField_isIneligible() {
        assertThat(reasonsOf(planner.plan(
                        request(simpleTriplesMap(), OutputFormat.NTRIPLES, FieldTypeOracle.unknown(), true))))
                .contains(IneligibilityReason.UNKNOWN_FIELD_TYPE);
    }

    // -------------------------------------------------------------------------- set level

    @Test
    void planAll_allEligibleWithoutGlobalDedup_isFullyEligible() {
        var result = planner.planAll(List.of(request(simpleTriplesMap()), request(simpleTriplesMap())), false);

        assertThat(result.isFullyEligible()).isTrue();
        assertThat(result.directPlans()).hasSize(2);
        assertThat(result.allIneligibilities()).isEmpty();
    }

    /** The cross-mapping distinct is what FULL exists to provide, and no per-mapping plan carries it. */
    @Test
    void planAll_allEligibleUnderGlobalDedup_isStillRefused() {
        var result = planner.planAll(List.of(request(simpleTriplesMap()), request(simpleTriplesMap())), true);

        assertThat(result.isFullyEligible()).isFalse();
        assertThat(result.directPlans()).isEmpty();
        assertThat(result.setIneligibilities())
                .extracting(Ineligibility::reason)
                .containsExactly(IneligibilityReason.GLOBAL_DEDUP_REQUIRED);
        assertThat(result.results()).allMatch(DirectPlanResult::isEligible);
    }

    @Test
    void planAll_mixedWithoutGlobalDedup_yieldsNoPlansAtAll() {
        // The eligible subset is not a usable answer: the refused mappings still have to be produced, so
        // a caller that executed the subset and stopped would write output missing their statements.
        var result = planner.planAll(List.of(request(simpleTriplesMap()), request(ineligibleTriplesMap())), false);

        assertThat(result.isFullyEligible()).isFalse();
        assertThat(result.directPlans()).isEmpty();
        assertThat(result.setIneligibilities()).isEmpty();
        assertThat(result.results()).anyMatch(DirectPlanResult::isEligible);
    }

    @Test
    void ineligibilityReasons_areAllDistinct() {
        assertThat(IneligibilityReason.values()).extracting(Enum::name).doesNotHaveDuplicates();
    }

    // ------------------------------------------------------------------------- fixtures

    /** Lets a test set exactly one evaluation-context parameter without a package-private builder. */
    private record StubEvaluationContext(
            DedupStrategy dedupStrategy,
            Long limit,
            Duration joinWindowDuration,
            Long joinWindowCount,
            Set<LogicalViewJoin> aggregatingJoins)
            implements EvaluationContext {

        @Override
        public Set<String> getProjectedFields() {
            return Set.of();
        }

        @Override
        public DedupStrategy getDedupStrategy() {
            return dedupStrategy;
        }

        @Override
        public Optional<Duration> getJoinWindowDuration() {
            return Optional.ofNullable(joinWindowDuration);
        }

        @Override
        public Optional<Long> getJoinWindowCount() {
            return Optional.ofNullable(joinWindowCount);
        }

        @Override
        public Optional<Long> getLimit() {
            return Optional.ofNullable(limit);
        }

        @Override
        public Set<LogicalViewJoin> getAggregatingJoins() {
            return aggregatingJoins;
        }
    }

    private static String fieldSegments(int count) {
        return IntStream.range(0, count).mapToObj("{f%d}"::formatted).collect(Collectors.joining("/"));
    }

    private static Template template(String templateString) {
        return TemplateParser.getInstance().parse(templateString);
    }

    private static SubjectMap templateSubject(String templateString) {
        return CarmlSubjectMap.builder().template(template(templateString)).build();
    }

    private static SubjectMap constantSubject() {
        return CarmlSubjectMap.builder()
                .constant(VF.createIRI("http://example.org/item/1"))
                .build();
    }

    private static PredicateObjectMap pom(IRI predicate, BaseObjectMap objectMap) {
        return CarmlPredicateObjectMap.builder()
                .predicateMap(CarmlPredicateMap.builder().constant(predicate).build())
                .objectMap(objectMap)
                .build();
    }

    private static TriplesMap withObjectMap(BaseObjectMap objectMap) {
        return CarmlTriplesMap.builder()
                .subjectMap(templateSubject("http://example.org/item/{id}"))
                .predicateObjectMap(pom(EX_NAME, objectMap))
                .build();
    }

    private static TriplesMap simpleTriplesMap() {
        return CarmlTriplesMap.builder()
                .subjectMap(templateSubject("http://example.org/item/{id}"))
                .predicateObjectMap(
                        pom(EX_NAME, CarmlObjectMap.builder().reference("name").build()))
                .build();
    }

    private static TriplesMap ineligibleTriplesMap() {
        return withObjectMap(CarmlObjectMap.builder()
                .reference("name")
                .languageMap(CarmlLanguageMap.builder().reference("lang").build())
                .build());
    }

    private static LogicalView view() {
        return CarmlLogicalView.builder().build();
    }

    private static DirectPlanRequest request(TriplesMap triplesMap) {
        return request(triplesMap, OutputFormat.NTRIPLES);
    }

    private static DirectPlanRequest request(TriplesMap triplesMap, OutputFormat format) {
        return request(triplesMap, format, ALL_VARCHAR, true);
    }

    private static DirectPlanRequest request(TriplesMap triplesMap, EvaluationContext evaluationContext) {
        return new DirectPlanRequest(
                triplesMap,
                view(),
                evaluationContext,
                triplesMap.getPredicateObjectMaps(),
                OutputFormat.NTRIPLES,
                ALL_VARCHAR,
                true);
    }

    private static DirectPlanRequest request(
            TriplesMap triplesMap, OutputFormat format, FieldTypeOracle oracle, boolean emitsClassTriples) {
        return new DirectPlanRequest(
                triplesMap,
                view(),
                EvaluationContext.defaults(),
                triplesMap.getPredicateObjectMaps(),
                format,
                oracle,
                emitsClassTriples);
    }

    private static List<IneligibilityReason> reasonsOf(DirectPlanResult result) {
        return result.ineligibilities().stream().map(Ineligibility::reason).toList();
    }
}
