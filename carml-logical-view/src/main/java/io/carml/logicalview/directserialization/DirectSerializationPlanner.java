package io.carml.logicalview.directserialization;

import io.carml.logicalview.DedupStrategy.DedupSemantics;
import io.carml.model.BaseObjectMap;
import io.carml.model.ExpressionMap;
import io.carml.model.GatherMap;
import io.carml.model.GraphMap;
import io.carml.model.LanguageMap;
import io.carml.model.ObjectMap;
import io.carml.model.PredicateObjectMap;
import io.carml.model.SubjectMap;
import io.carml.model.Template;
import io.carml.model.TermMap;
import io.carml.model.TermType;
import io.carml.util.RdfValues;
import io.carml.vocab.Rdf;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Stream;
import lombok.NoArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.eclipse.rdf4j.model.IRI;
import org.eclipse.rdf4j.model.Literal;
import org.eclipse.rdf4j.model.base.CoreDatatype;
import org.eclipse.rdf4j.model.vocabulary.RDF;
import org.eclipse.rdf4j.model.vocabulary.XSD;

/**
 * Decides whether a mapping's statements can be produced entirely in SQL, and if so with what
 * recipes.
 *
 * <p>Pure analysis: no connection, no query, no engine state. What it may not do is guess. A recipe
 * is only emitted where the SQL string is <em>the same string</em> the Java pipeline would build —
 * canonicalization, IRI-safe encoding, blank node identifier munging and base IRI fallback all have
 * to be absent or provably the identity, or the mapping is refused. A mapping the Java path would
 * <em>reject</em> must be refused too: emitting output where the engine aborts is as much a
 * divergence as emitting different output.
 *
 * <p>Where the property holds for the data rather than for the mapping, the plan carries a
 * {@link Guard} instead of a refusal. Guards are checked once before execution and are strictly
 * narrower than what the Java path leaves unchanged, so a failing guard can only cause an extra
 * fallback.
 *
 * <p>Two v1 limitations worth knowing before reading the rules: only
 * {@link DedupSemantics#PASS_THROUGH} deduplication is planned, so {@link DedupPlan#DISTINCT} is
 * never produced; and a mapping set that needs global deduplication is refused whole, because the
 * planner works one mapping at a time.
 */
@Slf4j
@NoArgsConstructor(staticName = "create")
public class DirectSerializationPlanner {

    /**
     * Plans one mapping.
     *
     * <p>A whole-mapping veto is answered on its own: a limit or a logical target has to go before
     * any term map is worth reporting. Past that point every reason is collected.
     */
    public DirectPlanResult plan(DirectPlanRequest request) {
        var vetoes = wholeMappingVetoes(request);
        if (!vetoes.isEmpty()) {
            logIneligible(request, vetoes);
            return DirectPlanResult.ineligible(vetoes);
        }
        var result = new MappingAnalysis(request).analyze();
        if (!result.isEligible()) {
            logIneligible(request, result.ineligibilities());
        }
        return result;
    }

    /**
     * Plans a set of mappings that share one output.
     *
     * <p>Global deduplication refuses the set outright rather than only when something in it is
     * ineligible: it is a {@code distinct} across every mapping's output, and no per-mapping plan can
     * carry it.
     */
    public DirectPlanSetResult planAll(List<DirectPlanRequest> requests, boolean globalDedupRequired) {
        var results = requests.stream().map(this::plan).toList();

        if (globalDedupRequired) {
            return new DirectPlanSetResult(
                    results,
                    List.of(Ineligibility.of(
                            IneligibilityReason.GLOBAL_DEDUP_REQUIRED,
                            "global deduplication spans all %d mappings and cannot be planned per mapping"
                                    .formatted(results.size()))));
        }
        return new DirectPlanSetResult(results, List.of());
    }

    private void logIneligible(DirectPlanRequest request, List<Ineligibility> ineligibilities) {
        if (LOG.isDebugEnabled()) {
            LOG.debug(
                    "Direct serialization not available for {}: {}",
                    request.triplesMap().getResourceName(),
                    ineligibilities);
        }
    }

    private static List<Ineligibility> wholeMappingVetoes(DirectPlanRequest request) {
        var vetoes = new ArrayList<Ineligibility>();
        var evaluationContext = request.evaluationContext();

        if (request.format() != OutputFormat.NTRIPLES && request.format() != OutputFormat.NQUADS) {
            vetoes.add(Ineligibility.of(
                    IneligibilityReason.UNSUPPORTED_OUTPUT_FORMAT, "output format is %s".formatted(request.format())));
        }

        evaluationContext
                .getLimit()
                .ifPresent(limit ->
                        vetoes.add(Ineligibility.of(IneligibilityReason.LIMIT_SET, "limit is %d".formatted(limit))));

        var logicalTargets = request.triplesMap().getAllLogicalTargets();
        if (!logicalTargets.isEmpty()) {
            vetoes.add(Ineligibility.of(
                    IneligibilityReason.LOGICAL_TARGET_DECLARED,
                    "%d logical target(s) declared on %s"
                            .formatted(
                                    logicalTargets.size(), request.triplesMap().getResourceName())));
        }

        if (evaluationContext.getJoinWindowDuration().isPresent()
                || evaluationContext.getJoinWindowCount().isPresent()) {
            vetoes.add(Ineligibility.of(IneligibilityReason.JOIN_WINDOW_SET, "a streaming join window is set"));
        }

        if (!evaluationContext.getAggregatingJoins().isEmpty()) {
            vetoes.add(Ineligibility.of(
                    IneligibilityReason.AGGREGATING_JOIN_DECLARED,
                    "%d aggregating join(s) declared"
                            .formatted(evaluationContext.getAggregatingJoins().size())));
        }

        vetoes.addAll(dedupVetoes(evaluationContext.getDedupStrategy().semantics()));

        if (request.format() == OutputFormat.NTRIPLES && declaresNamedGraphMap(request)) {
            vetoes.add(Ineligibility.of(
                    IneligibilityReason.GRAPH_MAP_IN_TRIPLES_OUTPUT,
                    "a graph map is declared while the output format carries no graph"));
        }

        return List.copyOf(vetoes);
    }

    private static List<Ineligibility> dedupVetoes(DedupSemantics semantics) {
        return switch (semantics) {
            case PASS_THROUGH -> List.of();
            case EXACT ->
                List.of(Ineligibility.of(
                        IneligibilityReason.EXACT_DEDUP_NOT_EXPRESSIBLE,
                        "exact deduplication drops iterations by key-field tuple, which distinct-over-lines is not"));
            case UNSUPPORTED ->
                List.of(Ineligibility.of(
                        IneligibilityReason.DEDUP_STRATEGY_UNSUPPORTED,
                        "the dedup strategy declares no semantics the plan can express"));
        };
    }

    /** The explicit default graph is not a named graph, so it does not stand in the way of N-Triples. */
    private static boolean declaresNamedGraphMap(DirectPlanRequest request) {
        var subjectGraphMaps = request.triplesMap().getSubjectMaps().stream()
                .flatMap(subjectMap -> subjectMap.getGraphMaps().stream());
        var pomGraphMaps = request.predicateObjectMaps().stream().flatMap(pom -> pom.getGraphMaps().stream());

        return Stream.concat(subjectGraphMaps, pomGraphMaps).anyMatch(graphMap -> !isDefaultGraph(graphMap));
    }

    private static boolean isDefaultGraph(GraphMap graphMap) {
        var constant = graphMap.getConstant();
        return constant != null && (constant.equals(Rdf.Rr.defaultGraph) || constant.equals(Rdf.Rml.defaultGraph));
    }

    /** Where a term sits in a statement, which fixes what may produce it. */
    private enum TermPosition {
        SUBJECT,
        PREDICATE,
        OBJECT,
        GRAPH
    }

    /**
     * One mapping's analysis. Holds the reasons found so far, which is why it is an object rather
     * than a chain of pure functions: every rule reports, and reporting all of them is the point.
     */
    private static final class MappingAnalysis {

        private final DirectPlanRequest request;

        private final List<Ineligibility> ineligibilities = new ArrayList<>();

        private final Set<Guard> guards = new LinkedHashSet<>();

        private MappingAnalysis(DirectPlanRequest request) {
            this.request = request;
        }

        private DirectPlanResult analyze() {
            var subjectMap = resolveSubjectMap();
            if (subjectMap.isEmpty()) {
                return DirectPlanResult.ineligible(ineligibilities);
            }

            var subject = classifyTerm(subjectMap.get(), TermPosition.SUBJECT);
            var subjectGraphMaps = subjectMap.get().getGraphMaps();
            var subjectGraphs = classifyGraphs(subjectGraphMaps);
            var subjectFields = subject.map(TermRecipe::referencedFields).orElseGet(List::of);

            var branches = new ArrayList<>(classTripleBranches(subjectMap.get(), subjectGraphs, subjectFields));
            for (var pom : request.predicateObjectMaps()) {
                branches.addAll(pomBranches(pom, subjectGraphMaps, subjectGraphs, subjectFields));
            }

            // Only asked once nothing else objected, so a mapping that was going to be refused anyway
            // is not also reported as empty.
            if (ineligibilities.isEmpty() && branches.isEmpty()) {
                reject(
                        IneligibilityReason.MAPPING_PRODUCES_NO_STATEMENTS,
                        "no classes and no predicate-object maps to plan");
            }

            if (!ineligibilities.isEmpty()) {
                return DirectPlanResult.ineligible(ineligibilities);
            }

            return DirectPlanResult.eligible(new DirectPlan(
                    subject.orElseThrow(), branches, DedupPlan.NONE, List.copyOf(guards), request.format()));
        }

        private Optional<SubjectMap> resolveSubjectMap() {
            var subjectMaps = request.triplesMap().getSubjectMaps();
            if (subjectMaps.size() > 1) {
                reject(
                        IneligibilityReason.MULTIPLE_SUBJECT_MAPS,
                        "%d subject maps declared".formatted(subjectMaps.size()));
                return Optional.empty();
            }
            var subjectMap = subjectMaps.stream().findFirst();
            if (subjectMap.isEmpty()) {
                reject(IneligibilityReason.NO_SUBJECT_MAP, "the TriplesMap declares no subject map");
                return Optional.empty();
            }
            if (isBlankNodeGenerating(subjectMap.get())) {
                reject(
                        IneligibilityReason.GENERATED_BLANK_NODE_SUBJECT,
                        "the subject map carries no expression, so each row gets a fresh blank node");
                return Optional.empty();
            }
            return subjectMap;
        }

        /** Mirrors the engine's own test for a subject map that yields a freshly generated blank node. */
        private static boolean isBlankNodeGenerating(SubjectMap subjectMap) {
            return subjectMap.getConstant() == null
                    && subjectMap.getReferenceExpressionSet().isEmpty()
                    && subjectMap.getGathers().isEmpty()
                    && subjectMap.getFunctionExecution() == null
                    && subjectMap.getFunctionValue() == null;
        }

        private List<PomBranch> classTripleBranches(
                SubjectMap subjectMap, List<Optional<TermRecipe>> subjectGraphs, List<String> subjectFields) {
            if (!request.emitsClassTriples() || subjectMap.getClasses().isEmpty()) {
                return List.of();
            }
            // The same veto pomBranches applies, for the same reason. The engine collects graph terms
            // into a Set, so two graph maps rendering one IRI yield one statement there and one per
            // branch here. Class triples never pass through pomBranches, so without this a TriplesMap
            // with classes and two graph maps but no predicate-object maps would be planned as
            // eligible and emit the duplicate.
            if (subjectGraphs.size() > 1) {
                reject(
                        IneligibilityReason.MULTIPLE_GRAPH_MAPS,
                        "%d graph maps apply to the class triples of %s"
                                .formatted(subjectGraphs.size(), subjectMap.getResourceName()));
                return List.of();
            }
            var branches = new ArrayList<PomBranch>();
            for (var classIri : subjectMap.getClasses()) {
                for (var graph : subjectGraphs) {
                    branches.addAll(branchesFor(
                            new TermRecipe.ConstantIri(RDF.TYPE.stringValue()),
                            new TermRecipe.ConstantIri(classIri.stringValue()),
                            graph.stream().toList(),
                            subjectFields,
                            List.of(),
                            List.of()));
                }
            }
            return branches;
        }

        private List<PomBranch> pomBranches(
                PredicateObjectMap pom,
                Set<GraphMap> subjectGraphMaps,
                List<Optional<TermRecipe>> subjectGraphs,
                List<String> subjectFields) {
            var graphs = graphsFor(pom, subjectGraphMaps, subjectGraphs);
            if (graphs.size() > 1) {
                reject(
                        IneligibilityReason.MULTIPLE_GRAPH_MAPS,
                        "%d graph maps apply to %s".formatted(graphs.size(), pom.getResourceName()));
                return List.of();
            }
            if (pom.getPredicateMaps().size() > 1) {
                reject(
                        IneligibilityReason.MULTIPLE_PREDICATE_MAPS,
                        "%d predicate maps declared on %s"
                                .formatted(pom.getPredicateMaps().size(), pom.getResourceName()));
                return List.of();
            }

            var predicates = pom.getPredicateMaps().stream()
                    .map(predicateMap -> classifyTerm(predicateMap, TermPosition.PREDICATE))
                    .flatMap(Optional::stream)
                    .toList();
            var objects = pom.getObjectMaps().stream()
                    .map(this::classifyObject)
                    .flatMap(Optional::stream)
                    .toList();

            var branches = new ArrayList<PomBranch>();
            for (var predicate : predicates) {
                for (var object : objects) {
                    for (var graph : graphs) {
                        branches.addAll(branchesFor(
                                predicate,
                                object,
                                graph.stream().toList(),
                                subjectFields,
                                predicate.referencedFields(),
                                object.referencedFields()));
                    }
                }
            }
            return branches;
        }

        /**
         * One statement shape becomes two when its graph is nullable. The engine emits the statement
         * either way — into the named graph when the graph term is present, into the default graph when
         * it is absent — so a single branch filtered on the graph's fields would drop every row the graph
         * does not cover.
         *
         * <p>No companion is added for a graph that reads no field: a constant graph term is never
         * absent, and a companion guarded by nothing would duplicate every statement.
         */
        private List<PomBranch> branchesFor(
                TermRecipe predicate,
                TermRecipe object,
                List<TermRecipe> graph,
                List<String> subjectFields,
                List<String> predicateFields,
                List<String> objectFields) {
            var graphTerm = graph.stream().findFirst();
            var graphFields = graphTerm.map(TermRecipe::referencedFields).orElseGet(List::of);
            var withGraph = new PomBranch(
                    predicate,
                    object,
                    graphTerm,
                    requiredNonNullFields(subjectFields, predicateFields, objectFields, graphFields),
                    Set.of());

            if (graphFields.isEmpty()) {
                return List.of(withGraph);
            }
            var withoutGraph = new PomBranch(
                    predicate,
                    object,
                    Optional.empty(),
                    requiredNonNullFields(subjectFields, predicateFields, objectFields, List.of()),
                    Set.copyOf(graphFields));
            return List.of(withGraph, withoutGraph);
        }

        /**
         * A POM's own graph maps do not replace the subject's — a statement lands in every graph
         * either level names. Which level <em>declared</em> a graph map has to be asked of the maps
         * themselves, because an explicit default graph is also recorded as "no graph term".
         */
        private List<Optional<TermRecipe>> graphsFor(
                PredicateObjectMap pom, Set<GraphMap> subjectGraphMaps, List<Optional<TermRecipe>> subjectGraphs) {
            if (pom.getGraphMaps().isEmpty()) {
                return subjectGraphs;
            }
            var pomGraphs = classifyGraphs(pom.getGraphMaps());
            if (subjectGraphMaps.isEmpty()) {
                return pomGraphs;
            }
            var combined = new LinkedHashSet<>(subjectGraphs);
            combined.addAll(pomGraphs);
            return List.copyOf(combined);
        }

        private static Set<String> requiredNonNullFields(
                List<String> subjectFields,
                List<String> predicateFields,
                List<String> objectFields,
                List<String> graphFields) {
            var fields = new LinkedHashSet<>(subjectFields);
            fields.addAll(predicateFields);
            fields.addAll(objectFields);
            fields.addAll(graphFields);
            return fields;
        }

        /**
         * An empty recipe stands for the default graph, which is what both no graph map at all and an
         * explicit {@code rr:defaultGraph} produce.
         */
        private List<Optional<TermRecipe>> classifyGraphs(Set<GraphMap> graphMaps) {
            if (graphMaps.isEmpty()) {
                return List.of(Optional.empty());
            }
            return graphMaps.stream()
                    .map(graphMap -> isDefaultGraph(graphMap)
                            ? Optional.of(Optional.<TermRecipe>empty())
                            : classifyTerm(graphMap, TermPosition.GRAPH).map(Optional::of))
                    .flatMap(Optional::stream)
                    .toList();
        }

        private Optional<TermRecipe> classifyObject(BaseObjectMap baseObjectMap) {
            if (baseObjectMap instanceof ObjectMap objectMap) {
                return classifyTerm(objectMap, TermPosition.OBJECT);
            }
            return reject(
                    IneligibilityReason.REF_OBJECT_MAP_UNSUPPORTED,
                    ("%s is a referencing object map; resolving one needs the RefObjectMap-to-prefix mapping"
                                    + " held on ResolvedMapping in carml-engine")
                            .formatted(baseObjectMap.getResourceName()));
        }

        private Optional<TermRecipe> classifyTerm(TermMap termMap, TermPosition position) {
            var structural = structuralRejection(termMap, position);
            if (structural.isPresent()) {
                return reject(structural.get());
            }
            // Before the constant branch: the engine validates the term type when it builds the
            // generator, whatever the expression turns out to be.
            var termTypeRejection = termTypeRejection(termMap, position);
            if (termTypeRejection.isPresent()) {
                return reject(termTypeRejection.get());
            }
            if (termMap.getConstant() != null) {
                return classifyConstant(termMap, position);
            }
            if (termMap.getTermType() == TermType.LITERAL) {
                return classifyLiteral((ObjectMap) termMap, position);
            }
            return classifyIri(termMap, position);
        }

        /** Rejections that hold whatever the term map's expression or term type turns out to be. */
        private static Optional<Ineligibility> structuralRejection(TermMap termMap, TermPosition position) {
            if (termMap.getInverseExpression() != null) {
                return Optional.of(Ineligibility.of(
                        IneligibilityReason.INVERSE_EXPRESSION_DECLARED,
                        describe(termMap, position, "declares an inverse expression")));
            }
            if (!termMap.getConditions().isEmpty()) {
                return Optional.of(Ineligibility.of(
                        IneligibilityReason.CONDITIONAL_TERM_MAP,
                        describe(termMap, position, "is gated by conditions")));
            }
            if (termMap instanceof GatherMap gatherMap
                    && !gatherMap.getGathers().isEmpty()) {
                return Optional.of(Ineligibility.of(
                        IneligibilityReason.GATHER_TERM_MAP,
                        describe(termMap, position, "gathers an RDF collection or container")));
            }
            if (termMap.getFunctionValue() != null || termMap.getFunctionExecution() != null) {
                return Optional.of(Ineligibility.of(
                        IneligibilityReason.FUNCTION_VALUED_TERM_MAP,
                        describe(termMap, position, "produces its term from a function")));
            }
            return Optional.empty();
        }

        private static Optional<Ineligibility> termTypeRejection(TermMap termMap, TermPosition position) {
            return switch (termMap.getTermType()) {
                case UNSAFE_IRI ->
                    Optional.of(Ineligibility.of(
                            IneligibilityReason.UNSAFE_IRI_TERM_TYPE,
                            describe(termMap, position, "has term type rml:UnsafeIRI")));
                case URI ->
                    Optional.of(Ineligibility.of(
                            IneligibilityReason.URI_TERM_TYPE, describe(termMap, position, "has term type rml:URI")));
                case BLANK_NODE ->
                    Optional.of(Ineligibility.of(
                            IneligibilityReason.BLANK_NODE_TERM_TYPE,
                            describe(termMap, position, "builds a blank node from data")));
                case LITERAL ->
                    position == TermPosition.OBJECT
                            ? Optional.empty()
                            : Optional.of(Ineligibility.of(
                                    IneligibilityReason.LITERAL_TERM_TYPE_IN_IRI_POSITION,
                                    describe(termMap, position, "has term type rml:Literal")));
                case IRI -> Optional.empty();
            };
        }

        private Optional<TermRecipe> classifyConstant(TermMap termMap, TermPosition position) {
            var constant = termMap.getConstant();
            if (constant instanceof IRI iri) {
                return Optional.of(new TermRecipe.ConstantIri(iri.stringValue()));
            }
            if (constant instanceof Literal literal && position == TermPosition.OBJECT) {
                if (termMap instanceof ObjectMap objectMap
                        && (objectMap.getLanguageMap() != null || objectMap.getDatatypeMap() != null)) {
                    return reject(
                            IneligibilityReason.CONSTANT_LITERAL_WITH_LANGUAGE_OR_DATATYPE_MAP,
                            describe(termMap, position, "is a constant literal with a language map or datatype map"));
                }
                return Optional.of(constantLiteralRecipe(literal));
            }
            return reject(
                    IneligibilityReason.UNSUPPORTED_CONSTANT_TERM_TYPE,
                    describe(
                            termMap,
                            position,
                            "has a constant of type %s"
                                    .formatted(constant.getClass().getSimpleName())));
        }

        /**
         * A constant literal without a language map or datatype map is emitted as authored. The caller
         * rejects one that has such a map, because the engine applies it.
         */
        private static TermRecipe.ConstantLiteral constantLiteralRecipe(Literal literal) {
            return literal.getLanguage()
                    .map(language ->
                            new TermRecipe.ConstantLiteral(literal.getLabel(), Optional.of(language), Optional.empty()))
                    .orElseGet(() -> new TermRecipe.ConstantLiteral(
                            literal.getLabel(),
                            Optional.empty(),
                            Optional.of(literal.getDatatype().stringValue())));
        }

        private Optional<TermRecipe> classifyIri(TermMap termMap, TermPosition position) {
            // The engine builds the datatype generator and passes the language map before it looks at the
            // term type, and evaluates both per row, so an invalid tag aborts the mapping even though the
            // emitted term would have ignored it.
            if (termMap instanceof ObjectMap objectMap) {
                if (objectMap.getLanguageMap() != null) {
                    return reject(
                            IneligibilityReason.LANGUAGE_MAP_IN_IRI_POSITION,
                            describe(termMap, position, "carries a language map in an IRI position"));
                }
                if (objectMap.getDatatypeMap() != null) {
                    return reject(
                            IneligibilityReason.DATATYPE_MAP_IN_IRI_POSITION,
                            describe(termMap, position, "carries a datatype map in an IRI position"));
                }
            }
            if (termMap.getReference() != null) {
                return reject(
                        IneligibilityReason.REFERENCE_IN_IRI_POSITION,
                        describe(termMap, position, "is a reference in an IRI position"));
            }
            if (termMap.getTemplate() == null) {
                return reject(
                        IneligibilityReason.NO_TERM_EXPRESSION,
                        describe(termMap, position, "has no constant, reference or template"));
            }

            var parts = templateParts(termMap.getTemplate());
            var fieldParts = parts.stream()
                    .filter(TemplatePart.FieldRef.class::isInstance)
                    .count();
            // Gates the proof below, which enumerates every presence pattern of the expressions.
            if (fieldParts > AbsoluteIriProof.MAX_PROVABLE_FIELDS) {
                return reject(
                        IneligibilityReason.TEMPLATE_TOO_MANY_EXPRESSIONS,
                        describe(termMap, position, "has %d expression segments".formatted(fieldParts)));
            }

            var reasonsBefore = ineligibilities.size();
            requireVarcharFields(parts, termMap, position);
            if (!AbsoluteIriProof.holdsFor(parts)) {
                reject(
                        IneligibilityReason.TEMPLATE_NOT_ABSOLUTE_IRI,
                        describe(
                                termMap,
                                position,
                                "renders a form the Java path would validate against the base IRI rather than"
                                        + " emit as-is"));
            }
            if (ineligibilities.size() > reasonsBefore) {
                return Optional.empty();
            }

            parts.stream()
                    .filter(TemplatePart.FieldRef.class::isInstance)
                    .map(part -> ((TemplatePart.FieldRef) part).field())
                    .forEach(field -> guards.add(new Guard(GuardKind.IRI_SAFE_ASCII, field)));

            return Optional.of(new TermRecipe.TemplateIri(parts));
        }

        private Optional<TermRecipe> classifyLiteral(ObjectMap objectMap, TermPosition position) {
            if (objectMap.getReference() != null) {
                return referenceLiteral(objectMap, position);
            }
            if (objectMap.getTemplate() != null) {
                return templateLiteral(objectMap, position);
            }
            return reject(
                    IneligibilityReason.NO_TERM_EXPRESSION,
                    describe(objectMap, position, "has no constant, reference or template"));
        }

        /**
         * The checks below all run before the verdict is read, so a term map with two problems
         * reports both.
         */
        private Optional<TermRecipe> referenceLiteral(ObjectMap objectMap, TermPosition position) {
            var reasonsBefore = ineligibilities.size();
            var field = objectMap.getReference();

            requireVarcharField(field, objectMap, position);
            var language = constantLanguage(objectMap.getLanguageMap(), objectMap, position);
            var datatype = constantDatatype(objectMap, position, List.of(field), language.isPresent());

            if (ineligibilities.size() > reasonsBefore) {
                return Optional.empty();
            }
            return Optional.of(new TermRecipe.ReferenceLiteral(field, language, datatype));
        }

        private Optional<TermRecipe> templateLiteral(ObjectMap objectMap, TermPosition position) {
            var reasonsBefore = ineligibilities.size();
            var parts = templateParts(objectMap.getTemplate());

            requireVarcharFields(parts, objectMap, position);
            var language = constantLanguage(objectMap.getLanguageMap(), objectMap, position);
            // No guardable field: a declared datatype canonicalizes the rendered template, not the
            // fields it was rendered from.
            var datatype = constantDatatype(objectMap, position, List.of(), language.isPresent());

            if (ineligibilities.size() > reasonsBefore) {
                return Optional.empty();
            }
            return Optional.of(new TermRecipe.TemplateLiteral(parts, language, datatype));
        }

        private Optional<String> constantLanguage(LanguageMap languageMap, TermMap termMap, TermPosition position) {
            if (languageMap == null) {
                return Optional.empty();
            }
            if (isNotConstant(languageMap)) {
                reject(
                        IneligibilityReason.DYNAMIC_LANGUAGE_MAP,
                        describe(termMap, position, "takes its language tag from the data"));
                return Optional.empty();
            }
            if (!(languageMap.getConstant() instanceof Literal)) {
                reject(
                        IneligibilityReason.LANGUAGE_CONSTANT_NOT_LITERAL,
                        describe(termMap, position, "declares a language tag that is not a literal"));
                return Optional.empty();
            }
            var languageTag = languageMap.getConstant().stringValue();
            if (!RdfValues.isValidLanguageTag(languageTag)) {
                reject(
                        IneligibilityReason.INVALID_CONSTANT_LANGUAGE_TAG,
                        describe(termMap, position, "declares language tag '%s'".formatted(languageTag)));
                return Optional.empty();
            }
            return Optional.of(languageTag);
        }

        /**
         * A language tag makes the declared datatype unreachable in the emitted term, but not
         * unreachable in the engine: {@code getOverrideDatatypes} is evaluated before the tag is
         * consulted, so a data-driven datatype map still runs per row and can still abort the mapping.
         * That check therefore stays; the lexical-form check and its guard do not, since nothing
         * downstream reads the result.
         */
        private Optional<String> constantDatatype(
                ObjectMap objectMap,
                TermPosition position,
                List<String> guardableFields,
                boolean discardedByLanguageTag) {
            var datatypeMap = objectMap.getDatatypeMap();
            if (datatypeMap == null) {
                return Optional.empty();
            }
            if (isNotConstant(datatypeMap)) {
                reject(
                        IneligibilityReason.DYNAMIC_DATATYPE_MAP,
                        describe(objectMap, position, "takes its datatype from the data"));
                return Optional.empty();
            }
            if (!(datatypeMap.getConstant() instanceof IRI datatype)) {
                reject(
                        IneligibilityReason.DATATYPE_CONSTANT_NOT_IRI,
                        describe(objectMap, position, "declares a datatype that is not an IRI"));
                return Optional.empty();
            }
            if (discardedByLanguageTag) {
                return Optional.empty();
            }

            if (datatype.equals(RDF.LANGSTRING)) {
                reject(
                        IneligibilityReason.LANG_STRING_WITHOUT_LANGUAGE_TAG,
                        describe(objectMap, position, "declares rdf:langString without a language tag"));
                return Optional.empty();
            }
            if (isLexicalFormPreserving(datatype)) {
                return Optional.of(datatype.stringValue());
            }
            if (datatype.equals(XSD.INTEGER) && guardableFields.size() == 1) {
                guards.add(new Guard(GuardKind.CANONICAL_XSD_INTEGER, guardableFields.getFirst()));
                return Optional.of(datatype.stringValue());
            }
            reject(
                    IneligibilityReason.NON_CANONICAL_XSD_DATATYPE,
                    describe(
                            objectMap,
                            position,
                            "declares %s, whose canonical lexical form is not the source string"
                                    .formatted(datatype.stringValue())));
            return Optional.empty();
        }

        /**
         * Whether normalizing under this datatype is the identity. {@code xsd:string} normalizes to
         * itself and a non-XSD datatype is never normalized at all; every other XSD datatype rewrites
         * at least some input, and rejects some outright.
         */
        private static boolean isLexicalFormPreserving(IRI datatype) {
            return datatype.equals(XSD.STRING) || !CoreDatatype.from(datatype).isXSDDatatype();
        }

        private static boolean isNotConstant(ExpressionMap expressionMap) {
            return expressionMap.getConstant() == null
                    || !expressionMap.getConditions().isEmpty();
        }

        private void requireVarcharFields(List<TemplatePart> parts, TermMap termMap, TermPosition position) {
            parts.stream()
                    .filter(TemplatePart.FieldRef.class::isInstance)
                    .map(part -> ((TemplatePart.FieldRef) part).field())
                    .distinct()
                    .forEach(field -> requireVarcharField(field, termMap, position));
        }

        private void requireVarcharField(String field, TermMap termMap, TermPosition position) {
            var kind = request.fieldTypeOracle().kindOf(field);
            if (kind == FieldKind.VARCHAR) {
                return;
            }
            var reason = kind == FieldKind.TYPED
                    ? IneligibilityReason.NON_VARCHAR_FIELD
                    : IneligibilityReason.UNKNOWN_FIELD_TYPE;
            reject(reason, describe(termMap, position, "reads field '%s', reported as %s".formatted(field, kind)));
        }

        private static List<TemplatePart> templateParts(Template template) {
            Set<Template.Segment> expressionSegments =
                    Set.copyOf(template.getExpressionSegmentMap().keySet());
            return template.getSegments().stream()
                    .map(segment -> expressionSegments.contains(segment)
                            ? (TemplatePart) new TemplatePart.FieldRef(segment.getValue())
                            : new TemplatePart.Literal(segment.getValue()))
                    .toList();
        }

        private static String describe(TermMap termMap, TermPosition position, String what) {
            return "%s term map %s %s".formatted(position, termMap.getResourceName(), what);
        }

        private Optional<TermRecipe> reject(IneligibilityReason reason, String detail) {
            return reject(Ineligibility.of(reason, detail));
        }

        private Optional<TermRecipe> reject(Ineligibility ineligibility) {
            ineligibilities.add(ineligibility);
            return Optional.empty();
        }
    }
}
