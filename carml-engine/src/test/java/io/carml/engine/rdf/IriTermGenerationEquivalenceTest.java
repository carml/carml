package io.carml.engine.rdf;

import static org.assertj.core.api.Assertions.assertThat;
import static org.eclipse.rdf4j.model.util.Values.iri;

import io.carml.engine.MappedValue;
import io.carml.engine.TermGeneratorFactoryException;
import io.carml.functions.FunctionRegistry;
import io.carml.logicalsourceresolver.DatatypeMapper;
import io.carml.logicalsourceresolver.ExpressionEvaluation;
import io.carml.model.TermMap;
import io.carml.model.TermType;
import io.carml.model.impl.CarmlPredicateMap;
import io.carml.model.impl.template.TemplateParser;
import io.carml.util.IriSafeMaker;
import io.carml.util.RdfValues;
import java.text.Normalizer;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Supplier;
import java.util.stream.Stream;
import org.eclipse.rdf4j.model.IRI;
import org.eclipse.rdf4j.model.Value;
import org.eclipse.rdf4j.model.ValueFactory;
import org.eclipse.rdf4j.model.impl.SimpleValueFactory;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * Equivalence sweep for the templated-IRI fast path: for a corpus of templates crossed with row
 * values, the generator must produce exactly what the validating chain it replaced produced — the
 * same {@link Value}s in the same order, or the same exception type carrying the same message.
 *
 * <p>The "before" arm is inlined here rather than called, following
 * {@code TemplateEvaluationAllocationBenchmarkTest}: it is a replica of the chain as it stood before
 * the fast path, so this test keeps its own baseline and does not depend on code that is gone.
 */
class IriTermGenerationEquivalenceTest {

    private static final IRI BASE_IRI = iri("http://example.org/");

    private static final ValueFactory VALUE_FACTORY = SimpleValueFactory.getInstance();

    private static final DatatypeMapper NO_DATATYPE = reference -> Optional.empty();

    /** Values a source field can carry, including the ones that broke the encoder. */
    private static List<List<String>> rowValues() {
        return List.of(
                List.of("1"),
                List.of("simple"),
                List.of(""), // present but empty
                List.of("hello world"), // space, encoded
                List.of("a/b"), // slash, encoded
                List.of("a:b"), // colon, encoded
                List.of("100%"), // percent, encoded
                List.of("%41"), // already looks pct-encoded, gets double-encoded
                List.of("a?b#c"),
                List.of("[::1]"),
                List.of("~tilde~"),
                List.of("1.2.3.4"), // a host value that ParsedIRI reads as an IPv4 address
                List.of("0.0"),
                List.of("Zoë"), // BMP ucschar, passes through
                List.of("中文"),
                List.of(" "), // first ucschar
                List.of(Character.toString(0x1F600)), // astral ucschar, passes through
                List.of(Character.toString(0x10020)), // astral ucschar that used to become a space
                List.of(Character.toString(0x1003A)), // astral ucschar that used to become a colon
                List.of("urn" + Character.toString(0x1003A) + "x"), // …which used to make this a scheme
                List.of(Character.toString(0xF0000)), // astral non-ucschar, pct-encoded
                List.of("\n\t"),
                List.of("a", "b"), // multi-valued
                List.of("x", "hello world", "Zoë"),
                List.of()); // present with no values, which suppresses the term
    }

    private static final List<String> TEMPLATES = List.of(
            "http://ex.org/{v}", // ABSOLUTE
            "http://ex.org/{v}/{w}",
            "http://{v}.ex.org/x", // VALIDATE: the value lands in the host
            "http://{v}/x",
            "http://{v}@ex.org/x",
            "urn:example:{v}",
            "http://ex.org/x?q={v}#f",
            "http://ex.org/fixed", // ABSOLUTE, no expressions
            "person/{v}", // BASE_PREFIXED
            "{v}",
            "{v}/{w}",
            "fixed/path", // BASE_PREFIXED, no expressions
            "http://ex.org/a b/{v}", // VALIDATE
            "http://ex.org:{v}/x",
            "http://[::{v}]/x",
            "http://192.168.0.{v}/x",
            "{v}://x",
            "http://ex.org/%4{v}",
            "%{v}",
            "a:{v}//::");

    static Stream<Arguments> corpus() {
        return TEMPLATES.stream()
                .flatMap(template -> rowValues().stream()
                        .flatMap(values -> Stream.of(
                                Arguments.of(template, values, Set.<String>of()),
                                Arguments.of(template, values, Set.of("v")))));
    }

    @ParameterizedTest(name = "[{index}] {0} <- {1} (iri-safe: {2})")
    @MethodSource("corpus")
    void generateIriTerm_matchesTheValidatingChainItReplaced(
            String template, List<String> values, Set<String> iriSafeFieldNames) {
        var config = RdfTermGeneratorConfig.builder()
                .baseIri(BASE_IRI)
                .valueFactory(VALUE_FACTORY)
                .normalizationForm(Normalizer.Form.NFC)
                .iriUpperCasePercentEncoding(true)
                .iriSafeFieldNames(iriSafeFieldNames)
                .build();
        var factory = RdfTermGeneratorFactory.of(config);

        // A predicate map rather than a subject map: a subject map whose template has no expressions
        // is a blank subject map and never reaches IRI generation at all, which would silently drop
        // the two expressionless templates from this sweep.
        var predicateMap = CarmlPredicateMap.builder()
                .template(TemplateParser.getInstance().parse(template))
                .build();
        var generator = factory.getPredicateGenerator(predicateMap);
        var row = row(Map.of("v", values, "w", values));

        var expected = attempt(() -> beforeArm(factory, predicateMap, config, row));
        var actual = attempt(() -> generator.apply(row, NO_DATATYPE).stream()
                .map(MappedValue::getValue)
                .map(Value.class::cast)
                .toList());

        assertThat(actual.failureMessage())
                .as("template %s with values %s must fail exactly as before", template, values)
                .isEqualTo(expected.failureMessage());
        assertThat(actual.terms())
                .as("template %s with values %s must generate exactly what it generated before", template, values)
                .isEqualTo(expected.terms());
    }

    /**
     * The chain as it stood before the fast path: render the template, then for every lexical form
     * validate it, fall back to the base IRI, and fail if neither is a valid absolute IRI.
     */
    private static List<Value> beforeArm(
            RdfTermGeneratorFactory factory, TermMap termMap, RdfTermGeneratorConfig config, ExpressionEvaluation row) {
        return renderLexicalForms(factory, termMap, config, row).stream()
                .map(lexicalForm -> beforeGenerateIriTerm(lexicalForm, config))
                .toList();
    }

    private static Value beforeGenerateIriTerm(String lexicalForm, RdfTermGeneratorConfig config) {
        if (RdfValues.isValidIri(lexicalForm)) {
            return VALUE_FACTORY.createIRI(lexicalForm);
        }

        String iri = config.getBaseIri().stringValue() + lexicalForm;
        if (RdfValues.isValidIri(iri)) {
            return VALUE_FACTORY.createIRI(iri);
        }

        throw new TermGeneratorFactoryException(String.format(
                "Could not generate a valid iri from term lexical form [%s] as-is, or prefixed with base iri [%s]",
                lexicalForm, config.getBaseIri()));
    }

    /** The lexical forms the generator sees, produced the way the factory produces them. */
    private static List<String> renderLexicalForms(
            RdfTermGeneratorFactory factory, TermMap termMap, RdfTermGeneratorConfig config, ExpressionEvaluation row) {
        var transform = termMap.getTermType() == TermType.URI
                ? IriSafeMaker.createUriSafe(config.getNormalizationForm())
                : IriSafeMaker.create(config.getNormalizationForm(), config.isIriUpperCasePercentEncoding());

        var evaluation = RdfExpressionMapEvaluation.builder()
                .expressionMap(termMap)
                .functionRegistry(FunctionRegistry.create())
                .normalizationForm(config.getNormalizationForm())
                .rdfTermGeneratorFactory(factory)
                .templateReferenceValueTransformingFunction(transform)
                .iriSafeFieldNames(config.getIriSafeFieldNames())
                .build();

        return evaluation.evaluate(row, NO_DATATYPE, Object.class).stream()
                .map(value -> CanonicalRdfLexicalForm.get().apply(value, null))
                .toList();
    }

    private static ExpressionEvaluation row(Map<String, List<String>> fields) {
        var copy = new LinkedHashMap<>(fields);
        return reference -> Optional.<Object>ofNullable(copy.get(reference));
    }

    private static Outcome attempt(Supplier<List<Value>> arm) {
        try {
            return new Outcome(arm.get(), null);
        } catch (RuntimeException exception) {
            return new Outcome(null, "%s: %s".formatted(exception.getClass().getName(), exception.getMessage()));
        }
    }

    private record Outcome(List<Value> terms, String failureMessage) {}
}
