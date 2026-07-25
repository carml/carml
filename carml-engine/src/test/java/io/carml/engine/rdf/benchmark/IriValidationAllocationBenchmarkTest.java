package io.carml.engine.rdf.benchmark;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.withPrecision;
import static org.eclipse.rdf4j.model.util.Values.iri;

import com.sun.management.ThreadMXBean;
import io.carml.engine.MappedValue;
import io.carml.engine.TermGeneratorFactoryException;
import io.carml.engine.rdf.CanonicalRdfLexicalForm;
import io.carml.engine.rdf.RdfExpressionMapEvaluation;
import io.carml.engine.rdf.RdfMappedValue;
import io.carml.engine.rdf.RdfTermGeneratorConfig;
import io.carml.engine.rdf.RdfTermGeneratorFactory;
import io.carml.functions.FunctionRegistry;
import io.carml.logicalsourceresolver.DatatypeMapper;
import io.carml.logicalsourceresolver.ExpressionEvaluation;
import io.carml.model.PredicateMap;
import io.carml.model.TermMap;
import io.carml.model.TermType;
import io.carml.model.impl.CarmlPredicateMap;
import io.carml.model.impl.template.TemplateParser;
import io.carml.util.IriSafeMaker;
import io.carml.util.RdfValues;
import java.lang.management.ManagementFactory;
import java.text.Normalizer;
import java.util.List;
import java.util.Optional;
import java.util.stream.IntStream;
import lombok.extern.slf4j.Slf4j;
import org.eclipse.rdf4j.common.net.ParsedIRI;
import org.eclipse.rdf4j.model.IRI;
import org.eclipse.rdf4j.model.Value;
import org.eclipse.rdf4j.model.ValueFactory;
import org.eclipse.rdf4j.model.impl.SimpleValueFactory;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.mockito.Mockito;

/**
 * Mechanism-proof benchmark for skipping IRI validation on templates whose rendered form was proven
 * valid once, when the term generator was built, rather than parsed once per row.
 *
 * <p>Both arms render the same template from the same row values and produce the same terms; they
 * differ only in what happens to the rendered lexical form:
 *
 * <ul>
 *   <li><b>validating</b> — the chain as it stood before, reproduced in this file: parse the lexical
 *       form, fall back to parsing the base IRI followed by it, and fail if neither is an absolute
 *       IRI.
 *   <li><b>proven</b> — the term generator as it now stands, which for a proven template constructs
 *       the IRI directly behind a character-class check.
 * </ul>
 *
 * <p>Two scenarios are proven templates (an absolute and a base-prefixed one) and two are controls
 * that must not change: a template that cannot be proven, and a plain reference-valued IRI term map,
 * which is deliberately left on the validating path.
 *
 * <p>Allocation is measured with {@link ThreadMXBean#getThreadAllocatedBytes(long)} on the running
 * thread, which is a precise running counter unaffected by GC timing. A parsed IRI is a large,
 * unmissable 224 bytes, so the allocation delta alone tells the story — but
 * {@link #provenTemplatesParseNoIriPerRow()} also counts the parses directly, by intercepting
 * {@link ParsedIRI} construction.
 *
 * <p>Excluded from normal test runs (in the {@code benchmark} package); run with:
 *
 * <pre>{@code
 * mvn test -pl carml-engine -Dcheckstyle.skip=true -Pbenchmark
 * }</pre>
 */
@Slf4j
@Tag("benchmark")
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class IriValidationAllocationBenchmarkTest {

    private static final int ROWS = 1_000_000;

    private static final int WARM_UP_ROWS = 200_000;

    private static final int COUNTING_ROWS = 1_000;

    // Measured size of one org.eclipse.rdf4j.common.net.ParsedIRI on this JVM.
    private static final double PARSED_IRI_BYTES = 224.0;

    private static final ValueFactory VALUE_FACTORY = SimpleValueFactory.getInstance();

    private static final IRI BASE_IRI = iri("http://example.org/");

    private static final DatatypeMapper NO_DATATYPE = reference -> Optional.empty();

    private static final RdfTermGeneratorConfig CONFIG = RdfTermGeneratorConfig.builder()
            .baseIri(BASE_IRI)
            .valueFactory(VALUE_FACTORY)
            .normalizationForm(Normalizer.Form.NFC)
            .iriUpperCasePercentEncoding(true)
            .build();

    private static final RdfTermGeneratorFactory FACTORY = RdfTermGeneratorFactory.of(CONFIG);

    private static final List<Scenario> SCENARIOS = List.of(
            new Scenario("absolute template", templateMap("http://example.org/person/{id}"), true),
            new Scenario("relative template", templateMap("person/{id}"), true),
            new Scenario("unprovable template", templateMap("http://example.org:{id}/person"), false),
            new Scenario("reference, termType IRI", referenceMap("id"), false));

    @Test
    void provenTemplatesAllocateNoValidationPerRow() {
        LOG.info("");
        LOG.info("=== IRI validation allocation benchmark ({} rows) ===", ROWS);
        LOG.info(
                "{}",
                "%-26s | %-10s | %14s | %12s | %10s | %13s"
                        .formatted("scenario", "mode", "alloc (MB)", "bytes/row", "ns/row", "time (ms)"));

        for (var scenario : SCENARIOS) {
            var validating = runner(scenario, Mode.VALIDATING);
            var proven = runner(scenario, Mode.PROVEN);

            validating.run(WARM_UP_ROWS);
            proven.run(WARM_UP_ROWS);

            var validatingResult = validating.run(ROWS);
            var provenResult = proven.run(ROWS);

            LOG.info("{}", format(scenario.name(), "validating", validatingResult));
            LOG.info("{}", format(scenario.name(), "proven", provenResult));

            assertThat(provenResult.lastResult())
                    .as("%s: both arms must generate the same terms", scenario.name())
                    .isEqualTo(validatingResult.lastResult());

            // The saving is an absolute one — a parse that no longer happens — not a proportion of
            // the row. Most of what a row allocates is the IRI-safe encoder, which both arms pay.
            var saved = validatingResult.bytesPerRow() - provenResult.bytesPerRow();
            LOG.info(
                    "{}",
                    "%-26s | %-10s | %14s | %12.1f | %10.1f | %13s"
                            .formatted(
                                    scenario.name(),
                                    "saved",
                                    "",
                                    saved,
                                    validatingResult.nanosPerRow() - provenResult.nanosPerRow(),
                                    ""));

            if (scenario.proven()) {
                assertThat(saved)
                        .as("%s: the proven path must save the parse it no longer performs", scenario.name())
                        .isGreaterThan(PARSED_IRI_BYTES * 0.7);
            } else {
                assertThat(saved)
                        .as("%s: the control must keep allocating what it always did", scenario.name())
                        .isCloseTo(0.0, withPrecision(32.0));
            }
        }
    }

    /**
     * The direct count: how many {@link ParsedIRI} instances each scenario constructs per row. The
     * generators are built outside the intercepting scope, because classifying a template parses
     * probe IRIs — that is the once-per-mapping cost the per-row saving pays for.
     */
    @Test
    void provenTemplatesParseNoIriPerRow() {
        var generators = SCENARIOS.stream()
                .map(scenario -> FACTORY.getPredicateGenerator(scenario.termMap()))
                .toList();

        LOG.info("");
        LOG.info("=== ParsedIRI constructions per row ({} rows) ===", COUNTING_ROWS);

        for (var index = 0; index < SCENARIOS.size(); index++) {
            var scenario = SCENARIOS.get(index);
            var generator = generators.get(index);

            long constructed;
            try (var parsedIris = Mockito.mockConstruction(ParsedIRI.class)) {
                for (var row = 0; row < COUNTING_ROWS; row++) {
                    try {
                        generator.apply(rowEvaluation(row), NO_DATATYPE);
                    } catch (TermGeneratorFactoryException expected) {
                        // With ParsedIRI intercepted every lexical form reads as invalid, so the
                        // validating path fails. Only the count matters here.
                    }
                }
                constructed = parsedIris.constructed().size();
            }

            LOG.info(
                    "{}",
                    "%-26s | %8d constructions | %6.2f per row"
                            .formatted(scenario.name(), constructed, constructed / (double) COUNTING_ROWS));

            if (scenario.proven()) {
                assertThat(constructed)
                        .as("%s: a proven template must not parse an IRI per row", scenario.name())
                        .isZero();
            } else {
                assertThat(constructed)
                        .as("%s: the control must still validate per row", scenario.name())
                        .isPositive();
            }
        }
    }

    private enum Mode {
        VALIDATING,
        PROVEN
    }

    private RunnerFunction runner(Scenario scenario, Mode mode) {
        if (mode == Mode.PROVEN) {
            var generator = FACTORY.getPredicateGenerator(scenario.termMap());
            return rows -> measure(rows, row -> generator.apply(rowEvaluation(row), NO_DATATYPE));
        }
        var termMap = scenario.termMap();
        var evaluation = lexicalFormEvaluation(termMap);
        return rows -> measure(rows, row -> validatingArm(evaluation, termMap, rowEvaluation(row)));
    }

    /**
     * The per-row path as it stood before the fast path — the same evaluation, the same lexical
     * form, the same mapped value wrapping — so the delta between the arms is the validation and
     * nothing else.
     */
    private static List<MappedValue<Value>> validatingArm(
            RdfExpressionMapEvaluation evaluation, TermMap termMap, ExpressionEvaluation row) {
        var mappedDatatype = termMap.getReference() == null
                ? null
                : NO_DATATYPE.apply(termMap.getReference()).orElse(null);

        return evaluation.evaluate(row, NO_DATATYPE, Object.class).stream()
                .map(value -> CanonicalRdfLexicalForm.get().apply(value, mappedDatatype))
                .map(lexicalForm -> validatingGenerateIriTerm(lexicalForm, termMap))
                .toList();
    }

    private static MappedValue<Value> validatingGenerateIriTerm(String lexicalForm, TermMap termMap) {
        if (RdfValues.isValidIri(lexicalForm)) {
            return RdfMappedValue.of(VALUE_FACTORY.createIRI(lexicalForm), termMap.getLogicalTargets());
        }

        var iri = BASE_IRI.stringValue() + lexicalForm;
        if (RdfValues.isValidIri(iri)) {
            return RdfMappedValue.of(VALUE_FACTORY.createIRI(iri), termMap.getLogicalTargets());
        }

        throw new TermGeneratorFactoryException(String.format(
                "Could not generate a valid iri from term lexical form [%s] as-is, or prefixed with base iri [%s]",
                lexicalForm, BASE_IRI));
    }

    private static RdfExpressionMapEvaluation lexicalFormEvaluation(TermMap termMap) {
        return RdfExpressionMapEvaluation.builder()
                .expressionMap(termMap)
                .functionRegistry(FunctionRegistry.create())
                .normalizationForm(Normalizer.Form.NFC)
                .rdfTermGeneratorFactory(FACTORY)
                .templateReferenceValueTransformingFunction(IriSafeMaker.create(Normalizer.Form.NFC, true))
                .build();
    }

    private static PredicateMap templateMap(String template) {
        return CarmlPredicateMap.builder()
                .template(TemplateParser.getInstance().parse(template))
                .build();
    }

    private static PredicateMap referenceMap(String reference) {
        return CarmlPredicateMap.builder()
                .reference(reference)
                .termType(TermType.IRI)
                .build();
    }

    private static Result measure(int rows, RowEvaluator rowEvaluator) {
        var threadBean = (ThreadMXBean) ManagementFactory.getThreadMXBean();
        // getId() rather than the JDK-19 threadId(), which is not visible under --release 17.
        var threadId = Thread.currentThread().getId();

        System.gc();
        var allocatedBefore = threadBean.getThreadAllocatedBytes(threadId);
        var startNanos = System.nanoTime();

        List<? extends MappedValue<? extends Value>> lastResult = null;
        for (var row = 0; row < rows; row++) {
            lastResult = rowEvaluator.evaluate(row);
        }

        var elapsedNanos = System.nanoTime() - startNanos;
        var allocated = threadBean.getThreadAllocatedBytes(threadId) - allocatedBefore;

        return new Result(allocated, elapsedNanos, rows, stringify(lastResult));
    }

    // Row values are precomputed so the measurement is not swamped by generating them.
    private static final int DISTINCT_ROWS = 1024;

    private static final List<String> IDS =
            IntStream.range(0, DISTINCT_ROWS).mapToObj(Integer::toString).toList();

    private static ExpressionEvaluation rowEvaluation(int row) {
        var id = IDS.get(row % DISTINCT_ROWS);
        return reference -> reference.equals("id") ? Optional.of(id) : Optional.empty();
    }

    private static List<String> stringify(List<? extends MappedValue<? extends Value>> values) {
        return values == null
                ? List.of()
                : values.stream()
                        .map(MappedValue::getValue)
                        .map(Value::stringValue)
                        .toList();
    }

    private static String format(String name, String mode, Result result) {
        return "%-26s | %-10s | %14.1f | %12.1f | %10.1f | %13d"
                .formatted(
                        name,
                        mode,
                        result.allocatedBytes() / (1024.0 * 1024.0),
                        result.bytesPerRow(),
                        result.nanosPerRow(),
                        result.elapsedNanos() / 1_000_000);
    }

    @FunctionalInterface
    private interface RowEvaluator {
        List<? extends MappedValue<? extends Value>> evaluate(int row);
    }

    @FunctionalInterface
    private interface RunnerFunction {
        Result run(int rows);
    }

    private record Scenario(String name, PredicateMap termMap, boolean proven) {}

    private record Result(long allocatedBytes, long elapsedNanos, int rows, List<String> lastResult) {

        double bytesPerRow() {
            return allocatedBytes / (double) rows;
        }

        double nanosPerRow() {
            return elapsedNanos / (double) rows;
        }
    }
}
