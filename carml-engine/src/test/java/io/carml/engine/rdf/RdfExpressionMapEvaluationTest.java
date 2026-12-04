package io.carml.engine.rdf;

import static org.assertj.core.api.Assertions.assertThat;

import io.carml.functions.FunctionDescriptor;
import io.carml.functions.FunctionRegistry;
import io.carml.functions.ParameterDescriptor;
import io.carml.functions.ReturnDescriptor;
import io.carml.logicalsourceresolver.DatatypeMapper;
import io.carml.logicalsourceresolver.ExpressionEvaluation;
import io.carml.model.impl.CarmlFunctionExecution;
import io.carml.model.impl.CarmlFunctionMap;
import io.carml.model.impl.CarmlInput;
import io.carml.model.impl.CarmlObjectMap;
import io.carml.model.impl.CarmlParameterMap;
import io.carml.model.impl.template.TemplateParser;
import java.text.Normalizer;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import org.eclipse.rdf4j.model.IRI;
import org.eclipse.rdf4j.model.impl.SimpleValueFactory;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Covers template evaluation reached through {@code rml:functionExecution} sub-maps. Unlike a term
 * map's own template — evaluated by an instance built once per term map — these are evaluated
 * through {@link RdfExpressionMapEvaluation#withExpressionMap}, which builds a derived instance per
 * evaluation, i.e. per row.
 */
class RdfExpressionMapEvaluationTest {

    private static final IRI TO_UPPER = SimpleValueFactory.getInstance().createIRI("http://example.org/fn/toUpperCase");

    private static final IRI INPUT_PARAM = SimpleValueFactory.getInstance().createIRI("http://example.org/fn/input");

    private static final DatatypeMapper NO_DATATYPE = reference -> Optional.empty();

    private FunctionRegistry functionRegistry;

    @BeforeEach
    void setUp() {
        functionRegistry = FunctionRegistry.create();
        functionRegistry.register(new FunctionDescriptor() {

            @Override
            public IRI getFunctionIri() {
                return TO_UPPER;
            }

            @Override
            public List<ParameterDescriptor> getParameters() {
                return List.of(new ParameterDescriptor(INPUT_PARAM, String.class, true));
            }

            @Override
            public List<ReturnDescriptor> getReturns() {
                return List.of(new ReturnDescriptor(null, String.class));
            }

            @Override
            public Object execute(Map<IRI, Object> parameterValues) {
                var value = parameterValues.get(INPUT_PARAM);
                return value == null ? null : value.toString().toUpperCase();
            }
        });
    }

    @Test
    void givenFunctionInputWithTemplate_whenEvaluated_thenTemplateIsRenderedBeforeTheFunctionRuns() {
        // Given
        var evaluation = evaluationWithTemplatedFunctionInput("{first}-{last}");

        // When
        var result = evaluation.evaluate(row("ada", "lovelace"), NO_DATATYPE, Object.class);

        // Then
        assertThat(result).containsExactly("ADA-LOVELACE");
    }

    @Test
    void givenFunctionInputWithTemplate_whenEvaluatedAcrossRows_thenEachRowRendersIndependently() {
        // Given — one evaluation reused across rows, deriving a fresh child evaluation per row
        var evaluation = evaluationWithTemplatedFunctionInput("{first}-{last}");

        // When
        var first = evaluation.evaluate(row("ada", "lovelace"), NO_DATATYPE, Object.class);
        var second = evaluation.evaluate(row("grace", "hopper"), NO_DATATYPE, Object.class);
        var third = evaluation.evaluate(row("ada", "lovelace"), NO_DATATYPE, Object.class);

        // Then
        assertThat(first).containsExactly("ADA-LOVELACE");
        assertThat(second).containsExactly("GRACE-HOPPER");
        assertThat(third).containsExactly("ADA-LOVELACE");
    }

    @Test
    void givenFunctionInputWithTemplate_whenARowIsMissingAField_thenTheInputProducesNoValue() {
        // Given
        var evaluation = evaluationWithTemplatedFunctionInput("{first}-{last}");

        // When — the empty-value rule suppresses the template, so the function gets no input
        var result = evaluation.evaluate(row("ada", null), NO_DATATYPE, Object.class);

        // Then
        assertThat(result).isEmpty();
    }

    @Test
    void givenFunctionInputWithTemplate_whenAFieldIsMultiValued_thenTheFirstRenderingFeedsAScalarParameter() {
        // Given
        var evaluation = evaluationWithTemplatedFunctionInput("{first}-{last}");

        ExpressionEvaluation row = reference -> switch (reference) {
            case "first" -> Optional.of(List.of("ada", "grace"));
            case "last" -> Optional.of("lovelace");
            default -> Optional.empty();
        };

        // When
        var result = evaluation.evaluate(row, NO_DATATYPE, Object.class);

        // Then — the template expands to two renderings, but binding them to a scalar parameter
        // keeps only the first. Pinned as-is: verified to be what this path produced before the
        // template was compiled, so the expansion reaching the function is unchanged.
        assertThat(result).containsExactly("ADA-LOVELACE");
    }

    /**
     * Builds an evaluation for an object map whose {@code rml:functionExecution} feeds the registered
     * uppercase function from an input value map carrying the given template.
     */
    private RdfExpressionMapEvaluation evaluationWithTemplatedFunctionInput(String template) {
        var inputValueMap = CarmlObjectMap.builder()
                .template(TemplateParser.getInstance().parse(template))
                .build();

        var functionExecution = CarmlFunctionExecution.builder()
                .functionMap(CarmlFunctionMap.builder().constant(TO_UPPER).build())
                .inputs(Set.of(CarmlInput.builder()
                        .parameterMap(CarmlParameterMap.builder()
                                .constant(INPUT_PARAM)
                                .build())
                        .inputValueMap(inputValueMap)
                        .build()))
                .build();

        var objectMap =
                CarmlObjectMap.builder().functionExecution(functionExecution).build();

        return RdfExpressionMapEvaluation.builder()
                .expressionMap(objectMap)
                .functionRegistry(functionRegistry)
                .normalizationForm(Normalizer.Form.NFC)
                .build();
    }

    private static ExpressionEvaluation row(String first, String last) {
        return reference -> switch (reference) {
            case "first" -> Optional.ofNullable(first);
            case "last" -> Optional.ofNullable(last);
            default -> Optional.empty();
        };
    }
}
