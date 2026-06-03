package io.carml.model.impl.template;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.params.provider.Arguments.arguments;

import io.carml.model.Template;
import io.carml.model.impl.CarmlTemplate;
import io.carml.model.impl.CarmlTemplate.ExpressionSegment;
import io.carml.model.impl.CarmlTemplate.TextSegment;
import java.util.Arrays;
import java.util.stream.Stream;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

class TemplateParserTest {

    private TemplateParser parser;

    @BeforeEach
    void createParser() {
        parser = TemplateParser.getInstance();
    }

    @Test
    void testTrailingVariable() {
        testTemplate("abc{xyz}", new TextSegment("abc"), new ExpressionSegment(0, "xyz"));
    }

    @Test
    void testTrailingTextSegment() {
        testTemplate("abc{xyz}x", new TextSegment("abc"), new ExpressionSegment(0, "xyz"), new TextSegment("x"));
    }

    @Test
    void testLeadingVariable() {
        testTemplate("{xyz}x", new ExpressionSegment(0, "xyz"), new TextSegment("x"));
    }

    @Test
    void testVariableOnly() {
        testTemplate("{xyz}", new ExpressionSegment(0, "xyz"));
    }

    @Test
    void testTextOnly() {
        testTemplate("xyz", new TextSegment("xyz"));
    }

    @Test
    void testEscaping() {
        testTemplate("xyz\\{", new TextSegment("xyz{"));
    }

    @Test
    void testClosingBraceInTextSegment() {
        testTemplate("xyz}", new TextSegment("xyz}"));
    }

    @Test
    void testMultipleVariables() {
        testTemplate("{abc}{xyz}", new ExpressionSegment(0, "abc"), new ExpressionSegment(1, "xyz"));
    }

    static Stream<Arguments> invalidTemplateCases() {
        return Stream.of(
                arguments("{abc}{xyz", "unclosed expression in template [{abc}{xyz]"),
                arguments("{abc{xyz}}", "encountered unescaped nested { character in template [{abc{xyz}}]"),
                arguments("{abc\\xyz}", "invalid escape sequence in template [{abc\\xyz}] - escaping char [x]"));
    }

    @ParameterizedTest
    @MethodSource("invalidTemplateCases")
    void givenInvalidTemplate_whenParse_thenThrowsException(String templateString, String expectedMessage) {
        // When
        var templateException = assertThrows(TemplateException.class, () -> parser.parse(templateString));

        // Then
        assertThat(templateException.getMessage()).isEqualTo(expectedMessage);
    }

    @Test
    void testEmpty() {
        testTemplate("");
    }

    private void testTemplate(String templateStr, CarmlTemplate.Segment... expectedSegments) {
        Template template = parser.parse(templateStr);
        Template expected = CarmlTemplate.of(Arrays.asList(expectedSegments));
        assertThat(expected).isEqualTo(template);
    }
}
