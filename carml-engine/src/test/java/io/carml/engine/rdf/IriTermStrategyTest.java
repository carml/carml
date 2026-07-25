package io.carml.engine.rdf;

import static io.carml.engine.rdf.IriTermStrategy.ABSOLUTE;
import static io.carml.engine.rdf.IriTermStrategy.BASE_PREFIXED;
import static io.carml.engine.rdf.IriTermStrategy.VALIDATE;
import static org.assertj.core.api.Assertions.assertThat;
import static org.eclipse.rdf4j.model.util.Values.iri;

import io.carml.model.TermMap;
import io.carml.model.TermType;
import io.carml.model.impl.CarmlGraphMap;
import io.carml.model.impl.CarmlObjectMap;
import io.carml.model.impl.CarmlPredicateMap;
import io.carml.model.impl.CarmlSubjectMap;
import io.carml.model.impl.template.CompiledTemplate;
import io.carml.model.impl.template.TemplateParser;
import io.carml.util.RdfValues;
import java.util.List;
import java.util.Set;
import java.util.stream.Stream;
import org.eclipse.rdf4j.model.IRI;
import org.eclipse.rdf4j.model.impl.SimpleValueFactory;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * The decision table of the templated-IRI classification, and the traps that keep it honest.
 *
 * <p>Every case that expects {@link IriTermStrategy#VALIDATE} is a template the classifier must
 * <em>not</em> claim: the cases annotated below with the probe that rejects them are the ones where
 * that probe is the only thing standing between the fast path and a wrong IRI.
 */
class IriTermStrategyTest {

    private static final IRI BASE_IRI = iri("http://example.org/");

    private static TermMap subjectMap(String template) {
        return CarmlSubjectMap.builder()
                .template(TemplateParser.getInstance().parse(template))
                .build();
    }

    static Stream<Arguments> decisionTable() {
        return Stream.of(
                // Everything the encoder can produce is legal in a path segment.
                Arguments.of("http://ex.org/{id}", ABSOLUTE),
                Arguments.of("http://ex.org/{type}/{id}", ABSOLUTE),
                Arguments.of("http://ex.org/x?q={q}#{f}", ABSOLUTE),
                // …and in userinfo, which is not the host and is safe.
                Arguments.of("http://{user}@ex.org/x", ABSOLUTE),
                // …and in an opaque path, which has no authority to land in.
                Arguments.of("urn:example:{id}", ABSOLUTE),
                // No expressions at all: still a question about the one string it renders.
                Arguments.of("http://ex.org/fixed", ABSOLUTE),
                Arguments.of("fixed/path", BASE_PREFIXED),
                // Relative: never absolute on its own, always valid behind the base IRI.
                Arguments.of("person/{id}", BASE_PREFIXED),
                Arguments.of("{id}", BASE_PREFIXED),
                Arguments.of("{type}/{id}", BASE_PREFIXED),
                // The encoder only ever touches substituted values, so a space in the template's own
                // text is invalid on every row, base IRI or not.
                Arguments.of("http://ex.org/a b/{id}", VALIDATE),
                Arguments.of("http://ex.org/a|b/{id}", VALIDATE),
                // Substituting into a scheme, a port, an IPv4 host or an IPv6 IP-literal.
                Arguments.of("{scheme}://x", VALIDATE),
                Arguments.of("http://ex.org:{port}/x", VALIDATE),
                Arguments.of("htt{x}p://ex.org", VALIDATE),
                Arguments.of("http://192.168.0.{x}/x", VALIDATE),
                // Rejected only by the "%41" probe: an IP-literal admits ~ and letters but no
                // pct-encoded triplet, and the encoder emits triplets for anything it encodes.
                Arguments.of("http://[::{x}]/x", VALIDATE),
                // Rejected because the value lands in the host, where a character-class argument
                // does not hold: every probe passes here, yet a host of 1.2.3.4 renders
                // http://1.2.3.4.ex.org/x, which is an IPv4 address with a label glued to it.
                Arguments.of("http://{host}.ex.org/x", VALIDATE),
                Arguments.of("http://{host}/x", VALIDATE),
                Arguments.of("http://{host}.0", VALIDATE),
                // Rejected only with an empty value: the //:: then becomes an authority, which is
                // invalid; with any non-empty value it stays in the path, which is valid.
                Arguments.of("a:{x}//::", VALIDATE),
                // An empty value moves the authority boundary, so a value can land in the host that
                // no uniform probe ever reaches: with both fields present these render a path, but
                // with the first empty the // follows the scheme colon directly and the second field
                // becomes the host — where 1.2.3.4x is invalid. Probing every expression alike
                // classified both as ABSOLUTE and silently emitted http://1.2.3.4x where the
                // validating chain emitted http://example.org/http://1.2.3.4x.
                Arguments.of("http:{a}//{b}", VALIDATE),
                Arguments.of("http:/{a}/{b}", VALIDATE),
                // The same shape one level down: only the empty-first-field pattern is invalid.
                Arguments.of("http://ex.org/{a}//{b}", ABSOLUTE),
                // A partial pct-triplet in the template's own text.
                Arguments.of("http://ex.org/%4{id}", VALIDATE),
                Arguments.of("%{id}", VALIDATE),
                // The same, but where the text on both sides can complete the triplet: only a probe
                // carrying a character that is not a hex digit rejects these.
                Arguments.of("http://ex.org/%{id}80", VALIDATE),
                Arguments.of("%{id}80", VALIDATE));
    }

    @ParameterizedTest(name = "[{index}] {0} -> {1}")
    @MethodSource("decisionTable")
    void classify_givenTemplate_returnsExpectedStrategy(String template, IriTermStrategy expected) {
        assertThat(IriTermStrategy.classify(subjectMap(template), BASE_IRI, Set.of()))
                .isEqualTo(expected);
    }

    /**
     * Values drawn from the whole output alphabet of the IRI-safe encoder — {@code iunreserved}
     * plus well-formed pct-encoded triplets — rather than the handful the classifier probes with.
     * Every value here is one a row could actually produce.
     */
    private static Stream<String> encoderAlphabetValues() {
        var singles = "abzABZ019-._~".chars().mapToObj(Character::toString);
        var triplets = Stream.of("%00", "%09", "%20", "%2F", "%3A", "%3F", "%41", "%5B", "%7E", "%C3", "%ff", "%FF");
        var ucschar = Stream.of(0x00A0, 0x00E9, 0x4E2D, 0xD7FF, 0xF900, 0xFDCF, 0xFDF0, 0xFFEF)
                .map(Character::toString);
        var astral = Stream.of(0x10000, 0x1F600, 0x1FFFD, 0xE1000, 0xEFFFD).map(Character::toString);
        var combinations =
                Stream.of("", "a%20b", "~%3A~", "0.0", "1.2.3.4", "%FF%FF", "a-._~%41", "é%2F中", "aaaaaaaaaaaaaaaa");

        return Stream.of(singles, triplets, ucschar, astral, combinations).flatMap(values -> values);
    }

    /**
     * The claim itself, checked against far more values than the probe set contains: whenever the
     * classifier claims a template, every value the encoder can produce must render an IRI that the
     * validation it skipped would have accepted. This guards the probe set as a whole — a probe set
     * too weak for any of these values fails here whichever probe went missing.
     *
     * <p>Each value is applied under every combination of its expressions being present or empty,
     * not to all of them alike. A uniform sweep cannot see the case this exists to catch: an empty
     * field moves a component boundary, so {@code http:{a}//{b}} renders a path whenever both fields
     * are probed with the same value and an authority only when the first is empty.
     */
    @ParameterizedTest(name = "[{index}] {0} -> {1}")
    @MethodSource("decisionTable")
    void classify_whenTemplateIsClaimed_thenEveryEncoderValueRendersAValidIri(
            String template, IriTermStrategy expected) {
        if (expected == VALIDATE) {
            return;
        }

        var compiled = CompiledTemplate.of(TemplateParser.getInstance().parse(template));
        var expressionCount = compiled.getExpressions().size();

        encoderAlphabetValues().forEach(value -> {
            for (var presencePattern = 0; presencePattern < 1 << expressionCount; presencePattern++) {
                var present = presencePattern;
                var values = List.of(value);
                var empty = List.of("");
                var rendered = compiled.evaluate((index, expression) -> (present & 1 << index) != 0 ? values : empty)
                        .get(0);
                var iri = expected == ABSOLUTE ? rendered : BASE_IRI.stringValue() + rendered;

                assertThat(RdfValues.isValidIri(iri))
                        .as(
                                "%s classified %s must render a valid iri for value [%s] with presence pattern %s,"
                                        + " but rendered [%s]",
                                template, expected, value, Integer.toBinaryString(present), iri)
                        .isTrue();
            }
        });
    }

    @Test
    void classify_givenMoreExpressionsThanCanBeProven_returnsValidate() {
        // The proof enumerates every combination of its expressions being empty or present, so the
        // number of them is capped; a template past the cap is left to full validation.
        var withinCap = "http://ex.org/{a}{b}{c}{d}{e}{f}{g}{h}";
        var pastCap = withinCap + "{i}";

        assertThat(IriTermStrategy.classify(subjectMap(withinCap), BASE_IRI, Set.of()))
                .isEqualTo(ABSOLUTE);
        assertThat(IriTermStrategy.classify(subjectMap(pastCap), BASE_IRI, Set.of()))
                .isEqualTo(VALIDATE);
    }

    @Test
    void classify_givenIriSafeField_returnsValidate() {
        // The field bypasses the encoder, so its raw value lands in the rendered form and nothing
        // the probes prove about the skeleton carries over to it.
        var termMap = subjectMap("http://ex.org/{city}");

        assertThat(IriTermStrategy.classify(termMap, BASE_IRI, Set.of())).isEqualTo(ABSOLUTE);
        assertThat(IriTermStrategy.classify(termMap, BASE_IRI, Set.of("city"))).isEqualTo(VALIDATE);
    }

    @Test
    void classify_givenOneOfSeveralFieldsIriSafe_returnsValidate() {
        var termMap = subjectMap("http://ex.org/{type}/{city}");

        assertThat(IriTermStrategy.classify(termMap, BASE_IRI, Set.of("city"))).isEqualTo(VALIDATE);
        assertThat(IriTermStrategy.classify(termMap, BASE_IRI, Set.of("unrelated")))
                .isEqualTo(ABSOLUTE);
    }

    @Test
    void classify_givenUnsafeIriTermType_returnsValidate() {
        // rml:UnsafeIRI values are not percent-encoded at all, and are handled by their own path.
        var termMap = CarmlSubjectMap.builder()
                .template(TemplateParser.getInstance().parse("http://ex.org/{id}"))
                .termType(TermType.UNSAFE_IRI)
                .build();

        assertThat(IriTermStrategy.classify(termMap, BASE_IRI, Set.of())).isEqualTo(VALIDATE);
    }

    @Test
    void classify_givenNonIriTermTypes_returnsValidate() {
        var blankNode = CarmlSubjectMap.builder()
                .template(TemplateParser.getInstance().parse("http://ex.org/{id}"))
                .termType(TermType.BLANK_NODE)
                .build();
        var literal = CarmlObjectMap.builder()
                .template(TemplateParser.getInstance().parse("http://ex.org/{id}"))
                .termType(TermType.LITERAL)
                .build();

        assertThat(IriTermStrategy.classify(blankNode, BASE_IRI, Set.of())).isEqualTo(VALIDATE);
        assertThat(IriTermStrategy.classify(literal, BASE_IRI, Set.of())).isEqualTo(VALIDATE);
    }

    @Test
    void classify_givenUriTermType_isClassifiedLikeIri() {
        // The URI encoder's alphabet is a subset of the IRI-safe encoder's, so the same proof holds.
        var absolute = CarmlSubjectMap.builder()
                .template(TemplateParser.getInstance().parse("http://ex.org/{id}"))
                .termType(TermType.URI)
                .build();
        var relative = CarmlSubjectMap.builder()
                .template(TemplateParser.getInstance().parse("person/{id}"))
                .termType(TermType.URI)
                .build();

        assertThat(IriTermStrategy.classify(absolute, BASE_IRI, Set.of())).isEqualTo(ABSOLUTE);
        assertThat(IriTermStrategy.classify(relative, BASE_IRI, Set.of())).isEqualTo(BASE_PREFIXED);
    }

    @Test
    void classify_givenNonSubjectTermMaps_classifiesTheSameWay() {
        var template = TemplateParser.getInstance().parse("http://ex.org/{id}");

        assertThat(IriTermStrategy.classify(
                        CarmlPredicateMap.builder().template(template).build(), BASE_IRI, Set.of()))
                .isEqualTo(ABSOLUTE);
        assertThat(IriTermStrategy.classify(
                        CarmlGraphMap.builder().template(template).build(), BASE_IRI, Set.of()))
                .isEqualTo(ABSOLUTE);
        assertThat(IriTermStrategy.classify(
                        CarmlObjectMap.builder()
                                .template(template)
                                .termType(TermType.IRI)
                                .build(),
                        BASE_IRI,
                        Set.of()))
                .isEqualTo(ABSOLUTE);
    }

    @Test
    void classify_givenNonTemplateTermMap_returnsValidate() {
        // Reference and constant term maps are left on the validating path by design.
        assertThat(IriTermStrategy.classify(
                        CarmlSubjectMap.builder().reference("id").build(), BASE_IRI, Set.of()))
                .isEqualTo(VALIDATE);
        assertThat(IriTermStrategy.classify(
                        CarmlPredicateMap.builder()
                                .constant(iri("http://ex.org/p"))
                                .build(),
                        BASE_IRI,
                        Set.of()))
                .isEqualTo(VALIDATE);
    }

    static Stream<Arguments> baseIriShapes() {
        return Stream.of(
                Arguments.of("http://example.org/", BASE_PREFIXED),
                // No trailing delimiter: the base runs straight into the rendered form. Odd, but the
                // validating chain concatenates exactly the same way, so the two must agree.
                Arguments.of("http://example.org", BASE_PREFIXED),
                Arguments.of("http://example.org/base/path/", BASE_PREFIXED),
                Arguments.of("http://example.org/x?q=1", BASE_PREFIXED),
                Arguments.of("http://example.org/x#frag", BASE_PREFIXED),
                Arguments.of("urn:example:", BASE_PREFIXED),
                // A base ending mid-authority is still claimable here, because the template's own
                // leading text supplies the whole host: person/{id} behind http:// always renders
                // host "person" and puts the value in the path.
                Arguments.of("http://", BASE_PREFIXED));
    }

    /**
     * The classification is parametrized on the base IRI, so its shape has to be part of the table
     * rather than assumed: every case here must agree with what prefixing would have produced on the
     * validating path.
     */
    @ParameterizedTest(name = "[{index}] base {0} -> {1}")
    @MethodSource("baseIriShapes")
    void classify_givenRelativeTemplate_respectsTheShapeOfTheBaseIri(String base, IriTermStrategy expected) {
        var baseIri = SimpleValueFactory.getInstance().createIRI(base);

        assertThat(IriTermStrategy.classify(subjectMap("person/{id}"), baseIri, Set.of()))
                .isEqualTo(expected);

        if (expected == BASE_PREFIXED) {
            assertThat(RdfValues.isValidIri(base + "person/1")).isTrue();
        }
    }

    @Test
    void classify_whenTheBaseIriLetsTheValueReachTheHost_returnsValidate() {
        // The counterpart of the case above: with no leading text of its own, the template's value
        // becomes the host, where a character-class argument does not hold.
        var authorityBase = SimpleValueFactory.getInstance().createIRI("http://");

        assertThat(IriTermStrategy.classify(subjectMap("{id}"), authorityBase, Set.of()))
                .isEqualTo(VALIDATE);
        assertThat(IriTermStrategy.classify(subjectMap("{id}"), BASE_IRI, Set.of()))
                .isEqualTo(BASE_PREFIXED);
    }

    @Test
    void classify_givenBaseIriThatCannotAbsolutize_returnsValidate() {
        // A relative template is only base-prefixed if prefixing actually produces a valid IRI.
        // SimpleValueFactory only checks for a colon, so a base IRI can carry an invalid character.
        var brokenBase = SimpleValueFactory.getInstance().createIRI("ht tp://example.org/");

        assertThat(IriTermStrategy.classify(subjectMap("person/{id}"), BASE_IRI, Set.of()))
                .isEqualTo(BASE_PREFIXED);
        assertThat(IriTermStrategy.classify(subjectMap("person/{id}"), brokenBase, Set.of()))
                .isEqualTo(VALIDATE);
    }
}
