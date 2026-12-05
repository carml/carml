package io.carml.engine.rdf;

import io.carml.model.Template.ReferenceExpression;
import io.carml.model.TermMap;
import io.carml.model.TermType;
import io.carml.model.impl.template.CompiledTemplate;
import io.carml.util.RdfValues;
import java.util.List;
import java.util.Set;
import org.eclipse.rdf4j.model.IRI;

/**
 * How a templated IRI term map turns a row's rendered lexical form into an IRI.
 *
 * <p>Validating a lexical form means parsing it, which costs roughly two orders of magnitude more
 * than constructing the IRI it validates. For most templates the outcome of that parse is fixed by
 * the template rather than by the row: an IRI-typed template substitutes only values the IRI-safe
 * encoder has already restricted to {@code iunreserved}, {@code '%'} and hex digits, so no row value
 * can change which IRI production the rendered form matches. {@link #classify} looks for that proof
 * once, when the term generator is built; where it holds, the per-row parse is skipped.
 *
 * <p>Reference-valued IRI term maps are deliberately not classified. Their values reach the lexical
 * form unencoded, so validation there is a real data check rather than a foregone conclusion, and
 * they are not what dominates mapping throughput.
 */
enum IriTermStrategy {

    /**
     * No proof was found. Every row's lexical form is validated, falling back to the base IRI when
     * it is not an absolute IRI on its own.
     */
    VALIDATE,

    /** The rendered lexical form is a valid absolute IRI for every row. */
    ABSOLUTE,

    /**
     * The rendered lexical form is never a valid absolute IRI on its own, and the base IRI followed
     * by it is a valid absolute IRI for every row.
     */
    BASE_PREFIXED;

    /**
     * Stand-in values substituted for a template's expression segments when probing it. Each is a
     * non-empty value the IRI-safe encoder can produce, picked for the IRI production it is able to
     * break:
     *
     * <ul>
     *   <li>{@code "a"} and {@code "0"} — an ordinary alphabetic and an ordinary numeric value; a
     *       digit is what rejects a skeleton substituting into the first character of a scheme;
     *   <li>{@code "~"} — {@code iunreserved}, but not permitted in a scheme, a port or an IPv4
     *       host, so it rejects skeletons that substitute into one of those;
     *   <li>{@code "%41"} — a pct-encoded triplet, not permitted inside an IPv6 IP-literal, so it
     *       rejects skeletons that substitute into one; it also rejects skeletons whose own text
     *       leaves a partial triplet around the substitution point;
     *   <li>{@code "é"} and {@code "中文"} — BMP {@code ucschar}, which the encoder
     *       passes through unencoded;
     *   <li>a final probe mixing the classes, so a skeleton that only breaks on a combination is
     *       rejected too.
     * </ul>
     *
     * <p>The empty value is deliberately absent: an empty field is not a value class but a change of
     * shape, and it is covered by enumerating presence patterns instead — see
     * {@link #rendersValidIri}.
     */
    private static final List<String> PROBES = List.of("a", "0", "~", "%41", "é", "中文", "a0-._~é%41");

    /**
     * A value substituted to find out which IRI component a template's expressions land in. Plain
     * ASCII letters, so it cannot itself change how the rendered form parses.
     */
    private static final String HOST_PROBE_MARKER = "carmlhostprobemarker";

    /**
     * The most expression segments a template may have and still be proven. Proving one enumerates
     * every combination of its expressions being empty or present, so the work doubles with each
     * segment. Templates wider than this keep full validation, which is always correct; real ones
     * are far narrower.
     */
    private static final int MAX_PROVABLE_EXPRESSIONS = 8;

    /**
     * Determines how IRI terms for the given templated term map can be constructed.
     *
     * <p>The result is {@link #VALIDATE} unless all the following hold:
     *
     * <ol>
     *   <li>the term type is {@link TermType#IRI} or {@link TermType#URI}, so every substituted
     *       value passes through the IRI-safe encoder and its restricted output alphabet;
     *   <li>no expression names a field the source declared already IRI-safe — such a field
     *       bypasses the encoder, so its raw value reaches the rendered form untouched and nothing
     *       below proves anything about it;
     *   <li>the template renders a valid absolute IRI — after the base IRI, for
     *       {@link #BASE_PREFIXED} — for every probe and every presence pattern, and never puts a
     *       substituted value in the host; see {@link #rendersValidIri};
     *   <li>it has no more than {@link #MAX_PROVABLE_EXPRESSIONS} expression segments.
     * </ol>
     *
     * <p>A template with no expression segments at all renders one fixed string and is classified
     * on that string, which is the same question asked of a template that has them.
     *
     * @param termMap the term map, whose template must not be {@code null}
     * @param baseIri the base IRI a lexical form falls back to when it is not absolute
     * @param iriSafeFieldNames the fields the source declared already IRI-safe
     */
    static IriTermStrategy classify(TermMap termMap, IRI baseIri, Set<String> iriSafeFieldNames) {
        var termType = termMap.getTermType();
        if (termType != TermType.IRI && termType != TermType.URI) {
            return VALIDATE;
        }

        var template = termMap.getTemplate();
        if (template == null) {
            return VALIDATE;
        }

        var compiledTemplate = CompiledTemplate.of(template);
        var expressions = compiledTemplate.getExpressions();
        if (expressions.size() > MAX_PROVABLE_EXPRESSIONS) {
            return VALIDATE;
        }

        if (expressions.stream().map(ReferenceExpression::getValue).anyMatch(iriSafeFieldNames::contains)) {
            return VALIDATE;
        }

        if (rendersValidIri(compiledTemplate, expressions.size(), "")) {
            return ABSOLUTE;
        }

        // Without a colon in the template's own text there is no colon in any rendered form, since
        // the encoder never emits one. Validation then always short-circuits on its colon check and
        // the base IRI is always prepended, which is what makes the base-prefixed path equivalent
        // to it rather than merely similar. Rendering every expression empty leaves exactly that
        // text, so it answers the question without reaching into how a template is built.
        if (render(compiledTemplate, 0, "").indexOf(':') >= 0) {
            return VALIDATE;
        }

        return rendersValidIri(compiledTemplate, expressions.size(), baseIri.stringValue()) ? BASE_PREFIXED : VALIDATE;
    }

    /**
     * Whether the template, rendered after the given prefix, is a valid absolute IRI for every row —
     * and never lets a row value reach the host.
     *
     * <p>Row values are percent-encoded before they are substituted, so they carry no character that
     * delimits an IRI component and cannot move a value out of the component the template put it in.
     * What a row can still do is make a field <em>vanish</em>: a field that is present but empty
     * renders as nothing, bringing two pieces of the template's own text together and moving a
     * component boundary with them. {@code http:{a}//{b}} renders a path while both fields have
     * values, and an authority — with {@code {b}} as its host — as soon as {@code {a}} is empty.
     * Emptiness is therefore the one dimension along which a row can change which IRI production the
     * rendered form matches, so every combination of present and empty expressions is enumerated
     * here rather than probing them all alike.
     *
     * <p>The host is excluded outright because host parsing is not decided by character classes at
     * all: a host is read as an IPv4 address as soon as it opens with four dot-separated octets, and
     * a trailing label then makes the whole IRI invalid, so {@code http://{host}.ex.org/x} survives
     * every probe and still breaks on the perfectly ordinary value {@code 1.2.3.4}. Which component
     * a value lands in is established by rendering with a marker and asking the parser where the
     * marker ended up.
     */
    private static boolean rendersValidIri(CompiledTemplate compiledTemplate, int expressionCount, String prefix) {
        for (var presencePattern = 0; presencePattern < 1 << expressionCount; presencePattern++) {
            if (RdfValues.occursInHost(
                    prefix + render(compiledTemplate, presencePattern, HOST_PROBE_MARKER), HOST_PROBE_MARKER)) {
                return false;
            }

            for (var probe : PROBES) {
                if (!RdfValues.isValidIri(prefix + render(compiledTemplate, presencePattern, probe))) {
                    return false;
                }
            }
        }

        return true;
    }

    /**
     * Renders the template with the probe substituted for the expression segments the presence
     * pattern marks present, and the empty value for the rest.
     */
    private static String render(CompiledTemplate compiledTemplate, int presencePattern, String probe) {
        var probeValues = List.of(probe);
        var emptyValues = List.of("");
        // Every segment resolves to a single value, so exactly one form comes back.
        return compiledTemplate
                .evaluate((expressionIndex, expression) ->
                        (presencePattern & 1 << expressionIndex) != 0 ? probeValues : emptyValues)
                .getFirst();
    }
}
