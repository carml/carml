package io.carml.logicalview.directserialization;

import io.carml.util.RdfValues;
import java.util.List;

/**
 * Whether a template in an IRI position renders an absolute IRI whatever the rows contain.
 *
 * <p>The proof is needed because the Java path does not stop at the rendered string: a form that is
 * not an absolute IRI on its own is prefixed with the base IRI, and one that is not valid even then
 * aborts the mapping. Concatenation in SQL does neither, so a template only agrees with Java where
 * no row can make its rendered form anything but an absolute IRI.
 *
 * <p>Substituted values are constrained — by a guard, or by the source declaring the field IRI-safe
 * — to characters that delimit no IRI component, so a value cannot move the boundary the template
 * put it on. What a row can still do is leave a field <em>empty</em>, bringing two pieces of the
 * template's own text together; that is why every combination of empty and present is enumerated
 * rather than one representative row. The host is excluded outright because host parsing turns on
 * shape rather than on character classes: {@code http://{h}.ex.org/} survives every probe and still
 * breaks on the ordinary value {@code 1.2.3.4}.
 */
final class AbsoluteIriProof {

    /**
     * Stand-in values, each picked for the IRI production it can break. They are drawn from the whole
     * alphabet a constrained value may use — wider than any single constraint permits, which can only
     * make the proof stricter.
     */
    private static final List<String> PROBES = List.of("a", "0", "~", "-", ".", "%41", "é", "中文", "a0-._~é%41");

    /** Plain ASCII letters, so finding it cannot itself change how the rendered form parses. */
    private static final String HOST_PROBE_MARKER = "carmlhostprobemarker";

    /** Enumerating presence patterns doubles the work per field, and real templates are far narrower. */
    static final int MAX_PROVABLE_FIELDS = 8;

    private AbsoluteIriProof() {}

    static boolean holdsFor(List<TemplatePart> parts) {
        var fieldCount = (int)
                parts.stream().filter(TemplatePart.FieldRef.class::isInstance).count();
        if (fieldCount > MAX_PROVABLE_FIELDS) {
            return false;
        }

        for (var presencePattern = 0; presencePattern < 1 << fieldCount; presencePattern++) {
            if (RdfValues.occursInHost(render(parts, presencePattern, HOST_PROBE_MARKER), HOST_PROBE_MARKER)) {
                return false;
            }
            for (var probe : PROBES) {
                if (!RdfValues.isValidIri(render(parts, presencePattern, probe))) {
                    return false;
                }
            }
        }
        return true;
    }

    private static String render(List<TemplatePart> parts, int presencePattern, String probe) {
        var rendered = new StringBuilder();
        var fieldIndex = 0;
        for (var part : parts) {
            if (part instanceof TemplatePart.Literal literal) {
                rendered.append(literal.text());
            } else if ((presencePattern & 1 << fieldIndex++) != 0) {
                rendered.append(probe);
            }
        }
        return rendered.toString();
    }
}
