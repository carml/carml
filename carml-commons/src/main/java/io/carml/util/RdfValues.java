package io.carml.util;

import java.net.URISyntaxException;
import lombok.NonNull;
import org.eclipse.rdf4j.common.net.ParsedIRI;
import org.eclipse.rdf4j.model.util.Literals;

public final class RdfValues {

    // Code points below this bound are answered from a lookup table; the rest from the ucschar
    // ranges of RFC 3987 section 2.2.
    private static final int ASCII_BOUND = 128;

    private static final boolean[] ASCII_IRI_CHARACTERS = asciiIriCharacters();

    private static final int DELETE = 0x7F;

    private RdfValues() {}

    /**
     * Returns whether the given language tag is well-formed.
     *
     * <p>Delegates to RDF4J, which writes and parses the tag, rather than transcribing the grammar
     * here where the two could drift. Note this is stricter than the N-Triples {@code LANGTAG}
     * production: BCP 47 rejects a one-letter primary subtag, and RMLTC0015b requires
     * {@code "a-english"} to be an error.
     */
    public static boolean isValidLanguageTag(@NonNull String languageTag) {
        return Literals.isValidLanguageTag(languageTag);
    }

    /**
     * Returns whether the given IRI string can be written between angle brackets and read back as
     * the same term. Rejects {@code < > " \} and control characters.
     *
     * <p>Much weaker than {@link #isValidIri(String)} by design, because it exists for
     * {@code rml:UnsafeIRI}, which RMLTC0027b requires to emit
     * {@code <http://example.com/Person/Emily Smith>} — space and all. So the rule is not the
     * {@code IRIREF} production but "cannot change which statements the output contains": the term
     * delimiters, the {@code UCHAR} escape introducer, and the controls that split a line. Space,
     * {@code {}}, {@code |}, {@code ^} and backtick stay: ungrammatical, but still the same term.
     */
    public static boolean isIriSerializationSafe(@NonNull String iri) {
        // Safe by char where containsOnlyIriCharacters needs code points: nothing rejected here is
        // above U+007F, so no surrogate half can be mistaken for one.
        for (var index = 0; index < iri.length(); index++) {
            if (isIriTermBreaking(iri.charAt(index))) {
                return false;
            }
        }
        return true;
    }

    private static boolean isIriTermBreaking(char character) {
        return character < ' '
                || character == DELETE
                || character == '<'
                || character == '>'
                || character == '"'
                || character == '\\';
    }

    public static boolean isValidIri(@NonNull String str) {
        if (!str.contains(":")) {
            return false;
        }
        try {
            return new ParsedIRI(str).getScheme() != null;
        } catch (URISyntaxException uriException) {
            return false;
        }
    }

    /**
     * Returns whether the given marker occurs in the host component of the given IRI.
     *
     * <p>Callers use this to rule out a substitution point that lands in a host, so an IRI that does
     * not parse counts as containing the marker: not knowing where it landed is not a reason to
     * assume it landed somewhere harmless.
     */
    public static boolean occursInHost(@NonNull String iri, @NonNull String marker) {
        try {
            var host = new ParsedIRI(iri).getHost();
            return host != null && host.contains(marker);
        } catch (URISyntaxException uriException) {
            return true;
        }
    }

    /**
     * Returns whether every code point of the given value is one that may legally occur
     * <em>somewhere</em> in an IRI: {@code iunreserved} (ALPHA / DIGIT / {@code -} / {@code .} /
     * {@code _} / {@code ~} / {@code ucschar} as per
     * <a href="https://www.rfc-editor.org/rfc/rfc3987#section-2.2">RFC 3987 section 2.2</a>), the
     * {@code '%'} of a pct-encoded triplet, the sub-delims {@code !$&'()*+,;=} and the gen-delims
     * {@code :/?#[]@}.
     *
     * <p>This is a character-class test, not a grammar check: it says nothing about whether the
     * characters are arranged into a well-formed IRI, only that none of them makes one impossible.
     * Use {@link #isValidIri(String)} to decide validity.
     *
     * <p>Deliberately a hand-rolled loop rather than {@code value.codePoints().allMatch(...)}: this
     * runs once per generated IRI term, and a stream would allocate on the mapping engine's hottest
     * path. Iterating by code point rather than by char is what makes a lone surrogate — which is
     * not a {@code ucschar} — come out as rejected.
     */
    public static boolean containsOnlyIriCharacters(@NonNull String value) {
        var index = 0;
        while (index < value.length()) {
            var codePoint = value.codePointAt(index);
            if (!isIriCharacter(codePoint)) {
                return false;
            }
            index += Character.charCount(codePoint);
        }
        return true;
    }

    private static boolean isIriCharacter(int codePoint) {
        return codePoint < ASCII_BOUND ? ASCII_IRI_CHARACTERS[codePoint] : isUcschar(codePoint);
    }

    /**
     * Returns whether the given code point is a {@code ucschar} as per
     * <a href="https://www.rfc-editor.org/rfc/rfc3987#section-2.2">RFC 3987 section 2.2</a>.
     *
     * <p>Package-private rather than private because {@link IriSafeMaker} needs the same rule, and
     * one implementation of it in this package is worth more than two. {@code RdfValuesTest} pins it
     * against the ABNF ranges over the whole code point space, so the two callers cannot drift from
     * the RFC or from each other.
     */
    static boolean isUcschar(int codePoint) {
        // ucschar = %xA0-D7FF / %xF900-FDCF / %xFDF0-FFEF / %x10000-1FFFD / %x20000-2FFFD / … /
        // %xD0000-DFFFD / %xE1000-EFFFD
        if (codePoint <= 0xD7FF) {
            return codePoint >= 0xA0; // %x80-9F are C1 controls, below the first ucschar range.
        }
        if (codePoint <= 0xFFFF) {
            return (codePoint >= 0xF900 && codePoint <= 0xFDCF) || (codePoint >= 0xFDF0 && codePoint <= 0xFFEF);
        }
        if (codePoint > 0xEFFFD) {
            return false;
        }
        // Planes 1 through 13 admit offsets %x0000-FFFD; plane 14 starts at %xE1000 instead.
        var plane = codePoint >>> 16;
        var offset = codePoint & 0xFFFF;
        return offset <= 0xFFFD && offset >= (plane == 0xE ? 0x1000 : 0x0000);
    }

    private static boolean[] asciiIriCharacters() {
        var allowed = new boolean[ASCII_BOUND];
        for (var codePoint = 'a'; codePoint <= 'z'; codePoint++) {
            allowed[codePoint] = true;
        }
        for (var codePoint = 'A'; codePoint <= 'Z'; codePoint++) {
            allowed[codePoint] = true;
        }
        for (var codePoint = '0'; codePoint <= '9'; codePoint++) {
            allowed[codePoint] = true;
        }
        // The iunreserved punctuation, the '%' of a pct-encoded triplet, the sub-delims and the
        // gen-delims.
        for (var codePoint : "-._~%!$&'()*+,;=:/?#[]@".toCharArray()) {
            allowed[codePoint] = true;
        }
        return allowed;
    }
}
