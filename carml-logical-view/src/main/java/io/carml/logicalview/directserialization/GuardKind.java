package io.carml.logicalview.directserialization;

import java.util.regex.Pattern;
import lombok.Getter;

/**
 * A check on a field's values that, when every row passes it, makes a recipe produce exactly what
 * the Java pipeline would.
 *
 * <p>Every guard must be <em>strictly conservative</em>: accepting a value has to imply the Java
 * path leaves it alone. Rejecting a value the Java path would also have left alone is allowed and
 * costs only a fallback, so a guard may be as narrow as it likes but never wider than the property
 * it stands for.
 *
 * <p>{@link #getRegex()} is dialect-free on purpose — no back-references, no lookaround — so the
 * same pattern means the same thing to {@code java.util.regex} and to RE2 inside DuckDB. It is
 * anchored, and must be evaluated as a full match on both sides: Java's {@code $} also matches
 * before a trailing line terminator, so {@link java.util.regex.Matcher#find()} would accept
 * {@code "abc\n"} where {@link java.util.regex.Matcher#matches()} and RE2 both reject it.
 */
public enum GuardKind {

    /**
     * The value is drawn from the ASCII subset of {@code iunreserved}, so the IRI-safe encoder
     * returns it unchanged — the characters are already unreserved and ASCII is its own NFC form.
     */
    IRI_SAFE_ASCII("^[A-Za-z0-9._~-]*$"),

    /**
     * The value is already the canonical lexical form of an {@code xsd:integer}: no sign on zero, no
     * leading zeros, no {@code +}, no surrounding whitespace, never empty.
     */
    CANONICAL_XSD_INTEGER("^(0|-?[1-9][0-9]*)$");

    /**
     * -- GETTER --
     * The canonical pattern, for a consumer that renders the guard into its own dialect.
     */
    @Getter
    private final String regex;

    private final Pattern pattern;

    GuardKind(String regex) {
        this.regex = regex;
        this.pattern = Pattern.compile(regex);
    }

    /** Whether the value satisfies this guard, under the full-match semantics the regex assumes. */
    public boolean accepts(String value) {
        return pattern.matcher(value).matches();
    }
}
