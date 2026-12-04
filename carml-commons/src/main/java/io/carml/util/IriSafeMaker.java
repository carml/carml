package io.carml.util;

import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.text.Normalizer;
import java.text.Normalizer.Form;
import java.util.function.UnaryOperator;
import lombok.NonNull;

/**
 * Creates IRI-safe values, by percent-encoding any characters in a {@code String} that are NOT one
 * of the following: - {@code alpha} or {@code digit} as per
 * <a href="https://www.rfc-editor.org/rfc/rfc5234">RFC-5234</a>, a dash (-), dot (.), underscore
 * (_) or tilde (~), or {@code ucschar} as per
 * <a href="https://www.rfc-editor.org/rfc/rfc3987#section-2.2">RFC-3987</a>}, as specified by
 * <a href=
 * "https://www.w3.org/TR/r2rml/#from-template">https://www.w3.org/TR/r2rml/#from-template</a>.
 */
public class IriSafeMaker implements UnaryOperator<String> {

    /**
     * Size of the precomputed {@code iunreserved} lookup table. The table is filled by evaluating
     * the full rule for every code point below it, so <em>growing</em> it is free and no part of the
     * rule is assumed to fall inside this bound.
     *
     * <p><strong>Shrinking it is not free.</strong> {@link #isIunreserved} answers everything at or
     * above this bound from {@code ucschar} alone, which is only correct while the bound stays above
     * every non-{@code ucschar} alternative of the rule — the highest is {@code '~'} ({@code 0x7E}).
     * Lowering it below that would silently percent-encode ordinary letters, digits or the four
     * literal characters. The equivalence sweep in {@code IriSafeMakerTest} fails immediately if
     * that happens, so the constraint is enforced rather than merely stated.
     */
    private static final int TABLE_SIZE = 0x80;

    /**
     * {@code iunreserved} membership for every code point below {@link #TABLE_SIZE}, derived from
     * {@link #isIunreservedByRule}.
     */
    private static final boolean[] IUNRESERVED_TABLE = iunreservedTable();

    private static final char[] HEX_DIGITS_UPPER = "0123456789ABCDEF".toCharArray();

    private static final char[] HEX_DIGITS_LOWER = "0123456789abcdef".toCharArray();

    /**
     * Extra {@link StringBuilder} capacity for the encoding path, so that a value with a handful of
     * encoded characters does not have to grow its buffer.
     */
    private static final int PERCENT_ENCODING_SLACK = 8;

    private static final IriSafeMaker DEFAULT = create(Form.NFC, true);

    public static IriSafeMaker getInstance() {
        return DEFAULT;
    }

    /**
     * Creates a {@link UnaryOperator} that percent-encodes values for use in RFC 3986 URIs. Unlike
     * IRI-safe encoding, this also encodes non-ASCII (Unicode) characters as UTF-8 byte sequences.
     */
    public static UnaryOperator<String> createUriSafe(@NonNull Form normalizationForm) {
        return value -> {
            var normalized = Normalizer.normalize(value, normalizationForm);
            return URLEncoder.encode(normalized, StandardCharsets.UTF_8)
                    .replace("+", "%20")
                    .replace("%7E", "~");
        };
    }

    public static IriSafeMaker create(@NonNull Form normalizationForm, boolean upperCaseHex) {
        return new IriSafeMaker(normalizationForm, upperCaseHex);
    }

    private static boolean[] iunreservedTable() {
        var table = new boolean[TABLE_SIZE];
        for (var codePoint = 0; codePoint < TABLE_SIZE; codePoint++) {
            table[codePoint] = isIunreservedByRule(codePoint);
        }
        return table;
    }

    /**
     * The {@code iunreserved} production rule of
     * <a href="https://www.rfc-editor.org/rfc/rfc3987#section-2.2">RFC 3987</a> spelled out:
     * {@code iunreserved = ALPHA / DIGIT / "-" / "." / "_" / "~" / ucschar}. Evaluated once per code
     * point at class-initialization time to fill {@link #IUNRESERVED_TABLE}, never on the hot path.
     */
    private static boolean isIunreservedByRule(int codePoint) {
        return (codePoint >= 'A' && codePoint <= 'Z')
                || (codePoint >= 'a' && codePoint <= 'z')
                || (codePoint >= '0' && codePoint <= '9')
                || codePoint == '-'
                || codePoint == '.'
                || codePoint == '_'
                || codePoint == '~'
                || RdfValues.isUcschar(codePoint);
    }

    /**
     * Returns whether the given code point is in {@code iunreserved}. Below {@link #TABLE_SIZE} the
     * precomputed table answers; at or above it only {@code ucschar} can match, because every other
     * alternative of the rule is itself below {@link #TABLE_SIZE} — a constraint on that constant,
     * documented there.
     */
    private static boolean isIunreserved(int codePoint) {
        return codePoint < TABLE_SIZE ? IUNRESERVED_TABLE[codePoint] : RdfValues.isUcschar(codePoint);
    }

    private final Form normalizationForm;

    private final boolean upperCaseHex;

    private IriSafeMaker(Form normalizationForm, boolean upperCaseHex) {
        this.normalizationForm = normalizationForm;
        this.upperCaseHex = upperCaseHex;
    }

    /**
     * Percent-encodes every code point outside {@code iunreserved}, leaving the rest untouched.
     *
     * <p>The result is therefore drawn entirely from {@code iunreserved} plus {@code '%'} and hex
     * digits, and every {@code '%'} it emits is followed by at least two hex digits. Callers rely on
     * that alphabet to reason about where an encoded value may safely be substituted into an IRI,
     * so any change here has to preserve it. Note that an astral code point is copied as its full
     * char pair ({@link Character#charCount}), never as a single char: appending one as a char would
     * truncate it to its low 16 bits and silently produce a different character.
     *
     * <p>When nothing needs encoding — the common case — the normalized value is returned as-is,
     * without building a copy. For input that is already in the configured normalization form that
     * is the argument itself, so the whole call allocates nothing.
     */
    @Override
    public String apply(String iriString) {
        var normalized = Normalizer.normalize(iriString, normalizationForm);
        var length = normalized.length();

        var firstToEncode = indexOfFirstToEncode(normalized);
        if (firstToEncode < 0) {
            return normalized;
        }

        var result = new StringBuilder(length + PERCENT_ENCODING_SLACK);
        result.append(normalized, 0, firstToEncode);

        var index = firstToEncode;
        while (index < length) {
            var codePoint = normalized.codePointAt(index);
            var charCount = Character.charCount(codePoint);
            if (isIunreserved(codePoint)) {
                result.append(normalized, index, index + charCount);
            } else {
                appendPercentEncoded(result, codePoint);
            }
            index += charCount;
        }
        return result.toString();
    }

    /**
     * Returns the index of the first code point that needs percent-encoding, or {@code -1} if there
     * is none.
     */
    private static int indexOfFirstToEncode(String value) {
        var length = value.length();
        var index = 0;
        while (index < length) {
            var codePoint = value.codePointAt(index);
            if (!isIunreserved(codePoint)) {
                return index;
            }
            index += Character.charCount(codePoint);
        }
        return -1;
    }

    /**
     * Appends {@code '%'} followed by the code point's hexadecimal value, padded to at least two
     * digits. Code points above {@code 0xFF} therefore yield more than two digits, which is what
     * this class has always emitted for them.
     */
    private void appendPercentEncoded(StringBuilder result, int codePoint) {
        var hexDigits = upperCaseHex ? HEX_DIGITS_UPPER : HEX_DIGITS_LOWER;
        var significantDigits = (32 - Integer.numberOfLeadingZeros(codePoint) + 3) / 4;

        result.append('%');
        for (var shift = (Math.max(2, significantDigits) - 1) * 4; shift >= 0; shift -= 4) {
            result.append(hexDigits[(codePoint >>> shift) & 0xF]);
        }
    }
}
