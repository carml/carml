package io.carml.util;

import java.text.Normalizer;
import java.text.Normalizer.Form;
import java.util.Arrays;
import java.util.List;
import java.util.function.Predicate;
import java.util.function.UnaryOperator;
import java.util.stream.IntStream;

/**
 * {@link IriSafeMaker} as it stood before the {@code iunreserved} lookup table: a boxed
 * {@code Predicate<Integer>} over three {@code List<Range>} stream scans per code point,
 * {@code IntStream.flatMap} over the code points, and {@code String.format} for the
 * percent-encoding.
 *
 * <p>Test-only, and kept <strong>verbatim</strong>. Both the equivalence sweep in
 * {@code IriSafeMakerTest} and the allocation benchmark compare against it, so it has to be what
 * actually shipped rather than a paraphrase of it. If it is ever "cleaned up", the sweep stops
 * proving that the current implementation preserves the old behavior and the benchmark stops
 * measuring the change that was made.
 */
public final class ReferenceIriSafeMaker implements UnaryOperator<String> {

    private record Range(int from, int to) {

        boolean includes(int value) {
            return value >= from && value <= to;
        }
    }

    private final Predicate<Integer> inIunreserved;

    private final Form normalizationForm;

    private final boolean upperCaseHex;

    public ReferenceIriSafeMaker(Form normalizationForm, boolean upperCaseHex) {
        var alpha = parseAbnfRangeString("%x41-5A / %x61-7A");
        var digit = parseAbnfRangeString("%x30-39");
        var ucschar = parseAbnfRangeString("%xA0-D7FF / %xF900-FDCF / %xFDF0-FFEF "
                + "/ %x10000-1FFFD / %x20000-2FFFD / %x30000-3FFFD "
                + "/ %x40000-4FFFD / %x50000-5FFFD / %x60000-6FFFD "
                + "/ %x70000-7FFFD / %x80000-8FFFD / %x90000-9FFFD "
                + "/ %xA0000-AFFFD / %xB0000-BFFFD / %xC0000-CFFFD "
                + "/ %xD0000-DFFFD / %xE1000-EFFFD");

        this.inIunreserved = codePoint -> withinRange(codePoint, alpha)
                || withinRange(codePoint, digit)
                || codePoint == '-'
                || codePoint == '.'
                || codePoint == '_'
                || codePoint == '~'
                || withinRange(codePoint, ucschar);
        this.normalizationForm = normalizationForm;
        this.upperCaseHex = upperCaseHex;
    }

    private static List<Range> parseAbnfRangeString(String rangeString) {
        return Arrays.stream(rangeString.split("/"))
                .map(rangeStringPart -> {
                    String[] range = rangeStringPart.trim().substring(2).split("-");
                    return new Range(Integer.parseInt(range[0], 16), Integer.parseInt(range[1], 16));
                })
                .toList();
    }

    private static boolean withinRange(int codePoint, List<Range> ranges) {
        return ranges.stream().anyMatch(range -> range.includes(codePoint));
    }

    @Override
    public String apply(String iriString) {
        var result = new StringBuilder();

        var normalizedIriString = Normalizer.normalize(iriString, normalizationForm);
        normalizedIriString.codePoints().flatMap(this::percentEncode).forEach(result::appendCodePoint);
        return result.toString();
    }

    private IntStream percentEncode(int codePoint) {

        if (inIunreserved.test(codePoint)) {
            return IntStream.of(codePoint);
        }

        var percentEncoded = upperCaseHex ? String.format("%%%02X", codePoint) : String.format("%%%02x", codePoint);

        return percentEncoded.codePoints();
    }
}
