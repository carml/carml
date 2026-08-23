package io.carml.util;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Arrays;
import java.util.List;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

class RdfValuesTest {

    @Nested
    class LanguageTagValidity {

        @ParameterizedTest
        @ValueSource(strings = {"en", "es", "eng", "en-US", "nl-BE", "zh-Hans-CN", "i-klingon", "x-private"})
        void isValidLanguageTag_acceptsWellFormedTags(String languageTag) {
            assertThat(RdfValues.isValidLanguageTag(languageTag)).isTrue();
        }

        @ParameterizedTest
        @ValueSource(
                strings = {
                    // The injection shape: closes the literal, ends the statement, opens another.
                    "en\" . <http://evil> <http://evil> <http://evil",
                    "en .\n<http://evil> <http://evil> <http://evil>",
                    "en US",
                    "en\tx",
                    "en>",
                    "en_US",
                    "en-",
                    "..",
                    "@@",
                    "1",
                    // One-letter primary subtag: legal per LANGTAG, not per BCP 47. RMLTC0015b
                    // requires the error, which is why the stricter rule is the right one.
                    "a-english",
                    "a-spanish"
                })
        void isValidLanguageTag_rejectsIllFormedTags(String languageTag) {
            assertThat(RdfValues.isValidLanguageTag(languageTag)).isFalse();
        }
    }

    @Nested
    class IriSerializationSafety {

        @ParameterizedTest
        @ValueSource(
                strings = {
                    // Ungrammatical but unambiguous, and rml:UnsafeIRI exists to emit exactly these.
                    "http://example.com/Person/Emily Smith",
                    "http://ex.org/a{b}",
                    "http://ex.org/a|b",
                    "http://ex.org/a^b",
                    "http://ex.org/a`b",
                    "http://ex.org/Zoë Krüger",
                    "http://ex.org/😀",
                    "http://ex.org/ok"
                })
        void isIriSerializationSafe_acceptsWhatCannotChangeTheTerm(String iri) {
            assertThat(RdfValues.isIriSerializationSafe(iri)).isTrue();
        }

        @ParameterizedTest
        @ValueSource(
                strings = {
                    "http://ex.org/a>b",
                    "http://ex.org/a<b",
                    "http://ex.org/a\"b",
                    "http://ex.org/a\\b",
                    "http://ex.org/a\nb",
                    "http://ex.org/a\rb",
                    "http://ex.org/a\tb",
                })
        // NUL and DEL left out: a literal control character in source is one an editor can eat. The
        // sweep below covers them, and every other code point.
        void isIriSerializationSafe_rejectsWhatEndsOrRewritesTheTerm(String iri) {
            assertThat(RdfValues.isIriSerializationSafe(iri)).isFalse();
        }

        @Test
        void isIriSerializationSafe_overTheWholeCodePointSpace_rejectsExactlyTheTermBreakingSet() {
            for (var codePoint = 0; codePoint <= Character.MAX_CODE_POINT; codePoint++) {
                if (Character.isSurrogate((char) codePoint)) {
                    // Lone surrogates are rejected earlier, where IRIs are built.
                    continue;
                }
                var expected = !(codePoint < 0x20
                        || codePoint == 0x7F
                        || codePoint == '<'
                        || codePoint == '>'
                        || codePoint == '"'
                        || codePoint == '\\');

                assertThat(RdfValues.isIriSerializationSafe(new String(Character.toChars(codePoint))))
                        .as("U+%04X", codePoint)
                        .isEqualTo(expected);
            }
        }

        @Test
        void isIriSerializationSafe_readsAstralCharactersAsOneCodePointNotTwo() {
            // Pins the claim the char-wise loop rests on: no surrogate half hits the rejected set.
            for (var codePoint = Character.MIN_SUPPLEMENTARY_CODE_POINT;
                    codePoint <= Character.MAX_CODE_POINT;
                    codePoint++) {
                assertThat(RdfValues.isIriSerializationSafe(new String(Character.toChars(codePoint))))
                        .as("U+%04X", codePoint)
                        .isTrue();
            }
        }
    }

    @ParameterizedTest
    @CsvSource({
        "http://foo.bar, true",
        "https://foo.bar, true",
        "urn:isbn:foo-bar, true",
        "http//foo.bar, false",
        "http://foo.\\u200E.bar, false"
    })
    void givenIriString_whenIsValidIriCalled_thenValidateCorrectly(String iriString, boolean expected) {
        // Given
        // When
        boolean isValid = RdfValues.isValidIri(iriString);

        // Then
        assertThat(isValid).isEqualTo(expected);
    }

    /**
     * Code points are given numerically throughout, so that what a case pins is the code point
     * itself rather than however an editor happens to render it.
     */
    @Nested
    class ContainsOnlyIriCharactersTests {

        @ParameterizedTest
        @ValueSource(
                strings = {
                    "", // vacuously true
                    "abcdefghijklmnopqrstuvwxyz",
                    "ABCDEFGHIJKLMNOPQRSTUVWXYZ",
                    "0123456789",
                    "-._~", // the iunreserved punctuation
                    "%41%C3%AB", // pct-encoded triplets
                    "!$&'()*+,;=", // sub-delims
                    ":/?#[]@", // gen-delims
                    "http://example.org/path?q=1&r=2#frag"
                })
        void containsOnlyIriCharacters_givenAsciiIriCharacters_returnsTrue(String value) {
            assertThat(RdfValues.containsOnlyIriCharacters(value)).isTrue();
        }

        @ParameterizedTest
        @ValueSource(
                ints = {
                    0x00A0, // first of the %xA0-D7FF ucschar range
                    0x00E9, // e with acute
                    0x4E2D, // CJK
                    0xD7FF, // last of %xA0-D7FF
                    0xF900, // first of %xF900-FDCF
                    0xFDCF, // last of it
                    0xFDF0, // first of %xFDF0-FFEF
                    0xFFEF, // last of it
                    0x10000, // first of %x10000-1FFFD
                    0x1F600, // emoji
                    0x1FFFD, // last of it
                    0x20000,
                    0x2FFFD,
                    0xD0000,
                    0xDFFFD,
                    0xE1000, // first of %xE1000-EFFFD
                    0xEFFFD // last of it
                })
        void containsOnlyIriCharacters_givenUcschar_returnsTrue(int codePoint) {
            assertThat(RdfValues.containsOnlyIriCharacters(Character.toString(codePoint)))
                    .as("U+%04X is ucschar", codePoint)
                    .isTrue();
        }

        @ParameterizedTest
        @ValueSource(
                ints = {
                    0x0000, // NUL
                    0x001F, // control
                    0x0020, // space
                    0x0022, // "
                    0x003C, // <
                    0x003E, // >
                    0x005C, // backslash
                    0x005E, // ^
                    0x0060, // backtick
                    0x007B, // {
                    0x007C, // |
                    0x007D, // }
                    0x007F, // DEL
                    0x0080, // C1 control, below the first ucschar range
                    0x009F, // last C1 control
                    0xD800, // lone high surrogate
                    0xDFFF, // lone low surrogate
                    0xE000, // first private use character
                    0xF8FF, // last private use character
                    0xFDD0, // first non-character, between the ucschar ranges
                    0xFDEF, // last of them
                    0xFFF0, // above the %xFDF0-FFEF range
                    0xFFFF,
                    0x1FFFE, // above %x10000-1FFFD
                    0x1FFFF,
                    0x2FFFE,
                    0xDFFFE,
                    0xE0000, // below %xE1000
                    0xE0FFF,
                    0xEFFFE, // above %xEFFFD
                    0xF0000, // plane 15 private use
                    0x10FFFF // plane 16 private use
                })
        void containsOnlyIriCharacters_givenNonIriCharacter_returnsFalse(int codePoint) {
            assertThat(RdfValues.containsOnlyIriCharacters(Character.toString(codePoint)))
                    .as("U+%04X is not an iri character", codePoint)
                    .isFalse();
        }

        @Test
        void containsOnlyIriCharacters_givenOffendingCharacterAfterValidPrefix_returnsFalse() {
            assertThat(RdfValues.containsOnlyIriCharacters("http://example.org/a b"))
                    .isFalse();
            assertThat(RdfValues.containsOnlyIriCharacters("ok" + Character.toString(0xD800) + "then"))
                    .isFalse();
        }

        @Test
        void containsOnlyIriCharacters_givenSurrogatePair_readsItAsOneCodePoint() {
            // U+1F600 is ucschar, but neither of its surrogate halves is a character in its own
            // right — reading char by char would reject it.
            var grinningFace = Character.toString(0x1F600);

            assertThat(grinningFace).hasSize(2);
            assertThat(RdfValues.containsOnlyIriCharacters(grinningFace)).isTrue();
            assertThat(RdfValues.containsOnlyIriCharacters("a" + grinningFace + "b"))
                    .isTrue();
        }
    }

    /**
     * Pins the plane-arithmetic {@code ucschar} test against the ABNF it implements, over the whole
     * code point space. {@link RdfValues#isUcschar} is the single implementation of that rule in
     * this package — {@code IriSafeMaker} calls it too — so this is what stops either caller drifting
     * from RFC 3987. The ABNF string below is the rule's source of truth; the code is an
     * optimization of it.
     */
    @Nested
    class UcscharRule {

        private static final String UCSCHAR_ABNF = "%xA0-D7FF / %xF900-FDCF / %xFDF0-FFEF "
                + "/ %x10000-1FFFD / %x20000-2FFFD / %x30000-3FFFD "
                + "/ %x40000-4FFFD / %x50000-5FFFD / %x60000-6FFFD "
                + "/ %x70000-7FFFD / %x80000-8FFFD / %x90000-9FFFD "
                + "/ %xA0000-AFFFD / %xB0000-BFFFD / %xC0000-CFFFD "
                + "/ %xD0000-DFFFD / %xE1000-EFFFD";

        private record Range(int from, int to) {

            boolean includes(int codePoint) {
                return codePoint >= from && codePoint <= to;
            }
        }

        private static List<Range> parseAbnfRanges() {
            return Arrays.stream(UCSCHAR_ABNF.split("/"))
                    .map(rangeStringPart -> {
                        var range = rangeStringPart.trim().substring(2).split("-");
                        return new Range(Integer.parseInt(range[0], 16), Integer.parseInt(range[1], 16));
                    })
                    .toList();
        }

        @Test
        void isUcschar_forEveryCodePoint_matchesTheAbnfRanges() {
            var ranges = parseAbnfRanges();

            for (var codePoint = 0; codePoint <= Character.MAX_CODE_POINT; codePoint++) {
                var expected = false;
                for (var range : ranges) {
                    if (range.includes(codePoint)) {
                        expected = true;
                        break;
                    }
                }
                assertThat(RdfValues.isUcschar(codePoint))
                        .as("U+%04X against the ucschar ABNF", codePoint)
                        .isEqualTo(expected);
            }
        }
    }
}
