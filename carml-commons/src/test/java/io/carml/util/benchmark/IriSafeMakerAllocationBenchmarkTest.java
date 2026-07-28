package io.carml.util.benchmark;

import static org.assertj.core.api.Assertions.assertThat;

import com.sun.management.ThreadMXBean;
import io.carml.util.IriSafeMaker;
import io.carml.util.ReferenceIriSafeMaker;
import java.lang.management.ManagementFactory;
import java.text.Normalizer.Form;
import java.util.List;
import java.util.function.IntFunction;
import java.util.function.Supplier;
import java.util.function.UnaryOperator;
import java.util.stream.IntStream;
import lombok.extern.slf4j.Slf4j;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

/**
 * Allocation benchmark for the {@code iunreserved} lookup table in {@link IriSafeMaker}.
 *
 * <p>The {@code streams} arm is {@link ReferenceIriSafeMaker} — the implementation as it shipped
 * before this change, kept verbatim — and the {@code table} arm is the current one. Both are handed
 * the same pre-built value arrays and both consume every result, so the only difference is how a
 * code point is classified and how the output is assembled. Allocation is measured with
 * {@link ThreadMXBean#getThreadAllocatedBytes(long)}.
 *
 * <p>Four corpora, chosen to cover both of the new arm's paths against both kinds of code point:
 *
 * <ul>
 *   <li><b>ascii-safe</b> — the S1 shape ({@code {id}} values substituted into a subject template):
 *       every code point is {@code iunreserved} and below the table bound, so the new arm answers
 *       from the table and returns without building anything.
 *   <li><b>ascii-encoded</b> — values carrying characters that must be percent-encoded, which adds
 *       {@code String.format} to the old arm's cost and puts the new arm on its building path.
 *   <li><b>unicode-safe</b> — every code point {@code iunreserved}, but the non-ASCII ones are above
 *       the table bound, so each is answered by {@code ucschar} arithmetic instead. Still ends on
 *       the no-copy path.
 *   <li><b>unicode-encoded</b> — the same code points plus a space, so the new arm walks
 *       {@code ucschar} code points on the <em>building</em> path. Without this corpus nothing here
 *       exercises that combination, which is the only place the new arm's non-ASCII handling costs
 *       anything.
 * </ul>
 *
 * <p>Excluded from normal test runs; run with:
 *
 * <pre>{@code
 * mvn test -pl carml-commons -Dcheckstyle.skip=true -Pbenchmark
 * }</pre>
 */
@Slf4j
@Tag("benchmark")
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class IriSafeMakerAllocationBenchmarkTest {

    private static final int VALUES = 500_000;

    private static final int WARM_UP_VALUES = 100_000;

    private static final ThreadMXBean THREAD_MX_BEAN = (ThreadMXBean) ManagementFactory.getThreadMXBean();

    private static final UnaryOperator<String> STREAMS = new ReferenceIriSafeMaker(Form.NFC, true);

    private static final UnaryOperator<String> TABLE = IriSafeMaker.create(Form.NFC, true);

    private record Corpus(String name, String[] values) {}

    private record Measure(long allocatedBytes, long millis, long outputLength) {

        double bytesPerValue() {
            return allocatedBytes / (double) VALUES;
        }
    }

    private final List<Corpus> corpora = List.of(
            // "0".."499999" — what a {id} subject template is handed on the flat benchmark mapping.
            corpus("ascii-safe", value -> Integer.toString(value)),
            // Three encoded characters in a value that is mostly 15 long, so about a fifth of the
            // code points percent-encode.
            corpus("ascii-encoded", value -> "item %d/a b".formatted(value)),
            // Latin-1 and CJK: iunreserved via ucschar, which the ASCII table cannot answer.
            corpus("unicode-safe", value -> "naïve_葉篤正_%d".formatted(value)),
            // The same, with a space: ucschar code points reached on the building path.
            corpus("unicode-encoded", value -> "naïve 葉篤正_%d".formatted(value)));

    private static Corpus corpus(String name, IntFunction<String> shape) {
        return new Corpus(name, IntStream.range(0, VALUES).mapToObj(shape).toArray(String[]::new));
    }

    /** Sums the result lengths so no arm can be optimised into doing nothing. */
    private static long drain(String[] values, UnaryOperator<String> iriSafeMaker, int count) {
        long outputLength = 0;
        for (var index = 0; index < count; index++) {
            outputLength += iriSafeMaker.apply(values[index]).length();
        }
        return outputLength;
    }

    private static Measure measure(Supplier<Long> arm) {
        // getId() rather than the JDK-19 threadId(), which is not visible under --release 17.
        var threadId = Thread.currentThread().getId();
        var bytesBefore = THREAD_MX_BEAN.getThreadAllocatedBytes(threadId);
        var nanosBefore = System.nanoTime();
        var outputLength = arm.get();
        var millis = (System.nanoTime() - nanosBefore) / 1_000_000;
        var bytes = THREAD_MX_BEAN.getThreadAllocatedBytes(threadId) - bytesBefore;
        return new Measure(bytes, millis, outputLength);
    }

    private static Measure cheaper(Measure first, Measure second) {
        return first.allocatedBytes() <= second.allocatedBytes() ? first : second;
    }

    private static Measure dearer(Measure first, Measure second) {
        return first.allocatedBytes() >= second.allocatedBytes() ? first : second;
    }

    @Test
    void lookupTable_allocatesLessThanThePerCodePointStreams() {
        for (var corpus : corpora) {
            // Warm up both arms so neither pays class loading nor interpreter time.
            drain(corpus.values(), STREAMS, WARM_UP_VALUES);
            drain(corpus.values(), TABLE, WARM_UP_VALUES);

            // Two rounds with the arm order swapped, so no order-dependent effect is charged to one
            // arm; the worst table round is reported against the best streams round.
            var streamsA = measure(() -> drain(corpus.values(), STREAMS, VALUES));
            var tableA = measure(() -> drain(corpus.values(), TABLE, VALUES));
            var tableB = measure(() -> drain(corpus.values(), TABLE, VALUES));
            var streamsB = measure(() -> drain(corpus.values(), STREAMS, VALUES));

            var streams = cheaper(streamsA, streamsB);
            var table = dearer(tableA, tableB);

            LOG.info("");
            LOG.info("=== iri-safe encoding, corpus '{}' ({} values) ===", corpus.name(), VALUES);
            LOG.info("  streams A {} | B {} B/value", streamsA.bytesPerValue(), streamsB.bytesPerValue());
            LOG.info("  table   A {} | B {} B/value", tableA.bytesPerValue(), tableB.bytesPerValue());
            LOG.info("{}", format("streams", streams));
            LOG.info("{}", format("table  ", table));
            LOG.info(
                    "  delta: {} B/value removed ({}%), {}x faster",
                    Math.round(streams.bytesPerValue() - table.bytesPerValue()),
                    percentReduction(streams, table),
                    speedup(streams, table));

            // An arm that produced shorter output would allocate less for the wrong reason. This is a
            // cheap consistency check, not an equivalence proof — that is the exhaustive code-point
            // sweep in IriSafeMakerTest.
            assertThat(table.outputLength())
                    .as("both arms must produce the same total output length for corpus '%s'", corpus.name())
                    .isEqualTo(streams.outputLength());

            // The threshold sits well below the measured saving on every corpus, so this is not a
            // noise detector. unicode-safe is the weakest case by construction — the range scan is
            // still walked per code point there — hence the same bound for all three rather than a
            // per-corpus one tuned to what was measured.
            assertThat(table.allocatedBytes())
                    .as("the table arm must allocate materially less for corpus '%s'", corpus.name())
                    .isLessThan((long) (streams.allocatedBytes() * 0.6));
        }

        assertArmsAgree();
    }

    /**
     * The summed output length is a cheap symmetric check, but two different outputs can share a
     * length. This pass compares the arms value by value over the same corpora, so the benchmark
     * cannot report a saving that came from producing something else. It also records how each
     * corpus splits across the two paths, which is what makes the zero-allocation rows credible
     * rather than suspicious.
     *
     * <p>It runs <b>after</b> every measurement rather than as its own test method, so that nothing
     * it does can land in the measured region. That ordering is worth keeping: the {@code streams}
     * arm's allocation is sensitive to what escape analysis manages on its stream pipeline, and it
     * has been observed to vary by ~20% between runs of this very benchmark (2,293–2,848 B/value on
     * {@code ascii-safe}), always well above the {@code table} arm's stable 0. Quote the lowest
     * {@code streams} figure you have seen when reporting a reduction, not the highest.
     */
    private void assertArmsAgree() {
        for (var corpus : corpora) {
            var returnedArgument = 0;
            for (var value : corpus.values()) {
                var fromTable = TABLE.apply(value);
                var fromStreams = STREAMS.apply(value);
                // Plain comparison rather than an assertion per value: an AssertJ call here would
                // build a description and a varargs array 500,000 times per corpus. The assertion is
                // built only when there is something to report.
                if (!fromTable.equals(fromStreams)) {
                    assertThat(fromTable)
                            .as("corpus '%s', value '%s'", corpus.name(), value)
                            .isEqualTo(fromStreams);
                }
                if (fromTable == value) {
                    returnedArgument++;
                }
            }
            LOG.info(
                    "corpus '{}': {} of {} values returned the argument instance (fast path)",
                    corpus.name(),
                    returnedArgument,
                    corpus.values().length);
        }
    }

    private static String format(String arm, Measure measure) {
        return "  %s  %,15d B  %,10.1f B/value  %,6d ms"
                .formatted(arm, measure.allocatedBytes(), measure.bytesPerValue(), measure.millis());
    }

    private static long percentReduction(Measure from, Measure to) {
        return Math.round(100.0 * (from.allocatedBytes() - to.allocatedBytes()) / from.allocatedBytes());
    }

    private static String speedup(Measure from, Measure to) {
        return to.millis() == 0 ? "n/a" : "%.2f".formatted(from.millis() / (double) to.millis());
    }
}
