package io.carml.output;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.LongAdder;
import org.eclipse.rdf4j.model.util.Values;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * Guards the line-count sink: what it reports has to equal what a consumer would get by counting
 * {@code 0x0A} bytes in the arrays it was told about, in every emission mode, or the CLI's
 * "Generated N statements." becomes quietly wrong.
 *
 * <p>The case worth the test is the interleaved one. {@code encode*} returns its line directly and
 * removes it from the buffer, while {@code append*} leaves lines buffered for a later drain — so a
 * sink that naively reported "lines since last report" at every emission point would credit buffered
 * lines to the array that does not contain them, and then under-report the chunk that does. Totals
 * would still balance, which is precisely why per-array agreement is what is asserted here.
 */
class NTriplesTermEncoderLineCountSinkTest {

    private static final org.eclipse.rdf4j.model.IRI S = Values.iri("http://example.org/s");

    private static final org.eclipse.rdf4j.model.IRI P = Values.iri("http://example.org/p");

    private static long newlines(byte[] bytes) {
        var count = 0L;
        for (var b : bytes) {
            if (b == '\n') {
                count++;
            }
        }
        return count;
    }

    /** Records what the sink was told, so each report can be matched against its own array. */
    private static final class Recorder {

        private final List<Long> reports = new ArrayList<>();

        void accept(long lines) {
            reports.add(lines);
        }

        long total() {
            return reports.stream().mapToLong(Long::longValue).sum();
        }
    }

    @Test
    @DisplayName("chunk mode: each emitted chunk is reported with exactly its own line count")
    void chunkMode_reportsPerChunkCountsMatchingTheBytes() {
        var recorder = new Recorder();
        var encoder = NTriplesTermEncoder.builder()
                .chunkSizeBytes(1024)
                .lineCountSink(recorder::accept)
                .build();

        var emitted = new ArrayList<byte[]>();
        for (var i = 0; i < 500; i++) {
            encoder.appendNTriple(S, P, Values.literal("value-" + i));
            var chunk = encoder.takeChunkIfFull();
            if (chunk != null) {
                emitted.add(chunk);
            }
        }
        var remainder = encoder.takeRemainder();
        if (remainder != null) {
            emitted.add(remainder);
        }

        assertThat(emitted).hasSameSizeAs(recorder.reports);
        for (var i = 0; i < emitted.size(); i++) {
            assertThat(recorder.reports.get(i))
                    .describedAs("array %d holds %d lines", i, newlines(emitted.get(i)))
                    .isEqualTo(newlines(emitted.get(i)));
        }
        assertThat(recorder.total()).isEqualTo(500).isEqualTo(encoder.lineCount());
    }

    @Test
    @DisplayName("line mode: one line per array, one report per array")
    void lineMode_reportsOnePerArray() {
        var recorder = new Recorder();
        var encoder = NTriplesTermEncoder.builder()
                .chunkSizeBytes(0)
                .lineCountSink(recorder::accept)
                .build();

        for (var i = 0; i < 20; i++) {
            var line = encoder.encodeNTriple(S, P, Values.literal("v" + i));
            assertThat(newlines(line)).isOne();
        }

        assertThat(recorder.reports).hasSize(20).allMatch(r -> r == 1L);
        assertThat(recorder.total()).isEqualTo(20).isEqualTo(encoder.lineCount());
    }

    @Test
    @DisplayName("interleaved encode and append: each array is reported with the lines it actually holds")
    void interleaved_creditsEachArrayWithItsOwnLines() {
        var recorder = new Recorder();
        var encoder = NTriplesTermEncoder.builder()
                .chunkSizeBytes(1 << 20) // large, so nothing drains until the remainder
                .lineCountSink(recorder::accept)
                .build();

        var emitted = new ArrayList<byte[]>();
        // Three lines buffered, then one encoded-and-returned, then two more buffered.
        encoder.appendNTriple(S, P, Values.literal("a"));
        encoder.appendNTriple(S, P, Values.literal("b"));
        encoder.appendNTriple(S, P, Values.literal("c"));
        emitted.add(encoder.encodeNTriple(S, P, Values.literal("standalone")));
        encoder.appendNTriple(S, P, Values.literal("d"));
        encoder.appendNTriple(S, P, Values.literal("e"));
        emitted.add(encoder.takeRemainder());

        assertThat(recorder.reports)
                .describedAs("1 for the standalone line, then 5 for the chunk that holds the appended ones")
                .containsExactly(1L, 5L);
        for (var i = 0; i < emitted.size(); i++) {
            assertThat(recorder.reports.get(i)).isEqualTo(newlines(emitted.get(i)));
        }
        assertThat(recorder.total()).isEqualTo(6).isEqualTo(encoder.lineCount());
    }

    @Test
    @DisplayName("nothing is reported for a drain that produces no array")
    void emptyDrains_reportNothing() {
        var recorder = new Recorder();
        var encoder = NTriplesTermEncoder.builder()
                .chunkSizeBytes(1024)
                .lineCountSink(recorder::accept)
                .build();

        assertThat(encoder.takeChunkIfFull()).isNull();
        assertThat(encoder.takeRemainder()).isNull();

        assertThat(recorder.reports).isEmpty();
    }

    @Test
    @DisplayName("the default sink is a no-op, so the existing constructors keep working")
    void withoutSink_encodingStillWorks() {
        var encoder = NTriplesTermEncoder.withDefaults();

        assertThat(newlines(encoder.encodeNTriple(S, P, Values.literal("v")))).isOne();
        assertThat(encoder.lineCount()).isOne();
    }

    @Test
    @DisplayName("a LongAdder shared across encoders totals what the arrays hold — the pipeline's shape")
    void sharedAdderAcrossEncoders_totalsCorrectly() {
        var shared = new LongAdder();
        var total = 0L;

        // One encoder per concurrent branch is the byte pipeline's contract; the sink is what they
        // share, so this is the arrangement the CLI actually relies on.
        for (var branch = 0; branch < 4; branch++) {
            var encoder = NTriplesTermEncoder.builder()
                    .chunkSizeBytes(256)
                    .lineCountSink(shared::add)
                    .build();
            for (var i = 0; i < 50; i++) {
                encoder.appendNTriple(S, P, Values.literal("branch-" + branch + "-" + i));
                var chunk = encoder.takeChunkIfFull();
                if (chunk != null) {
                    total += newlines(chunk);
                }
            }
            var remainder = encoder.takeRemainder();
            if (remainder != null) {
                total += newlines(remainder);
            }
        }

        assertThat(shared.sum()).isEqualTo(200).isEqualTo(total);
    }
}
