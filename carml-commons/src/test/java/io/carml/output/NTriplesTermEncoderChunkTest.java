package io.carml.output;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assertions.assertNull;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import org.eclipse.rdf4j.model.IRI;
import org.eclipse.rdf4j.model.Resource;
import org.eclipse.rdf4j.model.Value;
import org.eclipse.rdf4j.model.impl.SimpleValueFactory;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Unit tests for {@link NTriplesTermEncoder} chunk mode: the {@code append*} / {@code
 * takeChunkIfFull} / {@code takeRemainder} API, line counting across chunk boundaries, oversized
 * lines, and byte-identity of chunked output versus line-mode output.
 */
class NTriplesTermEncoderChunkTest {

    private static final SimpleValueFactory VF = SimpleValueFactory.getInstance();

    private static final IRI PREDICATE = VF.createIRI("http://example.org/p");

    @Test
    void takeChunkIfFull_freshEncoder_returnsNull() {
        var encoder = NTriplesTermEncoder.builder().chunkSizeBytes(64).build();
        assertNull(encoder.takeChunkIfFull());
        assertNull(encoder.takeRemainder());
        assertThat(encoder.lineCount()).isZero();
    }

    @Test
    void takeChunkIfFull_belowThreshold_returnsNull_untilThresholdCrossed() {
        // Each line is ~60 bytes; a 200-byte threshold needs several before a chunk is handed out.
        var encoder = NTriplesTermEncoder.builder().chunkSizeBytes(200).build();

        encoder.appendNTriple(subject(0), PREDICATE, literal(0));
        assertNull(encoder.takeChunkIfFull(), "one short line must not fill a 200-byte chunk");

        byte[] chunk = null;
        var appended = 1;
        while (chunk == null && appended < 100) {
            encoder.appendNTriple(subject(appended), PREDICATE, literal(appended));
            appended++;
            chunk = encoder.takeChunkIfFull();
        }

        assertThat(chunk).as("a chunk must eventually be emitted").isNotNull();
        assertThat(chunk.length)
                .as("chunk is flushed at or above the threshold")
                .isGreaterThanOrEqualTo(200);
        assertThat(encoder.lineCount()).isEqualTo(appended);
        // Buffer resets after a chunk is taken.
        assertNull(encoder.takeChunkIfFull());
    }

    @Test
    void takeRemainder_flushesTailBelowThreshold() {
        var encoder = NTriplesTermEncoder.builder().chunkSizeBytes(1_000_000).build();
        encoder.appendNTriple(subject(1), PREDICATE, literal(1));
        encoder.appendNTriple(subject(2), PREDICATE, literal(2));

        assertNull(encoder.takeChunkIfFull(), "two lines are well below a 1MB threshold");

        var remainder = encoder.takeRemainder();
        assertThat(remainder).isNotNull();
        assertThat(new String(remainder, StandardCharsets.UTF_8))
                .contains("<http://example.org/s1>")
                .contains("<http://example.org/s2>");
        assertNull(encoder.takeRemainder(), "remainder is drained once");
        assertThat(encoder.lineCount()).isEqualTo(2);
    }

    @Test
    void singleLineLargerThanChunkSize_emitsOversizedChunk_andResets() {
        // Threshold smaller than a single line: the buffer must grow, emit the oversized chunk, reset.
        var encoder = NTriplesTermEncoder.builder().chunkSizeBytes(8).build();

        encoder.appendNTriple(subject(0), PREDICATE, literal(0));
        var chunk = encoder.takeChunkIfFull();
        assertThat(chunk).isNotNull();
        assertThat(chunk.length).isGreaterThan(8);
        assertThat(new String(chunk, StandardCharsets.UTF_8)).endsWith(" .\n");
        assertNull(encoder.takeChunkIfFull());

        // Next line reuses the (reset) buffer and is emitted independently.
        encoder.appendNTriple(subject(1), PREDICATE, literal(1));
        var chunk2 = encoder.takeChunkIfFull();
        assertThat(chunk2).isNotNull();
        assertThat(new String(chunk2, StandardCharsets.UTF_8)).contains("<http://example.org/s1>");
        assertThat(encoder.lineCount()).isEqualTo(2);
    }

    @Test
    void lineCount_exactAcrossChunkBoundaries() {
        var encoder = NTriplesTermEncoder.builder().chunkSizeBytes(128).build();
        var n = 5000;
        for (var i = 0; i < n; i++) {
            encoder.appendNTriple(subject(i), PREDICATE, literal(i));
            encoder.takeChunkIfFull();
        }
        encoder.takeRemainder();
        assertThat(encoder.lineCount()).isEqualTo(n);
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 7, 50, 100, 4096, 65536})
    void chunkedOutput_isByteIdenticalToLineOutput(int chunkSize) throws IOException {
        var triples = sampleTriples(2000);

        var lineBytes = lineModeBytes(triples);
        var chunkBytes = chunkModeBytes(triples, chunkSize);

        assertThat(chunkBytes)
                .as("chunk size %d must produce byte-identical concatenated output", chunkSize)
                .isEqualTo(lineBytes);
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 7, 50, 100, 4096, 65536})
    void chunkedNQuadOutput_withGraphs_isByteIdenticalToLineOutput(int chunkSize) throws IOException {
        // Exercises the graph-field branch of the append path (mixed named-graph and default-graph
        // quads), which the N-Triples cases above do not reach.
        var quads = sampleQuads(2000);

        var lineOut = new ByteArrayOutputStream();
        var lineEncoder = NTriplesTermEncoder.withDefaults();
        for (var q : quads) {
            lineOut.write(lineEncoder.encodeNQuad(q.s(), q.p(), q.o(), q.g()));
        }

        var chunkOut = new ByteArrayOutputStream();
        var chunkEncoder =
                NTriplesTermEncoder.builder().chunkSizeBytes(chunkSize).build();
        for (var q : quads) {
            chunkEncoder.appendNQuad(q.s(), q.p(), q.o(), q.g());
            var chunk = chunkEncoder.takeChunkIfFull();
            if (chunk != null) {
                chunkOut.write(chunk);
            }
        }
        var remainder = chunkEncoder.takeRemainder();
        if (remainder != null) {
            chunkOut.write(remainder);
        }

        assertThat(chunkOut.toByteArray())
                .as("N-Quads chunk size %d must produce byte-identical concatenated output", chunkSize)
                .isEqualTo(lineOut.toByteArray());
        assertThat(chunkEncoder.lineCount()).isEqualTo(lineEncoder.lineCount()).isEqualTo(quads.size());
    }

    @Test
    void lineMode_appendTake_matchesEncode() {
        var triples = sampleTriples(500);

        var encodeOut = new ByteArrayOutputStream();
        var lineEncoder = NTriplesTermEncoder.withDefaults();
        for (var t : triples) {
            writeTo(encodeOut, lineEncoder.encodeNTriple(t.s(), t.p(), t.o()));
        }

        // append + takeChunkIfFull in line mode (chunkSizeBytes == 0) yields one array per line.
        var appendOut = new ByteArrayOutputStream();
        var appendEncoder = NTriplesTermEncoder.withDefaults();
        for (var t : triples) {
            appendEncoder.appendNTriple(t.s(), t.p(), t.o());
            var chunk = appendEncoder.takeChunkIfFull();
            assertThat(chunk).as("line mode flushes every line").isNotNull();
            writeTo(appendOut, chunk);
        }
        assertNull(appendEncoder.takeRemainder(), "line mode leaves no remainder");

        assertThat(appendOut.toByteArray()).isEqualTo(encodeOut.toByteArray());
        assertThat(appendEncoder.lineCount()).isEqualTo(lineEncoder.lineCount()).isEqualTo(triples.size());
    }

    @Test
    void builder_negativeChunkSize_throws() {
        assertThatThrownBy(() -> NTriplesTermEncoder.builder().chunkSizeBytes(-1))
                .isInstanceOf(IllegalArgumentException.class);
    }

    // --- helpers ---

    private static byte[] lineModeBytes(List<Triple> triples) throws IOException {
        var out = new ByteArrayOutputStream();
        var encoder = NTriplesTermEncoder.withDefaults();
        for (var t : triples) {
            out.write(encoder.encodeNTriple(t.s(), t.p(), t.o()));
        }
        return out.toByteArray();
    }

    private static byte[] chunkModeBytes(List<Triple> triples, int chunkSize) throws IOException {
        var out = new ByteArrayOutputStream();
        var encoder = NTriplesTermEncoder.builder().chunkSizeBytes(chunkSize).build();
        for (var t : triples) {
            encoder.appendNTriple(t.s(), t.p(), t.o());
            var chunk = encoder.takeChunkIfFull();
            if (chunk != null) {
                out.write(chunk);
            }
        }
        var remainder = encoder.takeRemainder();
        if (remainder != null) {
            out.write(remainder);
        }
        return out.toByteArray();
    }

    private static void writeTo(ByteArrayOutputStream out, byte[] bytes) {
        try {
            out.write(bytes);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static List<Triple> sampleTriples(int count) {
        var triples = new ArrayList<Triple>(count);
        for (var i = 0; i < count; i++) {
            triples.add(new Triple(subject(i), PREDICATE, object(i)));
        }
        return triples;
    }

    private static Resource subject(int i) {
        return VF.createIRI("http://example.org/s" + i);
    }

    private static Value literal(int i) {
        return VF.createLiteral("value " + i);
    }

    /** A mix of IRI, plain-literal, typed, language-tagged, unicode, and escaped objects. */
    private static Value object(int i) {
        return switch (i % 5) {
            case 0 -> VF.createIRI("http://example.org/o" + i);
            case 1 -> VF.createLiteral("plain literal " + i + " with \"quotes\" and \\backslash\\ and \n newline");
            case 2 -> VF.createLiteral(i);
            case 3 -> VF.createLiteral("Beschreibung " + i, "de");
            default -> VF.createLiteral("unicode ☃ snowman " + i);
        };
    }

    private static List<Quad> sampleQuads(int count) {
        var quads = new ArrayList<Quad>(count);
        for (var i = 0; i < count; i++) {
            quads.add(new Quad(subject(i), PREDICATE, object(i), graph(i)));
        }
        return quads;
    }

    /** Mixes named graphs with the default graph (null) to exercise both append branches. */
    private static Resource graph(int i) {
        return i % 3 == 0 ? null : VF.createIRI("http://example.org/graph/" + (i % 4));
    }

    private record Triple(Resource s, IRI p, Value o) {}

    private record Quad(Resource s, IRI p, Value o, Resource g) {}
}
