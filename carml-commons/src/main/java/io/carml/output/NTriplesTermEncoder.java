package io.carml.output;

import java.io.OutputStream;
import java.util.Arrays;
import java.util.function.LongConsumer;
import org.eclipse.rdf4j.model.IRI;
import org.eclipse.rdf4j.model.Resource;
import org.eclipse.rdf4j.model.Value;
import org.jspecify.annotations.NonNull;

/**
 * Stateful encoder that encodes RDF terms and full N-Triples/N-Quads lines to {@code byte[]}
 * arrays. Uses an LRU term cache for repeated IRIs and blank nodes.
 *
 * <p>This encoder bypasses {@link org.eclipse.rdf4j.model.Statement} creation entirely, encoding
 * directly from RDF4J {@link Value} instances to UTF-8 bytes.
 *
 * <p><strong>Two output granularities.</strong> The encoder writes into one reusable internal
 * buffer and exposes it at two granularities:
 *
 * <ul>
 *   <li><strong>Line mode</strong> — {@link #encodeNTriple}/{@link #encodeNQuad} each return a
 *       single complete line (including the {@code " .\n"} terminator) and reset the buffer. This
 *       is the default ({@code chunkSizeBytes == 0}) and is used by the mergeable ({@code
 *       rml:gather}) tail and any caller that wants one array per line.
 *   <li><strong>Chunk mode</strong> — {@link #appendNTriple}/{@link #appendNQuad} accumulate lines
 *       in the buffer without allocating per line; {@link #takeChunkIfFull()} hands out a {@code
 *       byte[]} once the buffer reaches {@code chunkSizeBytes}, and {@link #takeRemainder()} flushes
 *       the tail on completion. Enabled by {@link Builder#chunkSizeBytes(int)}.
 * </ul>
 *
 * <p>Both {@code encode*} and {@code append*} increment {@link #lineCount()}, so the pipeline can
 * report the exact statement count from the encoder rather than counting emitted arrays (which, in
 * chunk mode, are chunks rather than lines).
 *
 * <p><strong>Thread safety:</strong> Instances are not thread-safe — both the LRU term cache (a
 * plain access-ordered {@link java.util.LinkedHashMap} that mutates even on reads) and the reusable
 * output buffer are mutable per-instance state. A single instance must therefore be owned by exactly
 * one concurrent subscription. In the byte pipeline this means one encoder per mapping subscription
 * (see {@code RmlMapper.mapLogicalViewsToBytes}, which takes a {@link java.util.function.Supplier}
 * of encoders rather than a shared instance); a shared encoder across the concurrent outer {@code
 * flatMap} corrupts the cache — observed as {@code ClassCastException} in {@code HashMap.resize},
 * silent output truncation, or a livelock spinning on a cyclic bucket chain.
 */
public final class NTriplesTermEncoder {

    private static final int DEFAULT_CACHE_MAX_SIZE = 65536;

    /** Estimated average line size, used for initial buffer capacity / chunk-boundary headroom. */
    private static final int ESTIMATED_LINE_SIZE = 256;

    private final LruTermCache termCache;

    /**
     * Buffer length at (or above) which {@link #takeChunkIfFull()} flushes: the configured chunk
     * size, or {@code 1} in line mode ({@code chunkSizeBytes == 0}) so every appended line is flushed.
     */
    private final int flushThreshold;

    private final GrowableBuffer buffer;

    /**
     * Told how many lines each emitted array holds, as it is emitted. Exists so a consumer can learn
     * the statement count without walking the output a second time looking for {@code 0x0A} — a scan
     * that measured 55 ms on a 436 MB output and ~172 ms on a 1.36 GB one. Called from whichever
     * thread owns this encoder, so a sink shared across the pipeline's concurrent branches has to be
     * thread-safe; {@link java.util.concurrent.atomic.LongAdder} is the intended shape.
     */
    private final LongConsumer lineCountSink;

    private long lineCount;

    /**
     * Lines already announced to {@link #lineCountSink}. The delta against {@link #lineCount} is
     * what a drain reports, which keeps the accounting right when {@code encode*} (which returns its
     * line directly) is interleaved with {@code append*} (whose lines stay buffered).
     */
    private long linesReported;

    private NTriplesTermEncoder(int cacheMaxSize, int chunkSizeBytes, LongConsumer lineCountSink) {
        this.lineCountSink = lineCountSink;
        this.termCache = new LruTermCache(cacheMaxSize);
        // Line mode flushes after every appended line (any non-empty buffer); chunk mode flushes
        // once the buffer reaches the target size.
        this.flushThreshold = chunkSizeBytes == 0 ? 1 : chunkSizeBytes;
        var initialCapacity = chunkSizeBytes > 0 ? chunkSizeBytes + ESTIMATED_LINE_SIZE : ESTIMATED_LINE_SIZE;
        this.buffer = new GrowableBuffer(initialCapacity);
    }

    /**
     * Creates a new builder for configuring an {@code NTriplesTermEncoder}.
     *
     * @return a new builder instance
     */
    public static Builder builder() {
        return new Builder();
    }

    /**
     * Creates an {@code NTriplesTermEncoder} with default settings (cache size 65536, line mode).
     *
     * @return a new encoder instance with default settings
     */
    public static NTriplesTermEncoder withDefaults() {
        return new Builder().build();
    }

    /**
     * Encodes and returns a single complete N-Triples line: {@code subject predicate object .\n}.
     *
     * <p>Line mode: the line is written into the internal buffer, copied out once, and the buffer is
     * rewound, so a single line array is returned regardless of {@code chunkSizeBytes}. Increments
     * {@link #lineCount()}.
     *
     * @param subject the subject resource (IRI or blank node)
     * @param predicate the predicate IRI
     * @param object the object value (IRI, blank node, or literal)
     * @return a complete N-Triples line as a byte array
     */
    public byte[] encodeNTriple(Resource subject, IRI predicate, Value object) {
        return encodeNQuad(subject, predicate, object, null);
    }

    /**
     * Encodes and returns a single complete N-Quads line: {@code subject predicate object graph
     * .\n}. If graph is null, the output is an N-Triples line (no graph field).
     *
     * <p>Line mode: the line is written into the internal buffer, copied out once, and the buffer is
     * rewound to where it began — so this is safe to call even if lines have been appended (their
     * accumulated bytes are preserved). Increments {@link #lineCount()}.
     *
     * @param subject the subject resource (IRI or blank node)
     * @param predicate the predicate IRI
     * @param object the object value (IRI, blank node, or literal)
     * @param graph the optional graph resource (IRI or blank node); null for default graph
     * @return a complete N-Quads (or N-Triples) line as a byte array
     */
    public byte[] encodeNQuad(Resource subject, IRI predicate, Value object, Resource graph) {
        var start = buffer.length();
        writeLine(subject, predicate, object, graph);
        var line = buffer.copyRange(start, buffer.length());
        buffer.truncate(start);
        // Exactly one, not the delta: any appended lines are still in the buffer and belong to a
        // later drain. Reporting the delta here would credit them to this array and then under-count
        // the chunk that actually carries them.
        report(1);
        return line;
    }

    /**
     * Appends an N-Triples line to the internal chunk buffer without allocating a per-line array.
     * Increments {@link #lineCount()}. Pair with {@link #takeChunkIfFull()} / {@link
     * #takeRemainder()} to emit chunks.
     *
     * @param subject the subject resource (IRI or blank node)
     * @param predicate the predicate IRI
     * @param object the object value (IRI, blank node, or literal)
     */
    public void appendNTriple(Resource subject, IRI predicate, Value object) {
        appendNQuad(subject, predicate, object, null);
    }

    /**
     * Appends an N-Quads line to the internal chunk buffer without allocating a per-line array. If
     * graph is null, an N-Triples line (no graph field) is appended. Increments {@link
     * #lineCount()}.
     *
     * @param subject the subject resource (IRI or blank node)
     * @param predicate the predicate IRI
     * @param object the object value (IRI, blank node, or literal)
     * @param graph the optional graph resource (IRI or blank node); null for default graph
     */
    public void appendNQuad(Resource subject, IRI predicate, Value object, Resource graph) {
        writeLine(subject, predicate, object, graph);
    }

    /**
     * Returns the accumulated chunk and resets the buffer when it has reached the configured chunk
     * size, otherwise {@code null}. In line mode ({@code chunkSizeBytes == 0}) any non-empty buffer
     * is "full", so every appended line is returned as its own array.
     *
     * @return the chunk bytes, or {@code null} if the buffer is not yet full (or empty)
     */
    public byte[] takeChunkIfFull() {
        var length = buffer.length();
        if (length == 0 || length < flushThreshold) {
            return null;
        }
        return drainAndReport();
    }

    /**
     * Returns and clears whatever remains in the buffer, or {@code null} if the buffer is empty.
     * Flushes the final partial chunk once a mapping has finished appending.
     *
     * @return the remaining buffered bytes, or {@code null} if the buffer is empty
     */
    public byte[] takeRemainder() {
        return buffer.length() == 0 ? null : drainAndReport();
    }

    /**
     * The number of lines encoded or appended by this encoder so far. Both {@code encode*} and
     * {@code append*} increment this counter, so it reflects the exact statement count independent
     * of the emit granularity.
     *
     * @return the running line count
     */
    public long lineCount() {
        return lineCount;
    }

    private byte[] drainAndReport() {
        report(lineCount - linesReported);
        return buffer.drain();
    }

    private void report(long lines) {
        if (lines > 0) {
            linesReported += lines;
            lineCountSink.accept(lines);
        }
    }

    private void writeLine(Resource subject, IRI predicate, Value object, Resource graph) {
        RdfTermEncoding.writeResource(subject, buffer, termCache);
        RdfTermEncoding.writeBytes(RdfTermEncoding.SPACE, buffer);
        RdfTermEncoding.writeValue(predicate, buffer, termCache);
        RdfTermEncoding.writeBytes(RdfTermEncoding.SPACE, buffer);
        RdfTermEncoding.writeValue(object, buffer, termCache);
        if (graph != null) {
            RdfTermEncoding.writeBytes(RdfTermEncoding.SPACE, buffer);
            RdfTermEncoding.writeResource(graph, buffer, termCache);
        }
        RdfTermEncoding.writeBytes(RdfTermEncoding.DOT_NEWLINE, buffer);
        lineCount++;
    }

    /**
     * Builder for configuring {@code NTriplesTermEncoder} instances.
     */
    public static final class Builder {

        private int cacheMaxSize = DEFAULT_CACHE_MAX_SIZE;

        private int chunkSizeBytes = 0;

        private LongConsumer lineCountSink = lines -> {};

        private Builder() {}

        /**
         * Sets a sink told how many lines each emitted array holds, as it is emitted, so a consumer
         * can obtain the statement count without re-scanning the output. Defaults to a no-op.
         *
         * <p>The sink is called from the thread that owns the encoder. The byte pipeline builds one
         * encoder per concurrent branch, so a sink shared between them must be thread-safe.
         *
         * @param lineCountSink receives the line count of each emitted array
         * @return this builder
         */
        public Builder lineCountSink(@NonNull LongConsumer lineCountSink) {
            this.lineCountSink = lineCountSink;
            return this;
        }

        /**
         * Sets the maximum number of entries in the LRU term cache. When the cache exceeds this
         * size, the least recently accessed entry is evicted.
         *
         * @param cacheMaxSize the maximum cache size (must be positive)
         * @return this builder
         */
        public Builder cacheMaxSize(int cacheMaxSize) {
            if (cacheMaxSize <= 0) {
                throw new IllegalArgumentException("Cache max size must be positive, got %d".formatted(cacheMaxSize));
            }
            this.cacheMaxSize = cacheMaxSize;
            return this;
        }

        /**
         * Sets the target chunk size for {@link #appendNTriple}/{@link #appendNQuad} + {@link
         * #takeChunkIfFull()} output. {@code 0} (the default) keeps line mode, where each encoded or
         * appended line is emitted as its own array. A positive value enables chunk mode, buffering
         * lines until at least this many bytes have accumulated before a chunk is handed out.
         *
         * @param chunkSizeBytes the chunk size in bytes ({@code 0} for line mode; must not be negative)
         * @return this builder
         */
        public Builder chunkSizeBytes(int chunkSizeBytes) {
            if (chunkSizeBytes < 0) {
                throw new IllegalArgumentException("Chunk size must not be negative, got %d".formatted(chunkSizeBytes));
            }
            this.chunkSizeBytes = chunkSizeBytes;
            return this;
        }

        /**
         * Builds and returns a new {@code NTriplesTermEncoder} with the configured settings.
         *
         * @return a new encoder instance
         */
        public NTriplesTermEncoder build() {
            return new NTriplesTermEncoder(cacheMaxSize, chunkSizeBytes, lineCountSink);
        }
    }

    /**
     * A minimal, non-synchronized growable byte buffer used as the encoder's reusable line/chunk
     * accumulator. Unlike {@link java.io.ByteArrayOutputStream}, its {@code write} methods are not
     * synchronized (the encoder is single-threaded per subscription by contract) and it exposes
     * cursor operations ({@link #truncate}, {@link #drain}, {@link #copyRange}) that the encoder
     * needs to slice out lines and chunks.
     */
    private static final class GrowableBuffer extends OutputStream {

        private byte[] buf;

        private int length;

        GrowableBuffer(int initialCapacity) {
            this.buf = new byte[Math.max(initialCapacity, 64)];
        }

        @Override
        public void write(int b) {
            ensureCapacity(length + 1);
            buf[length++] = (byte) b;
        }

        @Override
        public void write(byte @NonNull [] bytes, int off, int len) {
            ensureCapacity(length + len);
            System.arraycopy(bytes, off, buf, length, len);
            length += len;
        }

        private void ensureCapacity(int required) {
            if (required > buf.length) {
                var newCapacity = Math.max(buf.length + (buf.length >> 1), required);
                buf = Arrays.copyOf(buf, newCapacity);
            }
        }

        int length() {
            return length;
        }

        void truncate(int to) {
            length = to;
        }

        byte[] copyRange(int from, int to) {
            return Arrays.copyOfRange(buf, from, to);
        }

        byte[] drain() {
            var out = Arrays.copyOf(buf, length);
            length = 0;
            return out;
        }
    }
}
