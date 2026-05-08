package io.carml.logicalsourceresolver.sourceresolver.benchmark;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;

import com.sun.net.httpserver.HttpServer;
import io.carml.logicalsourceresolver.sourceresolver.GetHttpUrl;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.URL;
import org.jspecify.annotations.NonNull;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/**
 * Regression test that exercises {@link GetHttpUrl} against payloads sized to catch two prior
 * implementations: the {@code reduce(SequenceInputStream::new)} stack-overflow at ~200 MB and the
 * {@code aggregate().asInputStream()} buffer ceiling near 2 GB. Lives in the {@code benchmark}
 * package because the wall time would otherwise dominate the regular module test phase. Run with
 * the {@code benchmark} Maven profile.
 */
@Tag("benchmark")
class GetHttpUrlBenchmarkTest {

    private HttpServer server;

    private URL serverUrl;

    @BeforeEach
    void startServer() throws IOException, URISyntaxException {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.start();
        serverUrl = new URI("http://127.0.0.1:" + server.getAddress().getPort()).toURL();
    }

    @AfterEach
    void stopServer() {
        if (server != null) {
            server.stop(0);
        }
    }

    @Test
    void apply_largePayload_consumesWithoutStackOverflow() throws IOException, URISyntaxException {
        // Sized to exceed the chunk-count threshold at which the previous SequenceInputStream
        // chain consumed via recursive transferTo overflowed the JVM stack (~14k chunks at 16 KB).
        var totalBytes = 256L * 1024 * 1024;
        var chunkSize = 16 * 1024;
        var chunk = new byte[chunkSize];
        server.createContext("/large", exchange -> {
            exchange.sendResponseHeaders(200, totalBytes);
            try (OutputStream out = exchange.getResponseBody()) {
                long remaining = totalBytes;
                while (remaining > 0) {
                    int n = (int) Math.min(chunkSize, remaining);
                    out.write(chunk, 0, n);
                    remaining -= n;
                }
            }
        });

        try (var inputStream = GetHttpUrl.getInstance()
                .apply(serverUrl.toURI().resolve("/large").toURL())
                .block()) {
            assertThat(inputStream, is(notNullValue()));
            var counter = new CountingOutputStream();
            inputStream.transferTo(counter);
            assertThat(counter.bytes, is(totalBytes));
        }
    }

    /**
     * Sweeps response sizes from 256 MB to 2 GB. The JDK {@code BodyHandlers.ofInputStream()}
     * implementation should stream all sizes without buffering — this test guards against
     * regressions back to a buffer-the-whole-thing shape (the reactor-netty {@code aggregate()}
     * version failed at this size class).
     *
     * <p>Run with {@code -Xmx4g}; the {@code benchmark} profile in this module's pom sets that.
     */
    @Test
    void apply_payloadSizeSweep_streamsAllSizes() throws IOException, URISyntaxException {
        long[] sizes = {256L * 1024 * 1024, 512L * 1024 * 1024, 1024L * 1024 * 1024, 2L * 1024 * 1024 * 1024};
        var chunkSize = 16 * 1024;
        var chunk = new byte[chunkSize];
        for (long totalBytes : sizes) {
            var path = "/probe-" + totalBytes;
            server.createContext(path, exchange -> {
                exchange.sendResponseHeaders(200, totalBytes);
                try (OutputStream out = exchange.getResponseBody()) {
                    long remaining = totalBytes;
                    while (remaining > 0) {
                        int n = (int) Math.min(chunkSize, remaining);
                        out.write(chunk, 0, n);
                        remaining -= n;
                    }
                }
            });
        }

        for (long totalBytes : sizes) {
            var label = (totalBytes / (1024 * 1024)) + " MB";
            var start = System.nanoTime();
            try (var inputStream = GetHttpUrl.getInstance()
                    .apply(serverUrl.toURI().resolve("/probe-" + totalBytes).toURL())
                    .block()) {
                assertThat(inputStream, is(notNullValue()));
                var counter = new CountingOutputStream();
                inputStream.transferTo(counter);
                var elapsed = (System.nanoTime() - start) / 1_000_000;
                System.out.printf(
                        "[probe] %s : OK, transferred=%d bytes, elapsed=%d ms%n", label, counter.bytes, elapsed);
                assertThat(counter.bytes, is(totalBytes));
            }
            // Encourage GC between probes so the previous payload is reclaimed before the next.
            System.gc();
        }
    }

    private static final class CountingOutputStream extends OutputStream {
        long bytes;

        @Override
        public void write(int b) {
            bytes++;
        }

        @Override
        public void write(byte @NonNull [] b, int off, int len) {
            bytes += len;
        }
    }
}
