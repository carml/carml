package io.carml.logicalview.duckdb.benchmark;

import com.sun.net.httpserver.HttpServer;
import io.carml.logicalview.duckdb.DuckDbHttpSourceCache;
import io.carml.model.impl.CarmlDcatDistribution;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import lombok.extern.slf4j.Slf4j;
import org.eclipse.rdf4j.model.IRI;
import org.eclipse.rdf4j.model.impl.SimpleValueFactory;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.io.TempDir;

/**
 * Wall-time and peak-heap comparison for three ways to ingest a remote JSON DCAT distribution into a
 * DuckDB table:
 *
 * <ul>
 *   <li><b>Java fetch</b> — the production path: {@link DuckDbHttpSourceCache#getOrFetchPath} streams
 *       the URL to a local file via {@code FileResolver} / {@code java.net.http.HttpClient}, then
 *       DuckDB reads the local file with {@code read_json_auto}.</li>
 *   <li><b>httpfs direct</b> — the alternative considered: DuckDB's {@code httpfs} extension reads
 *       the URL inside the engine. Rejected for the production path because {@code read_json_auto}
 *       over {@code httpfs} cannot stream non-NDJSON documents (full materialization in heap).</li>
 *   <li><b>Local baseline</b> — DuckDB reads the same JSON as a local file. Lower bound: removes the
 *       network entirely.</li>
 * </ul>
 *
 * <p>Both A and C end up with an identical materialised DuckDB table; the only delta is the
 * fetch+parse phase. B is included so the cost of the path we did not take is visible.
 *
 * <p>Excluded from the default surefire run via {@code @Tag("benchmark")}; invoke with the
 * {@code benchmark} Maven profile:
 *
 * <pre>{@code
 * mvn test -pl carml-logical-view-duckdb -Dcheckstyle.skip=true -Pbenchmark
 * }</pre>
 *
 * <p>Numbers from a noisy local machine (WSL2) are useful for relative comparison only; absolute
 * throughput will not match dedicated hardware.
 */
@Slf4j
@Tag("benchmark")
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class DcatFetchBenchmarkTest {

    private static final int[] RECORD_COUNTS = {100_000, 1_000_000, 5_000_000};

    private static final int WARMUP_RECORDS = 1_000;

    @TempDir
    Path tempDir;

    private HttpServer server;

    private String urlBase;

    private Connection connection;

    @BeforeAll
    void setUp() throws IOException, SQLException {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> {
            var name = exchange.getRequestURI().getPath().substring(1);
            var path = tempDir.resolve(name);
            if (!Files.isRegularFile(path)) {
                exchange.sendResponseHeaders(404, -1);
                exchange.close();
                return;
            }
            var bytes = Files.readAllBytes(path);
            exchange.getResponseHeaders().set("Content-Type", "application/json");
            exchange.sendResponseHeaders(200, bytes.length);
            try (OutputStream out = exchange.getResponseBody()) {
                out.write(bytes);
            }
        });
        server.start();
        urlBase = "http://127.0.0.1:%d".formatted(server.getAddress().getPort());

        connection = DriverManager.getConnection("jdbc:duckdb:");
        try (var stmt = connection.createStatement()) {
            stmt.execute("INSTALL httpfs");
            stmt.execute("LOAD httpfs");
        }
    }

    @AfterAll
    void tearDown() throws SQLException {
        if (server != null) {
            server.stop(0);
        }
        if (connection != null && !connection.isClosed()) {
            connection.close();
        }
    }

    @Test
    void benchmark_fetchPathComparison() throws IOException, SQLException {
        var jsonFactory = SimpleValueFactory.getInstance();

        // Warmup once per path (small payload so warmup is quick).
        var warmupArray = writeJsonArray(WARMUP_RECORDS);
        var warmupNdjson = writeNdjson(WARMUP_RECORDS);
        runJavaFetch(jsonFactory.createIRI(urlBase + "/" + warmupArray));
        runHttpfsArray(urlBase + "/" + warmupArray);
        runHttpfsNdjson(urlBase + "/" + warmupNdjson);
        runLocalArray(tempDir.resolve(warmupArray));
        runLocalNdjson(tempDir.resolve(warmupNdjson));

        LOG.info("=== DCAT Fetch Path Comparison ===");
        LOG.info(
                "{}",
                "%-12s | %20s | %12s | %12s | %12s".formatted("Records", "Path", "Time(ms)", "Heap(MB)", "Bytes"));

        for (int n : RECORD_COUNTS) {
            var arrayName = writeJsonArray(n);
            var ndjsonName = writeNdjson(n);
            var arrayBytes = Files.size(tempDir.resolve(arrayName));
            var ndjsonBytes = Files.size(tempDir.resolve(ndjsonName));
            var arrayUrl = jsonFactory.createIRI(urlBase + "/" + arrayName);

            var javaFetch = runJavaFetch(arrayUrl);
            var httpfsArray = runHttpfsArray(urlBase + "/" + arrayName);
            var httpfsNdjson = runHttpfsNdjson(urlBase + "/" + ndjsonName);
            var localArray = runLocalArray(tempDir.resolve(arrayName));
            var localNdjson = runLocalNdjson(tempDir.resolve(ndjsonName));

            LOG.info("{}", row(n, "Java-fetch + array", javaFetch, arrayBytes));
            LOG.info("{}", row(n, "httpfs + array", httpfsArray, arrayBytes));
            LOG.info("{}", row(n, "httpfs + ndjson", httpfsNdjson, ndjsonBytes));
            LOG.info("{}", row(n, "local + array", localArray, arrayBytes));
            LOG.info("{}", row(n, "local + ndjson", localNdjson, ndjsonBytes));
            LOG.info("");
        }
    }

    private Result runJavaFetch(IRI downloadUrl) throws SQLException {
        var distribution =
                CarmlDcatDistribution.builder().downloadUrl(downloadUrl).build();

        System.gc();
        var memBefore = usedHeap();
        var start = System.nanoTime();

        Path localPath;
        try (var cache = new DuckDbHttpSourceCache(tempDir.resolve("java-fetch-cache-" + System.nanoTime()))) {
            localPath = cache.getOrFetchPath(distribution).orElseThrow();
            ingestArray(localPath.toString());
        }

        var elapsed = elapsedMs(start);
        var memAfter = usedHeap();
        return new Result(elapsed, Math.max(0, memAfter - memBefore));
    }

    private Result runHttpfsArray(String httpUrl) throws SQLException {
        return timed(() -> ingestArray(httpUrl));
    }

    private Result runHttpfsNdjson(String httpUrl) throws SQLException {
        return timed(() -> ingestNdjson(httpUrl));
    }

    private Result runLocalArray(Path localPath) throws SQLException {
        return timed(() -> ingestArray(localPath.toString()));
    }

    private Result runLocalNdjson(Path localPath) throws SQLException {
        return timed(() -> ingestNdjson(localPath.toString()));
    }

    private interface SqlAction {
        void run() throws SQLException;
    }

    private Result timed(SqlAction action) throws SQLException {
        System.gc();
        var memBefore = usedHeap();
        var start = System.nanoTime();
        action.run();
        var elapsed = elapsedMs(start);
        var memAfter = usedHeap();
        return new Result(elapsed, Math.max(0, memAfter - memBefore));
    }

    private void ingestArray(String pathOrUrl) throws SQLException {
        var tableName = "bench_" + Math.abs(pathOrUrl.hashCode()) + "_" + System.nanoTime();
        try (var stmt = connection.createStatement()) {
            stmt.execute("CREATE OR REPLACE TABLE \"%s\" AS SELECT * FROM read_json('%s', format = 'array')"
                    .formatted(tableName, pathOrUrl.replace("'", "''")));
            stmt.execute("DROP TABLE \"%s\"".formatted(tableName));
        }
    }

    private void ingestNdjson(String pathOrUrl) throws SQLException {
        var tableName = "bench_" + Math.abs(pathOrUrl.hashCode()) + "_" + System.nanoTime();
        try (var stmt = connection.createStatement()) {
            stmt.execute("CREATE OR REPLACE TABLE \"%s\" AS SELECT * FROM read_ndjson('%s')"
                    .formatted(tableName, pathOrUrl.replace("'", "''")));
            stmt.execute("DROP TABLE \"%s\"".formatted(tableName));
        }
    }

    private String writeJsonArray(int recordCount) throws IOException {
        var name = "bench_%d.json".formatted(recordCount);
        var path = tempDir.resolve(name);
        if (Files.exists(path)) {
            return name;
        }
        try (var writer = Files.newBufferedWriter(path, StandardCharsets.UTF_8)) {
            writer.write("[");
            for (int i = 0; i < recordCount; i++) {
                if (i > 0) {
                    writer.write(",");
                }
                writeRecord(writer, i);
            }
            writer.write("]");
        }
        return name;
    }

    private String writeNdjson(int recordCount) throws IOException {
        var name = "bench_%d.ndjson".formatted(recordCount);
        var path = tempDir.resolve(name);
        if (Files.exists(path)) {
            return name;
        }
        try (var writer = Files.newBufferedWriter(path, StandardCharsets.UTF_8)) {
            for (int i = 0; i < recordCount; i++) {
                writeRecord(writer, i);
                writer.write("\n");
            }
        }
        return name;
    }

    private static void writeRecord(java.io.Writer writer, int i) throws IOException {
        writer.write("{\"id\":");
        writer.write(Integer.toString(i));
        writer.write(",\"name\":\"name-");
        writer.write(Integer.toString(i));
        writer.write("\",\"age\":");
        writer.write(Integer.toString(20 + (i % 60)));
        writer.write("}");
    }

    private static long usedHeap() {
        var rt = Runtime.getRuntime();
        return rt.totalMemory() - rt.freeMemory();
    }

    private static long elapsedMs(long startNanos) {
        return (System.nanoTime() - startNanos) / 1_000_000;
    }

    private static String row(int records, String label, Result result, long bytes) {
        return "%-12d | %20s | %12d | %12.1f | %12d"
                .formatted(records, label, result.durationMs(), result.heapMb(), bytes);
    }

    private record Result(long durationMs, long heapDeltaBytes) {
        double heapMb() {
            return heapDeltaBytes / (1024.0 * 1024.0);
        }
    }
}
