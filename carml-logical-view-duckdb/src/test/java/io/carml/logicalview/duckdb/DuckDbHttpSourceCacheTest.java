package io.carml.logicalview.duckdb;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.is;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.carml.logicalsourceresolver.sourceresolver.SourceResolverException;
import io.carml.model.Source;
import io.carml.model.impl.CarmlDcatDistribution;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import java.util.stream.IntStream;
import org.eclipse.rdf4j.model.IRI;
import org.eclipse.rdf4j.model.impl.SimpleValueFactory;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.Mockito;
import reactor.core.publisher.Mono;

class DuckDbHttpSourceCacheTest {

    private static final IRI DOWNLOAD_URL = SimpleValueFactory.getInstance().createIRI("https://example.com/data.json");

    private static final byte[] PAYLOAD = "[{\"id\":1}]".getBytes(StandardCharsets.UTF_8);

    @TempDir
    Path tempDir;

    private Path cacheDir;

    @BeforeEach
    void beforeEach() throws IOException {
        cacheDir = Files.createDirectory(tempDir.resolve("cache"));
    }

    @Test
    void getOrFetchPath_dcatSource_fetchesAndReturnsLocalPath() throws IOException {
        var fetchCount = new AtomicInteger();
        try (var cache = new DuckDbHttpSourceCache(cacheDir, recordingFetcher(fetchCount))) {
            var result = cache.getOrFetchPath(dcatSource(DOWNLOAD_URL));

            assertThat(result.isPresent(), is(true));
            assertThat(fetchCount.get(), is(1));
            assertThat(Files.readAllBytes(result.orElseThrow()), is(PAYLOAD));
            assertThat(cache.size(), is(1));
        }
    }

    @Test
    void getOrFetchPath_sameUrlTwice_returnsSamePathAndFetchesOnce() {
        var fetchCount = new AtomicInteger();
        try (var cache = new DuckDbHttpSourceCache(cacheDir, recordingFetcher(fetchCount))) {
            var first = cache.getOrFetchPath(dcatSource(DOWNLOAD_URL)).orElseThrow();
            var second = cache.getOrFetchPath(dcatSource(DOWNLOAD_URL)).orElseThrow();

            assertThat(first, is(second));
            assertThat(fetchCount.get(), is(1));
            assertThat(cache.size(), is(1));
        }
    }

    @Test
    void getOrFetchPath_concurrentSameUrl_fetchesOnce() {
        var concurrency = 8;
        // Latch makes a broken per-key lock manifest as multiple fetches; sleep-based barriers race on slow CI.
        var allEntered = new CountDownLatch(concurrency);
        var fetchCount = new AtomicInteger();
        Function<Source, Optional<Mono<InputStream>>> fetcher = source -> {
            try {
                if (!allEntered.await(5, TimeUnit.SECONDS)) {
                    throw new AssertionError("threads did not all reach the barrier within 5 s");
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError("interrupted while waiting for the barrier", e);
            }
            fetchCount.incrementAndGet();
            return Optional.of(Mono.just(new ByteArrayInputStream(PAYLOAD)));
        };

        var executor = Executors.newFixedThreadPool(concurrency);
        try (var cache = new DuckDbHttpSourceCache(cacheDir, fetcher)) {
            var futures = IntStream.range(0, concurrency)
                    .mapToObj(i -> CompletableFuture.supplyAsync(
                            () -> {
                                allEntered.countDown();
                                return cache.getOrFetchPath(dcatSource(DOWNLOAD_URL))
                                        .orElseThrow();
                            },
                            executor))
                    .toList();
            var paths = futures.stream().map(CompletableFuture::join).toList();

            assertThat(fetchCount.get(), is(1));
            assertThat(cache.size(), is(1));
            assertThat(paths, hasSize(concurrency));
            assertThat(paths.stream().distinct().toList(), hasSize(1));
        } finally {
            shutdown(executor);
        }
    }

    @Test
    void getOrFetchPath_sourceWithNoSupportingAspect_returnsEmpty() {
        var fetchCount = new AtomicInteger();
        try (var cache = new DuckDbHttpSourceCache(cacheDir, recordingFetcher(fetchCount))) {
            var result = cache.getOrFetchPath(Mockito.mock(Source.class));

            assertThat(result.isPresent(), is(false));
            assertThat(fetchCount.get(), is(0));
            assertThat(cache.size(), is(0));
        }
    }

    @Test
    void getOrFetchPath_dcatSourceWithoutDownloadUrl_returnsEmpty() {
        var fetchCount = new AtomicInteger();
        try (var cache = new DuckDbHttpSourceCache(cacheDir, recordingFetcher(fetchCount))) {
            var result = cache.getOrFetchPath(CarmlDcatDistribution.builder().build());

            assertThat(result.isPresent(), is(false));
            assertThat(fetchCount.get(), is(0));
            assertThat(cache.size(), is(0));
        }
    }

    @Test
    void getOrFetchPath_fetchFails_propagatesAndDoesNotCache() {
        Function<Source, Optional<Mono<InputStream>>> failingFetcher = source -> {
            throw new SourceResolverException("network down");
        };
        var source = dcatSource(DOWNLOAD_URL);
        try (var cache = new DuckDbHttpSourceCache(cacheDir, failingFetcher)) {
            var exception = assertThrows(SourceResolverException.class, () -> cache.getOrFetchPath(source));
            assertThat(exception.getMessage(), containsString("network down"));
            assertThat(cache.size(), is(0));
        }
    }

    @Test
    void getOrFetchPath_streamReadFails_throwsSourceResolverExceptionAndDoesNotCache() {
        Function<Source, Optional<Mono<InputStream>>> failingStreamFetcher =
                source -> Optional.of(Mono.just(new InputStream() {
                    @Override
                    public int read() throws IOException {
                        throw new IOException("simulated read failure");
                    }
                }));
        var source = dcatSource(DOWNLOAD_URL);
        try (var cache = new DuckDbHttpSourceCache(cacheDir, failingStreamFetcher)) {
            var exception = assertThrows(SourceResolverException.class, () -> cache.getOrFetchPath(source));
            assertThat(exception.getMessage(), containsString("produced no content"));
            assertThat(cache.size(), is(0));
            // A retry must repeat the fetch — null returns from computeIfAbsent must not poison.
            var retry = assertThrows(SourceResolverException.class, () -> cache.getOrFetchPath(source));
            assertThat(retry.getMessage(), containsString("produced no content"));
        }
    }

    @Test
    void getOrFetchPath_resolverDeclines_throwsSourceResolverException() {
        Function<Source, Optional<Mono<InputStream>>> decliningFetcher = source -> Optional.empty();
        var source = dcatSource(DOWNLOAD_URL);
        try (var cache = new DuckDbHttpSourceCache(cacheDir, decliningFetcher)) {
            var exception = assertThrows(SourceResolverException.class, () -> cache.getOrFetchPath(source));
            assertThat(exception.getMessage(), containsString("produced no content"));
            assertThat(cache.size(), is(0));
        }
    }

    @Test
    void getOrFetchPath_jsonExtensionFromUrl_appliedToFetchedFile() {
        var fetchCount = new AtomicInteger();
        try (var cache = new DuckDbHttpSourceCache(cacheDir, recordingFetcher(fetchCount))) {
            var result = cache.getOrFetchPath(dcatSource(DOWNLOAD_URL)).orElseThrow();

            assertThat(result.getFileName().toString().endsWith(".json"), is(true));
        }
    }

    @Test
    void getOrFetchPath_urlWithoutExtension_usesDefaultExtension() {
        var noExtensionUrl = SimpleValueFactory.getInstance().createIRI("https://example.com/dataset");
        var fetchCount = new AtomicInteger();
        try (var cache = new DuckDbHttpSourceCache(cacheDir, recordingFetcher(fetchCount))) {
            var result = cache.getOrFetchPath(dcatSource(noExtensionUrl)).orElseThrow();

            assertThat(result.getFileName().toString().endsWith(".bin"), is(true));
        }
    }

    @Test
    void close_deletesAllFetchedFiles() throws IOException {
        var fetchCount = new AtomicInteger();
        Path fetchedPath;
        try (var cache = new DuckDbHttpSourceCache(cacheDir, recordingFetcher(fetchCount))) {
            fetchedPath = cache.getOrFetchPath(dcatSource(DOWNLOAD_URL)).orElseThrow();
            assertThat(Files.exists(fetchedPath), is(true));
        }

        assertThat(Files.exists(fetchedPath), is(false));
        try (var stream = Files.list(cacheDir)) {
            assertThat(stream.toList(), is(empty()));
        }
    }

    private static Function<Source, Optional<Mono<InputStream>>> recordingFetcher(AtomicInteger counter) {
        return source -> {
            counter.incrementAndGet();
            return Optional.of(Mono.just(new ByteArrayInputStream(PAYLOAD)));
        };
    }

    private static CarmlDcatDistribution dcatSource(IRI downloadUrl) {
        return CarmlDcatDistribution.builder().downloadUrl(downloadUrl).build();
    }

    private static void shutdown(ExecutorService executor) {
        executor.shutdown();
        try {
            if (!executor.awaitTermination(5, TimeUnit.SECONDS)) {
                executor.shutdownNow();
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            executor.shutdownNow();
        }
    }
}
