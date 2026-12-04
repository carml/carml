package io.carml.logicalview.duckdb;

import io.carml.logicalsourceresolver.ResolvedSource;
import io.carml.logicalsourceresolver.sourceresolver.FileResolver;
import io.carml.logicalsourceresolver.sourceresolver.SourceResolverException;
import io.carml.model.Source;
import java.io.IOException;
import java.io.InputStream;
import java.net.URL;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.Locale;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import lombok.extern.slf4j.Slf4j;
import reactor.core.publisher.Mono;

/**
 * Fetches URL-resolvable {@link Source}s (e.g. {@code dcat:Distribution}) to local temp files so
 * the existing local-file DuckDB pipeline (and its {@link JsonNdjsonTranscodeCache} NDJSON
 * streaming hatch) takes over for the fetched copy. {@code read_json_auto} over DuckDB's
 * {@code httpfs} cannot stream non-NDJSON documents, and the transcode hatch declines remote URLs,
 * so reading directly via {@code httpfs} would forfeit streaming and balloon heap.
 *
 * <p>Aspect orchestration and the fetch itself are delegated to a default-built {@link FileResolver}
 * — the same pipeline the reactive evaluator consumes. URL extraction for cache keying re-uses the
 * shared aspects list at {@link DuckDbFileSourceUtils#aspects()}.
 *
 * <p>Fetch concurrency is unbounded — consistent with {@link JsonNdjsonTranscodeCache}. Revisit if
 * a benchmark hot path makes that an issue.
 */
@Slf4j
public final class DuckDbHttpSourceCache implements AutoCloseable {

    private static final String FETCH_PREFIX = "__carml_http_";

    private static final String DEFAULT_EXTENSION = ".bin";

    private final Path cacheDir;

    private final Function<Source, Optional<Mono<InputStream>>> fetcher;

    private final ConcurrentHashMap<String, Path> cache = new ConcurrentHashMap<>();

    private final AtomicInteger counter = new AtomicInteger(0);

    public DuckDbHttpSourceCache(Path cacheDir) {
        this(cacheDir, fileResolverFetcher(FileResolver.builder().build()));
    }

    DuckDbHttpSourceCache(Path cacheDir, Function<Source, Optional<Mono<InputStream>>> fetcher) {
        if (cacheDir == null) {
            throw new IllegalArgumentException("cacheDir must not be null");
        }
        if (fetcher == null) {
            throw new IllegalArgumentException("fetcher must not be null");
        }
        this.cacheDir = cacheDir;
        this.fetcher = fetcher;
    }

    /**
     * Returns the local path for {@code source} when at least one registered aspect resolves it to
     * a URL, fetching on first encounter and serving the cached path thereafter. Empty when no
     * aspect produces a URL.
     *
     * @throws SourceResolverException if the fetch is attempted but produces no content (I/O write
     *     error, empty stream, unresolvable URL)
     */
    public Optional<Path> getOrFetchPath(Source source) {
        var url = extractUrl(source);
        if (url.isEmpty()) {
            return Optional.empty();
        }
        var key = url.orElseThrow().toExternalForm();
        var resolved = cache.computeIfAbsent(key, k -> fetchToCache(source, url.orElseThrow()));
        if (resolved == null) {
            throw new SourceResolverException("HTTP source fetch produced no content for URL [%s]".formatted(key));
        }
        return Optional.of(resolved);
    }

    private static Optional<URL> extractUrl(Source source) {
        return DuckDbFileSourceUtils.aspects().stream()
                .filter(aspects -> aspects.supportsSource(source))
                .map(aspects -> aspects.getUrl().flatMap(urlFn -> urlFn.apply(source)))
                .flatMap(Optional::stream)
                .findFirst();
    }

    private Path fetchToCache(Source source, URL url) {
        var resolved = fetcher.apply(source);
        if (resolved.isEmpty()) {
            LOG.warn("FileResolver did not resolve source for URL [{}]", url);
            return null;
        }
        var target = nextOutputPath(url);
        if (!ensureCacheDirectory(target)) {
            return null;
        }
        // Stage to .part + atomic rename so a reader (or close() racing with a fetch) never
        // observes a partially written file at `target`.
        var partial = target.resolveSibling(target.getFileName().toString() + ".part");
        try (var inputStream = resolved.orElseThrow().block()) {
            if (inputStream == null) {
                LOG.warn("HTTP fetch produced no content for URL [{}]", url);
                return null;
            }
            Files.copy(inputStream, partial, StandardCopyOption.REPLACE_EXISTING);
            atomicMoveOrFallback(partial, target);
            LOG.debug("Fetched HTTP source URL [{}] -> [{}]", url, target);
            return target;
        } catch (IOException e) {
            LOG.warn("Failed to write fetched content for URL [{}] to [{}]", url, target, e);
            deletePartialOutput(partial);
            return null;
        } catch (RuntimeException e) {
            deletePartialOutput(partial);
            throw e;
        }
    }

    private static void atomicMoveOrFallback(Path source, Path target) throws IOException {
        try {
            Files.move(source, target, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        } catch (AtomicMoveNotSupportedException e) {
            // Same-directory move usually atomic; overlayfs / tmpfs in some containers is not.
            LOG.debug("Atomic move from [{}] to [{}] not supported, falling back to non-atomic", source, target);
            Files.move(source, target, StandardCopyOption.REPLACE_EXISTING);
        }
    }

    private Path nextOutputPath(URL url) {
        var extension = extractExtension(url);
        var name = "%s%d%s".formatted(FETCH_PREFIX, counter.getAndIncrement(), extension);
        return cacheDir.resolve(name);
    }

    /**
     * Best-effort extension carried over from the URL so {@link DuckDbFileSourceUtils#isParquetFile}
     * and other sniffers keep working; falls back to {@value #DEFAULT_EXTENSION} when ambiguous.
     */
    private static String extractExtension(URL url) {
        var path = url.getPath();
        if (path == null || path.isEmpty()) {
            return DEFAULT_EXTENSION;
        }
        var lastSlash = path.lastIndexOf('/');
        var lastSegment = lastSlash < 0 ? path : path.substring(lastSlash + 1);
        var dot = lastSegment.lastIndexOf('.');
        if (dot <= 0 || dot == lastSegment.length() - 1) {
            return DEFAULT_EXTENSION;
        }
        var ext = lastSegment.substring(dot).toLowerCase(Locale.ROOT);
        if (ext.chars().anyMatch(c -> !(Character.isLetterOrDigit(c) || c == '.'))) {
            return DEFAULT_EXTENSION;
        }
        return ext;
    }

    private static boolean ensureCacheDirectory(Path target) {
        try {
            Files.createDirectories(target.getParent() == null ? target : target.getParent());
            return true;
        } catch (IOException e) {
            LOG.warn("Failed to ensure HTTP source cache directory exists for [{}]", target, e);
            return false;
        }
    }

    private static void deletePartialOutput(Path target) {
        try {
            Files.deleteIfExists(target);
        } catch (IOException e) {
            LOG.warn("Failed to delete partial fetched file [{}]", target, e);
        }
    }

    private static Function<Source, Optional<Mono<InputStream>>> fileResolverFetcher(FileResolver fileResolver) {
        return source -> fileResolver.apply(source).flatMap(ResolvedSource::getResolved);
    }

    int size() {
        return cache.size();
    }

    @Override
    public void close() {
        for (var path : cache.values()) {
            try {
                Files.deleteIfExists(path);
            } catch (IOException e) {
                LOG.warn("Failed to delete fetched HTTP source file [{}]", path, e);
            }
        }
        cache.clear();
        // Directory owned by the factory; deleting here would race with sibling temp files.
    }
}
