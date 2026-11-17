package io.carml.logicalview.duckdb;

import io.carml.logicalsourceresolver.sourceresolver.SourcePathResolver;
import io.carml.logicalsourceresolver.sourceresolver.SourceResolverException;
import io.carml.logicalsourceresolver.sourceresolver.aspects.FileSourceAspects;
import io.carml.model.FilePath;
import io.carml.model.FileSource;
import io.carml.model.Mapping;
import io.carml.model.Source;
import io.carml.vocab.Rdf;
import java.nio.file.InvalidPathException;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;
import java.util.ServiceLoader;
import java.util.Set;
import java.util.regex.Pattern;
import lombok.AccessLevel;
import lombok.NoArgsConstructor;
import lombok.extern.slf4j.Slf4j;

/**
 * Resolves the formulation-agnostic file-source shapes ({@link FilePath} and {@link FileSource})
 * to their effective DuckDB path or URL. Reference-formulation-specific source types (e.g.
 * {@code csvw:Table}) are handled by the matching {@link DuckDbSourceHandler} via
 * {@link DuckDbSourceHandler#resolveFilePath(io.carml.model.LogicalSource, Mapping)} so this util
 * stays free of formulation-specific knowledge.
 *
 * <p>URL-resolvable sources (e.g. {@code dcat:Distribution}) are recognized via the
 * {@link FileSourceAspects} SPI and resolved through the active {@link DuckDbHttpSourceCache} so
 * the existing local-file pipeline (and its NDJSON streaming optimization) takes over for the
 * fetched copy.
 */
@Slf4j
@NoArgsConstructor(access = AccessLevel.PRIVATE)
final class DuckDbFileSourceUtils {

    private static final Set<String> PARQUET_EXTENSIONS = Set.of(".parquet", ".parq");

    // Two or more characters before the colon, so a Windows drive letter is not read as a scheme.
    private static final Pattern URL_SCHEME = Pattern.compile("^[A-Za-z][A-Za-z0-9+.-]+:");

    // Sorted by ascending priority so multi-aspect dispatch is deterministic.
    private static final List<FileSourceAspects> ASPECTS = ServiceLoader.load(FileSourceAspects.class).stream()
            .map(ServiceLoader.Provider::get)
            .sorted(Comparator.comparingInt(FileSourceAspects::getPriority))
            .toList();

    static List<FileSourceAspects> aspects() {
        return ASPECTS;
    }

    /**
     * Resolves the file path or URL string for {@code source}, delegating anchor-resolution
     * semantics to {@link SourcePathResolver#resolveAnchored} for {@link FilePath} sources so the
     * DuckDB and reactive evaluators reach identical effective paths for the same mapping
     * declaration. {@link FileSource} URLs are returned verbatim.
     *
     * <p>When a {@link FilePath} anchors against the mapping directory but no {@link Mapping} is
     * bound — for instance because the caller is the introspector or a test harness that wired
     * the DuckDB factory without a mapping reference — the resolver falls back to the raw
     * declared path and emits a one-time DEBUG line per source. DuckDB's {@code file_search_path}
     * or the JVM working directory then takes over, matching the legacy DuckDB behavior where
     * the string was passed through verbatim; test fixtures and CLI invocations that rely on
     * {@code file_search_path} resolution keep working.
     *
     * @param source the source to resolve; must be a {@link FilePath} or {@link FileSource}
     * @param mapping the active mapping context, used when {@code source} anchors against
     *     {@code rml:MappingDirectory}; may be {@code null}
     * @return absolute filesystem path string for {@link FilePath} whose anchor could be applied,
     *     the raw declared path when the anchor could not be applied, or the verbatim URL string
     *     for {@link FileSource}
     * @throws IllegalArgumentException if {@code source} is {@code null}, has no path / URL, or
     *     is of any unsupported type. Reference-formulation-specific sources (e.g. {@code
     *     csvw:Table}) are unsupported here; route them through the matching
     *     {@link DuckDbSourceHandler}.
     */
    static String resolveFilePath(Source source, Mapping mapping) {
        if (source == null) {
            throw new IllegalArgumentException("LogicalSource has no source defined");
        }

        if (source instanceof FileSource fileSource) {
            var url = fileSource.getUrl();
            if (url == null || url.isBlank()) {
                throw new IllegalArgumentException("FileSource has no URL defined");
            }
            return anchorToFileBasePath(url);
        }

        if (source instanceof FilePath filePath) {
            return anchorToFileBasePath(resolveFilePath(filePath, mapping));
        }

        var fetchedPath = tryFetchUrlResolvableSource(source);
        if (fetchedPath != null) {
            return fetchedPath;
        }

        throw new IllegalArgumentException("Unsupported source type for formulation-agnostic file resolution: %s"
                .formatted(source.getClass().getName()));
    }

    private static String resolveFilePath(FilePath filePath, Mapping mapping) {
        var declaredPath = filePath.getPath();
        if (isRelativeUnderFileBasePath(declaredPath)) {
            return anchorToFileBasePath(declaredPath);
        }
        try {
            return SourcePathResolver.resolveAnchored(filePath, mapping);
        } catch (SourceResolverException sourceResolverException) {
            // Anchor resolution requires a Mapping context that is not available here. Fall back
            // to the raw declared path so DuckDB's file_search_path (or CWD) decides where to
            // look — the historical DuckDB behavior pre-dating anchored resolution. The DEBUG
            // line keeps the missing-mapping case observable without spamming production logs.
            var pathString = filePath.getPath();
            if (pathString != null && !pathString.isBlank()) {
                LOG.debug(
                        "FilePath source <{}> declares rml:root rml:MappingDirectory but no mapping context"
                                + " was supplied; falling back to raw rml:path \"{}\" for DuckDB to resolve.",
                        filePath.getResourceName(),
                        pathString);
                return pathString;
            }

            throw sourceResolverException;
        }
    }

    /**
     * Whether {@code path} resolves against the bound file base path. That base path takes the place
     * of {@code rml:root}, as it does in the reactive resolver, so it is checked before any anchor.
     */
    static boolean isRelativeUnderFileBasePath(String path) {
        if (path == null || path.isBlank() || DuckDbViewCompiler.currentFileBasePath() == null) {
            return false;
        }
        if (URL_SCHEME.matcher(path).find()) {
            return false;
        }
        try {
            return !Path.of(path).isAbsolute();
        } catch (InvalidPathException invalidPathException) {
            return false;
        }
    }

    /**
     * Makes a relative path absolute against the file base path bound for the current compilation.
     * URLs, absolute paths, and paths compiled without a base path are returned as they are.
     */
    static String anchorToFileBasePath(String path) {
        var fileBasePath = DuckDbViewCompiler.currentFileBasePath();
        if (fileBasePath == null || URL_SCHEME.matcher(path).find()) {
            return path;
        }
        try {
            return fileBasePath.toAbsolutePath().resolve(path).normalize().toString();
        } catch (InvalidPathException invalidPathException) {
            return path;
        }
    }

    @SuppressWarnings("resource") // Borrowed reference; cache lifetime owned by the factory.
    private static String tryFetchUrlResolvableSource(Source source) {
        var httpCache = DuckDbViewCompiler.currentHttpSourceCache();
        if (httpCache == null) {
            return null;
        }
        return httpCache
                .getOrFetchPath(source)
                .map(path -> path.toAbsolutePath().toString())
                .orElse(null);
    }

    /** Whether {@link #resolveFilePath(Source, Mapping)} can produce a path for {@code source} without fetching. */
    static boolean canResolve(Source source) {
        if (source instanceof FilePath || source instanceof FileSource) {
            return true;
        }
        return ASPECTS.stream()
                .anyMatch(aspects -> aspects.supportsSource(source)
                        && aspects.getUrl()
                                .flatMap(urlFn -> urlFn.apply(source))
                                .isPresent());
    }

    /**
     * Whether DuckDB reads the source's bytes as the source declares them: UTF-8, and uncompressed or,
     * where the reader takes it, gzip. Anything else is left to an evaluator that decompresses and
     * decodes it.
     *
     * @param gzipReadable whether the reader for this source's formulation decompresses gzip
     */
    static boolean isReadableAsDeclared(Source source, boolean gzipReadable) {
        var encoding = source.getEncoding();
        if (encoding != null && !encoding.equals(Rdf.Rml.UTF_8)) {
            return false;
        }
        var compression = source.getCompression();
        return compression == null
                || compression.equals(Rdf.Rml.none)
                || (gzipReadable && compression.equals(Rdf.Rml.gzip));
    }

    /**
     * Checks whether the given file path points to a Parquet file based on its extension.
     *
     * @param filePath the file path to check
     * @return {@code true} if the file has a Parquet extension ({@code .parquet} or {@code .parq})
     */
    static boolean isParquetFile(String filePath) {
        var lowerPath = filePath.toLowerCase(Locale.ROOT);
        return PARQUET_EXTENSIONS.stream().anyMatch(lowerPath::endsWith);
    }
}
