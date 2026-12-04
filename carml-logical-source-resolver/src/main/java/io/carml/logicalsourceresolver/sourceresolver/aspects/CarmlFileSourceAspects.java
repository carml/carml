package io.carml.logicalsourceresolver.sourceresolver.aspects;

import static io.carml.logicalsourceresolver.sourceresolver.GetHttpUrl.toUrl;

import com.google.auto.service.AutoService;
import io.carml.model.FileSource;
import io.carml.model.Source;
import java.net.URL;
import java.nio.file.InvalidPathException;
import java.nio.file.Path;
import java.util.Optional;
import java.util.function.Function;
import java.util.regex.Pattern;

/**
 * Resolves a {@code carml:FileSource}, whose {@code carml:url} is a URL, an absolute file path, or a
 * relative file path. A relative path is resolved like an {@code rml:path} without a root: against a
 * configured base path or classpath base, or else the working directory.
 */
@AutoService(FileSourceAspects.class)
public class CarmlFileSourceAspects extends AbstractFileSourceAspects {

    /** A URL scheme of at least two characters, so a Windows drive letter is read as a path. */
    private static final Pattern URL_SCHEME = Pattern.compile("^[A-Za-z][A-Za-z0-9+.-]+:");

    @Override
    public int getPriority() {
        return 15;
    }

    @Override
    public boolean supportsSource(Source source) {
        return source instanceof FileSource;
    }

    @Override
    public Optional<Function<Source, Optional<URL>>> getUrl() {
        return Optional.of(source -> declaredUrl(source).flatMap(declared -> {
            if (hasUrlScheme(declared)) {
                return Optional.of(toUrl(declared, source));
            }
            return absolutePath(declared).map(path -> toUrl(path.toUri().toString(), source));
        }));
    }

    @Override
    public Optional<Function<Source, Optional<String>>> getPathString() {
        return Optional.of(source -> declaredUrl(source)
                .filter(declared -> !hasUrlScheme(declared))
                .filter(declared -> absolutePath(declared).isEmpty()));
    }

    private static Optional<String> declaredUrl(Source source) {
        return source instanceof FileSource fileSource ? Optional.ofNullable(fileSource.getUrl()) : Optional.empty();
    }

    private static boolean hasUrlScheme(String declared) {
        return URL_SCHEME.matcher(declared).find();
    }

    private static Optional<Path> absolutePath(String declared) {
        try {
            var path = Path.of(declared);
            return path.isAbsolute() ? Optional.of(path) : Optional.empty();
        } catch (InvalidPathException e) {
            return Optional.empty();
        }
    }
}
