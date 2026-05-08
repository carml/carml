package io.carml.logicalsourceresolver.sourceresolver;

import static io.carml.util.LogUtil.exception;

import io.carml.model.Source;
import java.io.InputStream;
import java.net.MalformedURLException;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.URL;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse.BodyHandlers;
import java.util.function.Function;
import lombok.NoArgsConstructor;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

@NoArgsConstructor(staticName = "getInstance")
public class GetHttpUrl implements Function<URL, Mono<InputStream>> {

    private static final HttpClient HTTP_CLIENT =
            HttpClient.newBuilder().followRedirects(HttpClient.Redirect.NORMAL).build();

    public static URL toUrl(String urlString) {
        return toUrl(urlString, null);
    }

    public static URL toUrl(String urlString, Source source) {
        String errorMessage = source != null
                ? String.format("Encountered malformed URL %s for source%n%s", urlString, exception(source))
                : String.format("Encountered malformed URL %s", urlString);
        return toUrlWithErrorMessage(urlString, errorMessage);
    }

    private static URL toUrlWithErrorMessage(String urlString, String errorMessage) {
        try {
            return new URI(urlString).toURL();
        } catch (URISyntaxException | MalformedURLException | IllegalArgumentException e) {
            throw new SourceResolverException(errorMessage, e);
        }
    }

    @Override
    public Mono<InputStream> apply(URL url) {
        URI uri;
        try {
            uri = url.toURI();
        } catch (URISyntaxException uriSyntaxException) {
            throw new SourceResolverException("Encountered invalid URI %s".formatted(url), uriSyntaxException);
        }
        // BodyHandlers.ofInputStream() returns once response headers are read; the body streams as
        // the InputStream is consumed. Downstream parsers see bytes as they arrive. send() is
        // blocking, so we wrap in fromCallable + boundedElastic to keep this off whichever thread
        // subscribes.
        var request = HttpRequest.newBuilder(uri).GET().build();
        return Mono.fromCallable(() ->
                        HTTP_CLIENT.send(request, BodyHandlers.ofInputStream()).body())
                .subscribeOn(Schedulers.boundedElastic())
                .onErrorMap(throwable -> {
                    if (throwable instanceof InterruptedException) {
                        Thread.currentThread().interrupt();
                    }
                    return new SourceResolverException("Failed to get URL %s".formatted(url), throwable);
                });
    }
}
