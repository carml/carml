package io.carml.logicalsourceresolver.sourceresolver;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;

import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class GetHttpUrlTest {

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
    void apply_smallPayload_returnsExactBytes() throws IOException, URISyntaxException {
        var payload = "hello world".getBytes(StandardCharsets.UTF_8);
        server.createContext("/hello", exchange -> {
            exchange.sendResponseHeaders(200, payload.length);
            try (OutputStream out = exchange.getResponseBody()) {
                out.write(payload);
            }
        });

        try (var inputStream = GetHttpUrl.getInstance()
                .apply(serverUrl.toURI().resolve("/hello").toURL())
                .block()) {
            assertThat(inputStream, is(notNullValue()));
            assertThat(inputStream.readAllBytes(), is(equalTo(payload)));
        }
    }
}
