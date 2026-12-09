// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster;

import com.sun.net.httpserver.Headers;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.io.OutputStream;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.Objects;

/**
 * The request shape every node HTTP route takes: exactly its path, {@code GET}, no request body, and (unless the
 * route reads parameters) no query at all, and never a fragment. Anything else is refused before the route's handler
 * runs: a method other than GET (HEAD included) is 405 with {@code Allow: GET}, another path is 404, a fragment, a
 * query or a body is 400. The JDK server matches a
 * context by path PREFIX ({@code /health} also matched {@code /healthz} and {@code /health/x}), so without this gate a
 * mistyped probe got an answer meant for another path.
 *
 * <p>One copy for every node endpoint: the members' and the replica's {@link NodeEndpoint}, and each engine's own
 * metrics servers ({@link #route}).</p>
 */
public final class ExactGet {

    /** Why a request is refused: the HTTP status and one line naming the reason. */
    public record Refusal(int status, String reason) {
        public Refusal {
            Objects.requireNonNull(reason, "reason");
        }
    }

    private ExactGet() {
    }

    /**
     * The refusal of a request to the route {@code path}, or {@code null} when it is accepted.
     *
     * @param method      the request method
     * @param uri         the request URI as received
     * @param headers     the request headers (a body is announced by {@code Content-Length} above 0 or any
     *                    {@code Transfer-Encoding})
     * @param path        the route's exact path
     * @param takesQuery  true only for a route that parses its own parameters (it must refuse an unknown one)
     */
    public static Refusal refusal(final String method, final URI uri, final Headers headers, final String path,
                                  final boolean takesQuery) {
        if (!"GET".equals(method)) {
            return new Refusal(405, "method " + method + " refused: " + path + " takes GET only");
        }
        final String rawPath = uri.getRawPath();
        if (!path.equals(rawPath)) {
            return new Refusal(404, "no route " + rawPath);
        }
        if (uri.getRawFragment() != null) {
            return new Refusal(400, "a fragment is refused: " + path + " takes the path only");
        }
        if (!takesQuery && uri.getRawQuery() != null) {
            return new Refusal(400, "a query string is refused: " + path + " takes no parameters");
        }
        if (headers != null) {
            if (headers.containsKey("Transfer-Encoding")) {
                return new Refusal(400, "a request body is refused: " + path + " takes none");
            }
            final String contentLength = headers.getFirst("Content-Length");
            if (contentLength != null && !"0".equals(contentLength.trim())) {
                return new Refusal(400, "a request body is refused: " + path + " takes none");
            }
        }
        return null;
    }

    /** {@link #refusal(String, URI, Headers, String, boolean)} for an exchange. */
    public static Refusal refusal(final HttpExchange exchange, final String path, final boolean takesQuery) {
        return refusal(exchange.getRequestMethod(), exchange.getRequestURI(), exchange.getRequestHeaders(), path,
                takesQuery);
    }

    /**
     * Registers {@code handler} at {@code path} behind the gate for a route without parameters: a refused request is
     * answered {@code text/plain} with the refusal line and never reaches the handler.
     */
    public static void route(final HttpServer server, final String path, final HttpHandler handler) {
        Objects.requireNonNull(handler, "handler");
        server.createContext(path, exchange -> {
            final Refusal refused = refusal(exchange, path, false);
            if (refused != null) {
                refuse(exchange, refused);
                return;
            }
            handler.handle(exchange);
        });
    }

    /** Answers a refusal as {@code text/plain}; a 405 carries {@code Allow: GET}. */
    public static void refuse(final HttpExchange exchange, final Refusal refused) throws IOException {
        final byte[] body = ("refused: " + refused.reason() + "\n").getBytes(StandardCharsets.UTF_8);
        try (exchange) {
            exchange.getResponseHeaders().set("Content-Type", "text/plain; charset=utf-8");
            exchange.getResponseHeaders().set("Cache-Control", "no-store");
            if (refused.status() == 405) {
                exchange.getResponseHeaders().set("Allow", "GET");
            }
            exchange.sendResponseHeaders(refused.status(), body.length);
            try (OutputStream out = exchange.getResponseBody()) {
                out.write(body);
            }
        }
    }
}
