// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * Every node route takes exactly its path and GET, with no body; /health, /ready and /metrics take no query. A refused
 * request never reaches the probe or the metrics supplier.
 */
public class ExactGetTest {

    private NodeEndpoint endpoint;
    private HttpClient client;
    private final AtomicInteger probes = new AtomicInteger();
    private final AtomicInteger scrapes = new AtomicInteger();
    private final AtomicInteger activity = new AtomicInteger();

    @Before
    public void start() throws Exception {
        endpoint = new NodeEndpoint(() -> {
            probes.incrementAndGet();
            return new NodeReadiness.Probe(true, true, "role=FOLLOWER");
        }, () -> {
            scrapes.incrementAndGet();
            return "x 1\n";
        }).jsonRoute("/activity", query -> {
            activity.incrementAndGet();
            return new NodeEndpoint.JsonReply(200, "{\"query\":\"" + query + "\"}");
        });
        endpoint.start(0);
        client = HttpClient.newHttpClient();
    }

    @After
    public void stop() {
        endpoint.stop();
        client.close();
    }

    private HttpResponse<String> send(final String method, final String path, final String body) throws Exception {
        final HttpRequest.BodyPublisher publisher = body == null ? HttpRequest.BodyPublishers.noBody()
                : HttpRequest.BodyPublishers.ofString(body);
        return client.send(HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + endpoint.port() + path))
                .timeout(Duration.ofSeconds(3)).method(method, publisher).build(), HttpResponse.BodyHandlers.ofString());
    }

    @Test
    public void theExactGetIsServed() throws Exception {
        assertEquals(200, send("GET", "/health", null).statusCode());
        assertEquals(200, send("GET", "/ready", null).statusCode());
        final HttpResponse<String> metrics = send("GET", "/metrics", null);
        assertEquals(200, metrics.statusCode());
        assertEquals("x 1\n", metrics.body());
        assertEquals(2, probes.get());
        assertEquals(1, scrapes.get());
    }

    @Test
    public void anotherPathUnderTheRouteIsNotFound() throws Exception {
        for (final String path : new String[] {"/healthz", "/health/", "/health/x", "/readyz", "/metrics/x",
                "/ready/../health"}) {
            final HttpResponse<String> r = send("GET", path, null);
            assertEquals(path + ": " + r.body(), 404, r.statusCode());
        }
        assertEquals("no probe for a refused path", 0, probes.get());
        assertEquals(0, scrapes.get());
    }

    @Test
    public void aQueryIsRefused() throws Exception {
        for (final String path : new String[] {"/health?verbose=1", "/ready?x", "/metrics?name=a"}) {
            final HttpResponse<String> r = send("GET", path, null);
            assertEquals(path + ": " + r.body(), 400, r.statusCode());
            assertTrue(r.body(), r.body().contains("query string is refused"));
        }
        // A bare '?' is a query too; sent on a raw socket (an HTTP client may drop it before the request line).
        assertEquals("HTTP/1.1 400 Bad Request", rawStatusLine("GET /health? HTTP/1.1"));
        assertEquals("HTTP/1.1 400 Bad Request", rawStatusLine("GET /metrics? HTTP/1.1"));
        assertEquals(0, probes.get());
        assertEquals(0, scrapes.get());
    }

    /** A request target with a fragment is refused on every route, the query-taking one too; HEAD stays 405. */
    @Test
    public void aFragmentIsRefused() throws Exception {
        for (final String target : new String[] {"/health#x", "/ready#", "/metrics#a", "/activity#x",
                "/activity?after=3#x"}) {
            assertEquals(target, "HTTP/1.1 400 Bad Request", rawStatusLine("GET " + target + " HTTP/1.1"));
        }
        assertEquals("HTTP/1.1 405 Method Not Allowed", rawStatusLine("HEAD /health#x HTTP/1.1"));
        assertEquals(0, probes.get());
        assertEquals(0, scrapes.get());
        assertEquals(0, activity.get());
        assertEquals("a fragment is refused: /health takes the path only",
                ExactGet.refusal("GET", URI.create("/health#x"), null, "/health", false).reason());
        assertEquals(400, ExactGet.refusal("GET", URI.create("/a?x=1#f"), null, "/a", true).status());
        assertEquals(405, ExactGet.refusal("HEAD", URI.create("/health#x"), null, "/health", false).status());
    }

    private String rawStatusLine(final String requestLine) throws Exception {
        try (java.net.Socket socket = new java.net.Socket("127.0.0.1", endpoint.port())) {
            socket.setSoTimeout(3000);
            socket.getOutputStream().write((requestLine + "\r\nHost: x\r\nConnection: close\r\n\r\n")
                    .getBytes(java.nio.charset.StandardCharsets.US_ASCII));
            return new java.io.BufferedReader(new java.io.InputStreamReader(socket.getInputStream(),
                    java.nio.charset.StandardCharsets.US_ASCII)).readLine();
        }
    }

    @Test
    public void anotherMethodIsRefusedWithAllow() throws Exception {
        for (final String method : new String[] {"POST", "PUT", "DELETE", "HEAD", "OPTIONS"}) {
            for (final String path : new String[] {"/health", "/ready", "/metrics", "/activity"}) {
                final HttpResponse<String> r = send(method, path, null);
                assertEquals(method + " " + path, 405, r.statusCode());
                assertEquals(method + " " + path, "GET", r.headers().firstValue("Allow").orElse(""));
            }
        }
        assertEquals(0, probes.get());
        assertEquals(0, scrapes.get());
        assertEquals(0, activity.get());
    }

    @Test
    public void aBodyIsRefused() throws Exception {
        for (final String path : new String[] {"/health", "/ready", "/metrics", "/activity"}) {
            final HttpResponse<String> r = send("GET", path, "{}");
            assertEquals(path + ": " + r.body(), 400, r.statusCode());
        }
        assertEquals(0, probes.get());
        assertEquals(0, scrapes.get());
        assertEquals(0, activity.get());
    }

    @Test
    public void aJsonRouteGetsItsQueryAndAnExactPath() throws Exception {
        final HttpResponse<String> r = send("GET", "/activity?after=3", null);
        assertEquals(200, r.statusCode());
        assertEquals("{\"query\":\"after=3\"}", r.body());
        assertEquals(404, send("GET", "/activity/x", null).statusCode());
        assertEquals(404, send("GET", "/activityx", null).statusCode());
        assertEquals(1, activity.get());
    }

    @Test
    public void theRefusalRulesInIsolation() {
        final URI exact = URI.create("/health");
        assertEquals(null, ExactGet.refusal("GET", exact, null, "/health", false));
        assertEquals(405, ExactGet.refusal("get", exact, null, "/health", false).status());
        assertEquals(404, ExactGet.refusal("GET", URI.create("/%68ealth"), null, "/health", false).status());
        assertEquals(400, ExactGet.refusal("GET", URI.create("/health?"), null, "/health", false).status());
        assertEquals(null, ExactGet.refusal("GET", URI.create("/a?x=1"), null, "/a", true));
        final com.sun.net.httpserver.Headers zero = new com.sun.net.httpserver.Headers();
        zero.add("Content-Length", "0");
        assertEquals(null, ExactGet.refusal("GET", exact, zero, "/health", false));
        final com.sun.net.httpserver.Headers chunked = new com.sun.net.httpserver.Headers();
        chunked.add("Transfer-Encoding", "chunked");
        assertEquals(400, ExactGet.refusal("GET", exact, chunked, "/health", false).status());
    }
}
