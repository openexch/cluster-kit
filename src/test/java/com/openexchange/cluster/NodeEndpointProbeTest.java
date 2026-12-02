// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster;

import org.junit.After;
import org.junit.Test;

import java.io.IOException;
import java.io.InputStream;
import java.net.HttpURLConnection;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/** The probe-supplier constructor serves /health, /ready, /metrics from one probe per request. */
public class NodeEndpointProbeTest {

    private NodeEndpoint endpoint;

    @After
    public void stop() {
        if (endpoint != null) {
            endpoint.stop();
        }
    }

    public record Response(int status, String body) {
    }

    public static Response get(final int port, final String path) throws IOException {
        final HttpURLConnection c = (HttpURLConnection)URI.create("http://127.0.0.1:" + port + path).toURL()
                .openConnection();
        final int status = c.getResponseCode();
        try (InputStream in = status >= 400 ? c.getErrorStream() : c.getInputStream()) {
            return new Response(status, new String(in.readAllBytes(), StandardCharsets.UTF_8));
        }
    }

    @Test
    public void theProbeSupplierDecidesStatusAndBody() throws IOException {
        final AtomicReference<NodeReadiness.Probe> probe = new AtomicReference<>(
                new NodeReadiness.Probe(true, false, "role=REPLICA recovery=bootstrap: waiting for log recording"));
        final AtomicInteger calls = new AtomicInteger();
        endpoint = new NodeEndpoint(() -> {
            calls.incrementAndGet();
            return probe.get();
        }, () -> "shadow_replica_fenced 0\n");
        endpoint.start(0);
        final int port = endpoint.port();
        assertTrue("bound port " + port, port > 0);

        Response r = get(port, "/ready");
        assertEquals("not ready must be 503", 503, r.status());
        assertTrue(r.body(), r.body().contains("bootstrap: waiting for log recording"));
        assertEquals(200, get(port, "/health").status());

        probe.set(new NodeReadiness.Probe(true, true, "role=REPLICA recovery=ready"));
        r = get(port, "/ready");
        assertEquals(200, r.status());
        assertTrue(r.body(), r.body().contains("recovery=ready"));

        probe.set(new NodeReadiness.Probe(false, false, "role=REPLICA recovery=fenced:boom"));
        assertEquals("not live must be 503", 503, get(port, "/health").status());
        r = get(port, "/ready");
        assertEquals(503, r.status());
        assertTrue(r.body(), r.body().contains("fenced:boom"));

        r = get(port, "/metrics");
        assertEquals(200, r.status());
        assertEquals("shadow_replica_fenced 0\n", r.body());
        assertEquals("one probe call per /health or /ready request", 5, calls.get());
    }

    @Test
    public void aJsonRouteGetsTheRawQueryAndAnswersJson() throws IOException {
        final AtomicReference<String> query = new AtomicReference<>();
        endpoint = new NodeEndpoint(() -> new NodeReadiness.Probe(true, true, "role=REPLICA"), () -> "m 1\n")
                .jsonRoute("/activity", q -> {
                    query.set(q);
                    return "boom".equals(q) ? new NodeEndpoint.JsonReply(400, "{\"error\":\"no\"}")
                            : new NodeEndpoint.JsonReply(200, "{\"events\":[]}");
                });
        endpoint.start(0);
        final int port = endpoint.port();
        Response r = get(port, "/activity?after=3&limit=10");
        assertEquals(200, r.status());
        assertEquals("{\"events\":[]}", r.body());
        assertEquals("after=3&limit=10", query.get());
        r = get(port, "/activity");
        assertEquals(200, r.status());
        assertEquals(null, query.get());
        assertEquals(400, get(port, "/activity?boom").status());
        assertEquals("a sub-path is not the route", 404, get(port, "/activity/x").status());
        assertEquals("the other paths are unchanged", 200, get(port, "/ready").status());
        final HttpURLConnection c = (HttpURLConnection)URI.create("http://127.0.0.1:" + port + "/activity")
                .toURL().openConnection();
        assertEquals("application/json; charset=utf-8", c.getHeaderField("Content-Type"));
        c.disconnect();
    }

    @Test
    public void aJsonRouteOnAServedPathOrAfterStartIsRefused() throws IOException {
        endpoint = new NodeEndpoint(() -> new NodeReadiness.Probe(true, true, "r"), null);
        for (final String path : new String[] {"/ready", "/health", "/metrics", "activity"}) {
            try {
                endpoint.jsonRoute(path, q -> null);
                org.junit.Assert.fail(path + " accepted");
            } catch (final IllegalArgumentException expected) {
                assertEquals("jsonRoute path refused: " + path, expected.getMessage());
            }
        }
        endpoint.start(0);
        try {
            endpoint.jsonRoute("/late", q -> null);
            org.junit.Assert.fail("a route after start accepted");
        } catch (final IllegalStateException expected) {
            assertEquals("jsonRoute /late after start", expected.getMessage());
        }
    }

    @Test
    public void theMemberConstructorStillServesNodeReadiness() throws IOException {
        final NodeReadiness readiness = new NodeReadiness();
        endpoint = new NodeEndpoint(readiness, null);
        endpoint.start(0);
        assertEquals("a member that never started is not ready", 503, get(endpoint.port(), "/ready").status());
        assertEquals("no metrics supplier, no /metrics", 404, get(endpoint.port(), "/metrics").status());
        endpoint.stop();
        assertTrue(readiness.describe(), readiness.describe().contains("recovery=stopping"));
        endpoint = null;
    }
}
