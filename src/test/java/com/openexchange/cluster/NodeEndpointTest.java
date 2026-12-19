// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster;

import com.sun.net.httpserver.HttpServer;
import io.aeron.cluster.service.Cluster.Role;
import org.junit.Test;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpTimeoutException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import static org.junit.Assert.*;

public class NodeEndpointTest {
    @Test public void httpSeparatesLiveIdleFromUnreadyRecovery() throws Exception {
        AtomicLong now = new AtomicLong(System.nanoTime());
        NodeReadiness r = new NodeReadiness(30_000, 5_000, now::get);
        NodeEndpoint endpoint = new NodeEndpoint(r, null);
        endpoint.start(0);
        int port = endpoint.port();
        try (HttpClient client = HttpClient.newHttpClient()) {
            r.started(); r.roleChanged(Role.FOLLOWER);
            check(client, port, "/health", 200, "evidence-missing");
            check(client, port, "/ready", 503, "evidence-missing");
            r.observe(42, 7, 2, Role.FOLLOWER, 50, 100, true, true, 0);
            check(client, port, "/ready", 503, "catching-up");
            r.observe(42, 7, 2, Role.FOLLOWER, 100, 100, true, true, 0);
            check(client, port, "/ready", 200, "applied=100 commit=100");
            r.observe(42, 7, 2, Role.FOLLOWER, 100, 100, false, true, 0);
            check(client, port, "/ready", 503, "election");
            check(client, port, "/health", 200, "election");
            r.observe(42, 7, 2, Role.FOLLOWER, 100, 100, true, true, 0);
            now.addAndGet(6_000_000_000L); r.tick();
            check(client, port, "/ready", 503, "stale-observation");
            check(client, port, "/health", 200, "stale-observation");
            r.needsReseed("missing-log"); r.observe(42, 7, 2, Role.FOLLOWER, 100, 100, true, true, 0);
            check(client, port, "/ready", 503, "needs-reseed:missing-log");
        } finally { endpoint.stop(); }
    }

    @Test
    public void saturatedEndpointRefusesWorkAndRecovers() throws Exception {
        final NodeEndpoint endpoint = new NodeEndpoint(() -> new NodeReadiness.Probe(true, true, "live"), null);
        final int workerCount = 4;
        final int queueCapacity = 16;
        final CountDownLatch busy = new CountDownLatch(workerCount);
        final CountDownLatch release = new CountDownLatch(1);
        final CountDownLatch drained = new CountDownLatch(queueCapacity);
        final ThreadPoolExecutor pool;
        endpoint.start(0);
        try (HttpClient client = HttpClient.newHttpClient()) {
            pool = workers(endpoint);
            assertEquals(workerCount, pool.getMaximumPoolSize());
            assertEquals(queueCapacity, pool.getQueue().remainingCapacity());
            // Occupy the actual server executor deterministically, independent of socket arrival order.
            for (int i = 0; i < workerCount; i++) {
                pool.execute(() -> {
                    busy.countDown();
                    try {
                        release.await();
                    } catch (final InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                });
            }
            assertTrue(busy.await(5, TimeUnit.SECONDS));
            for (int i = 0; i < queueCapacity; i++) {
                pool.execute(drained::countDown);
            }
            assertThrows(RejectedExecutionException.class, () -> pool.execute(drained::countDown));
            final IOException refused = assertThrows(IOException.class,
                    () -> check(client, endpoint.port(), "/health", 200, "live"));
            assertFalse("dispatcher stalled", refused instanceof HttpTimeoutException);
            release.countDown();
            assertTrue(drained.await(5, TimeUnit.SECONDS));
            check(client, endpoint.port(), "/health", 200, "live");
        } finally {
            release.countDown();
            endpoint.stop();
        }
        assertTrue("workers still running after stop", pool.awaitTermination(5, TimeUnit.SECONDS));
    }

    @Test
    public void aSecondStartCannotOrphanTheListenerOrItsWorkers() throws Exception {
        final NodeEndpoint endpoint = new NodeEndpoint(() -> new NodeReadiness.Probe(true, true, "live"), null);
        endpoint.start(0);
        try {
            final int port = endpoint.port();
            assertThrows(IllegalStateException.class, () -> endpoint.start(0));
            assertEquals(port, endpoint.port());
            assertEquals(200, NodeEndpointProbeTest.get(port, "/ready").status());
        } finally {
            endpoint.stop();
        }
    }

    private static ThreadPoolExecutor workers(final NodeEndpoint endpoint) throws ReflectiveOperationException {
        final var field = NodeEndpoint.class.getDeclaredField("server");
        field.setAccessible(true);
        final var executor = ((HttpServer) field.get(endpoint)).getExecutor();
        assertTrue("expected a bounded HTTP pool", executor instanceof ThreadPoolExecutor);
        return (ThreadPoolExecutor) executor;
    }

    private static void check(HttpClient client, int port, String path, int status, String body) throws Exception {
        var response = client.send(HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + path))
                .timeout(java.time.Duration.ofSeconds(3)).build(), HttpResponse.BodyHandlers.ofString());
        assertEquals(response.body(), status, response.statusCode());
        assertTrue(response.body(), response.body().contains(body));
    }
}
