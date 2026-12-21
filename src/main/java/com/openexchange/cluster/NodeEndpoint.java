// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * The three things a cluster node has to answer for itself: {@code /health},
 * {@code /ready} and {@code /metrics}. The first two end with the node's build
 * identity ({@link #withBuild}).
 *
 * <p>Every route takes exactly its path and {@code GET}, with no request body; {@code /health}, {@code /ready} and
 * {@code /metrics} take no query either ({@link ExactGet}). A {@link #jsonRoute} gets its query and must refuse a
 * parameter it does not know.</p>
 *
 * <p>They live in the node process because the node owns the facts. Deriving
 * health from outside meant reading another process's Aeron counters and
 * guessing, and guessing is how a dead node kept being reported as running.</p>
 *
 * <p>The JDK's own HTTP server uses a bounded pool of daemon workers. Nothing is
 * shared with the cluster agent thread except the reads the suppliers do. The
 * probes must never take a lock the duty cycle can hold, or a busy node would
 * fail its own liveness check and be killed for being busy.</p>
 */
public final class NodeEndpoint {

    /** The CPUs of the HTTP threads, required: a core apart from the engine's. */
    public static final String HTTP_CPU_SET_ENV = "NODE_HTTP_CPU_SET";
    public static final String HTTP_CPU_SET_PROP = "node.http.cpu.set";
    /** The environment variables this reader accepts, the names it reads ({@link KitEnv}). */
    public static final List<String> ACCEPTED_ENV = List.of(HTTP_CPU_SET_ENV);

    private static final int HTTP_WORKERS = 4;
    private static final int HTTP_QUEUE_CAPACITY = 16;

    private final Supplier<NodeReadiness.Probe> probe;
    private final Runnable onStop;
    private final Supplier<String> metricsBody;
    private HttpServer server;
    private ThreadPoolExecutor workers;
    /** The {@code " version=<v> build=<sha>"} suffix, built once; the HTTP thread only reads the reference. */
    private volatile String buildTokens = BuildInfo.unknown().tokens();
    /** The capability tokens after {@code build=} ({@link #capabilities}); empty by default. */
    private volatile Supplier<String> capabilities = () -> "";
    /** Extra JSON routes ({@link #jsonRoute}), registered by {@link #start}. */
    private final java.util.Map<String, Function<String, JsonReply>> jsonRoutes = new java.util.LinkedHashMap<>();

    /** The answer of a {@link #jsonRoute}: an HTTP status and a JSON body. */
    public record JsonReply(int status, String body) {
    }

    /**
     * @param readiness   the node's own view of itself
     * @param metricsBody Prometheus exposition, or null to serve no metrics
     */
    public NodeEndpoint(final NodeReadiness readiness, final Supplier<String> metricsBody) {
        this.probe = readiness::probe;
        this.onStop = readiness::stopping;
        this.metricsBody = metricsBody;
    }

    /**
     * A node whose evidence is not member-shaped (the shadow replica) supplies its own probe. One call per
     * request yields both the status and the body, from the same evidence. {@link #stop} only stops the server; the
     * supplier's owner marks itself stopping.
     *
     * @param probe       the node's own view of itself, read once per request
     * @param metricsBody Prometheus exposition, or null to serve no metrics
     */
    public NodeEndpoint(final Supplier<NodeReadiness.Probe> probe, final Supplier<String> metricsBody) {
        this.probe = java.util.Objects.requireNonNull(probe, "probe");
        this.onStop = () -> { };
        this.metricsBody = metricsBody;
    }

    /**
     * The build this node runs. {@code /health} and {@code /ready} end with {@code version=<v> build=<sha>} after
     * every token the probe detail carries, so a reader that knows the old body still finds each token where it was.
     * The token is {@code build=}, not {@code commit=}: {@code commit=} is the commit log position. Without a call
     * both read {@code unknown}.
     *
     * @return this endpoint, for chaining at construction
     */
    public NodeEndpoint withBuild(final BuildInfo build) {
        this.buildTokens = (build == null ? BuildInfo.unknown() : build).tokens();
        return this;
    }

    /**
     * What the build can do and what the cluster has recorded, appended after {@code build=} on {@code /health} and
     * {@code /ready} (nothing existing moves): the tokens of {@link MemberCompat.Capabilities}, leading space
     * included. Read once per request on the HTTP thread, so the supplier must be lock-free.
     *
     * @return this endpoint, for chaining at construction
     */
    public NodeEndpoint capabilities(final Supplier<String> tokens) {
        this.capabilities = tokens == null ? () -> "" : tokens;
        return this;
    }

    /**
     * One more GET path that answers JSON (the replica's {@code /activity}). The handler gets the raw query string
     * (null when none) on the endpoint's HTTP thread, so it must not take a lock the node's duty cycle holds for
     * long. Call before {@link #start}; a path the endpoint already serves is refused.
     *
     * @return this endpoint, for chaining at construction
     */
    public synchronized NodeEndpoint jsonRoute(final String path, final Function<String, JsonReply> handler) {
        java.util.Objects.requireNonNull(path, "path");
        java.util.Objects.requireNonNull(handler, "handler");
        if (server != null) {
            throw new IllegalStateException("jsonRoute " + path + " after start");
        }
        if (!path.startsWith("/") || path.equals("/health") || path.equals("/ready") || path.equals("/metrics")
                || jsonRoutes.containsKey(path)) {
            throw new IllegalArgumentException("jsonRoute path refused: " + path);
        }
        jsonRoutes.put(path, handler);
        return this;
    }

    private String suffix() {
        return buildTokens + capabilities.get();
    }

    public synchronized void start(final int port) throws IOException {
        if (workers != null) {
            throw new IllegalStateException("node endpoint already started");
        }
        final String cpus = httpCpuSet();
        if (cpus == null || cpus.isBlank()) {
            throw new IOException(HTTP_CPU_SET_ENV + " or -D" + HTTP_CPU_SET_PROP
                    + " is required for a separate HTTP core");
        }
        NodeHttpAffinity.start(cpus, () -> startServer(port));
    }

    /** {@link #HTTP_CPU_SET_ENV} when it is set at all, else the property; null when neither is. */
    static String httpCpuSet() {
        final String env = KitEnv.get(ACCEPTED_ENV, HTTP_CPU_SET_ENV);
        return env != null ? env : System.getProperty(HTTP_CPU_SET_PROP);
    }

    private void startServer(final int port) throws IOException {
        // Reject before dispatch. The JDK closes the rejected connection. Running a handler on
        // the dispatcher instead would block every route behind one slow client.
        final ThreadPoolExecutor pool = new ThreadPoolExecutor(HTTP_WORKERS, HTTP_WORKERS, 0L, TimeUnit.MILLISECONDS,
                new ArrayBlockingQueue<>(HTTP_QUEUE_CAPACITY),
                Thread.ofPlatform().daemon().inheritInheritableThreadLocals(false)
                        .name("node-endpoint-http-", 0).factory(),
                new ThreadPoolExecutor.AbortPolicy());
        final HttpServer http = HttpServer.create(new InetSocketAddress(port), 0);
        try {
            registerRoutes(http);
            http.setExecutor(pool);
            // Start all workers on the pinned starter before accepting requests.
            pool.prestartAllCoreThreads();
            http.start();
        } catch (final RuntimeException | Error failure) {
            pool.shutdownNow();
            http.stop(0);
            throw failure;
        }
        server = http;
        workers = pool;
        System.out.println("NODE: /health /ready" + (metricsBody != null ? " /metrics" : "")
            + (jsonRoutes.isEmpty() ? "" : " " + String.join(" ", jsonRoutes.keySet())) + " on port " + port);
    }

    private void registerRoutes(final HttpServer server) {
        // Every route takes exactly its path, GET, no query and no body (ExactGet); anything else is refused before
        // a probe is read.

        // 200 while the duty cycle is advancing. A failure here is a restart
        // request: the process is up but no longer doing its job.
        ExactGet.route(server, "/health", exchange -> {
            final NodeReadiness.Probe p = probe.get();
            respond(exchange, p.live() ? 200 : 503, p.detail() + suffix());
        });

        // 200 only when this member can be counted on. A rolling restart waits
        // on this, so a false 200 costs quorum.
        ExactGet.route(server, "/ready", exchange -> {
            final NodeReadiness.Probe p = probe.get();
            respond(exchange, p.ready() ? 200 : 503, p.detail() + suffix());
        });

        if (metricsBody != null) {
            ExactGet.route(server, "/metrics", exchange -> {
                final byte[] body = metricsBody.get().getBytes(StandardCharsets.UTF_8);
                exchange.getResponseHeaders().set(
                    "Content-Type", "text/plain; version=0.0.4; charset=utf-8");
                exchange.sendResponseHeaders(200, body.length);
                try (OutputStream out = exchange.getResponseBody()) {
                    out.write(body);
                }
            });
        }

        for (final java.util.Map.Entry<String, Function<String, JsonReply>> route : jsonRoutes.entrySet()) {
            final String path = route.getKey();
            final Function<String, JsonReply> handler = route.getValue();
            server.createContext(path, exchange -> {
                JsonReply reply;
                // The route parses its own query (and refuses an unknown parameter); the gate does the rest.
                final ExactGet.Refusal refused = ExactGet.refusal(exchange, path, true);
                if (refused != null) {
                    reply = new JsonReply(refused.status(), refused.status() == 405 ? "{\"error\":\"GET only\"}"
                            : refused.status() == 404 ? "{\"error\":\"not found\"}"
                            : "{\"error\":\"a request body is refused\"}");
                } else {
                    try {
                        reply = handler.apply(exchange.getRequestURI().getRawQuery());
                    } catch (final RuntimeException failed) {
                        reply = new JsonReply(500, "{\"error\":\"" + failed.getClass().getSimpleName() + "\"}");
                    }
                }
                final byte[] body = reply.body().getBytes(StandardCharsets.UTF_8);
                exchange.getResponseHeaders().set("Content-Type", "application/json; charset=utf-8");
                exchange.getResponseHeaders().set("Cache-Control", "no-store");
                if (reply.status() == 405) {
                    exchange.getResponseHeaders().set("Allow", "GET");
                }
                exchange.sendResponseHeaders(reply.status(), body.length);
                try (OutputStream out = exchange.getResponseBody()) {
                    out.write(body);
                }
            });
        }
    }

    /** The bound port (the one {@link #start} was given, or the ephemeral one for 0); -1 before start. */
    public synchronized int port() {
        return server == null ? -1 : server.getAddress().getPort();
    }

    public synchronized void stop() {
        onStop.run();
        if (workers != null) {
            workers.shutdownNow();
            server.stop(0);
            workers = null;
        }
    }

    private static void respond(final HttpExchange exchange, final int status, final String detail)
        throws IOException {
        final byte[] body = (detail + "\n").getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", "text/plain; charset=utf-8");
        exchange.sendResponseHeaders(status, body.length);
        try (OutputStream out = exchange.getResponseBody()) {
            out.write(body);
        }
    }
}
