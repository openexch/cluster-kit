// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.replica;

import org.agrona.concurrent.NanoClock;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import java.util.regex.Pattern;

/**
 * The engine's own series at the end of the replica's {@code /metrics}. The engine's code runs on a thread of its own and a
 * scrape waits at most {@link #WAIT_MS} for it, so whatever it does, the replica's own series are served and the follower,
 * the writer and {@code /health} go on. A scrape gets the engine's text whole or not at all; {@code
 * shadow_replica_engine_metrics_missed_total} counts the second.
 *
 * <p>There is at most one call at a time. While a slow one runs, later scrapes do not start another and do not wait again.</p>
 */
final class ReplicaEngineMetrics {

    static final long WAIT_MS = 500;
    static final String MISSED = "shadow_replica_engine_metrics_missed_total";
    /** A comment, or {@code name{labels} value [timestamp]}: another line makes a scraper refuse the whole body. */
    private static final Pattern LINE = Pattern.compile(
            "#.*|[a-zA-Z_:][a-zA-Z0-9_:]*(\\{[^\\r]*})? ([-+]?[0-9][0-9.eE+-]*|NaN|[-+]?Inf)( -?[0-9]+)?");

    private record Call(CompletableFuture<String> answer, long untilNs) { }

    private final Supplier<String> engine;
    private final long waitMs;
    /** The process's: this package picks no clock of its own. */
    private final NanoClock clock;
    private Call running;
    private long missed;

    ReplicaEngineMetrics(final Supplier<String> engine, final NanoClock clock) {
        this(engine, WAIT_MS, clock);
    }

    ReplicaEngineMetrics(final Supplier<String> engine, final long waitMs, final NanoClock clock) {
        this.engine = engine;
        this.waitMs = waitMs;
        this.clock = clock;
    }

    /** Whole lines, each ended by a line end. Never throws. */
    String text() {
        String answer = null;
        try {
            final Call call = call();
            // a call that is over its time is only looked at: get(0) does not wait
            answer = whole(call.answer.get(Math.max(0, call.untilNs - clock.nanoTime()), TimeUnit.NANOSECONDS));
        } catch (final InterruptedException stopping) {
            Thread.currentThread().interrupt();
        } catch (final Throwable failedOrSlow) {
            // counted below; the engine's failure is the engine's to log
        }
        final long count;
        synchronized (this) {
            if (answer == null) {
                missed++;
            }
            count = missed;
        }
        return (answer == null ? "" : answer) + MISSED + " " + count + "\n";
    }

    /** The call that runs, or a new one. A slow call's late answer is dropped: the values in it are old. */
    private synchronized Call call() {
        final long nowNs = clock.nanoTime();
        if (running != null && !running.answer.isDone()) {
            return running;
        }
        final CompletableFuture<String> answer = new CompletableFuture<>();
        final Call call = new Call(answer, nowNs + TimeUnit.MILLISECONDS.toNanos(waitMs));
        Thread.ofPlatform().daemon().name("replica-engine-metrics").start(() -> {
            try {
                answer.complete(engine.get());
            } catch (final Throwable failed) {
                answer.completeExceptionally(failed);
            }
        });
        running = call; // after the start: a thread that could not start leaves nothing to wait for
        return call;
    }

    /** The text with its last line ended, or null when a line of it is no exposition line. */
    private static String whole(final String text) {
        if (text == null || text.isEmpty()) {
            return "";
        }
        for (final String line : text.split("\n", -1)) {
            if (!line.isEmpty() && !LINE.matcher(line).matches()) {
                return null;
            }
        }
        return text.endsWith("\n") ? text : text + "\n";
    }
}
