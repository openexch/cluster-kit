// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster;

import io.aeron.Aeron;
import org.agrona.concurrent.AgentInvoker;

import java.util.Objects;

/**
 * Work that keeps a service thread for long, such as writing or reading the image of a large state. The Aeron client of
 * a clustered service has no thread of its own: it runs when the service thread calls it, and the driver drops a client
 * that did not run for its liveness timeout. So the work itself calls it on the way: a loop over the records calls
 * {@link #step()} for each of them, a piece of another kind {@link #serve()}. Everything stays on the one thread, and
 * serving the client delivers no log entry, no timer and no session event.
 *
 * <p>Outside {@link #serving} both calls do nothing, so the same loops run in a tool or on a writer thread.
 */
public final class LongWork {

    /** Records between two calls of the client: well below a millisecond of work. */
    static final int EVERY = 1 << 10;

    private static final ThreadLocal<LongWork> CURRENT = new ThreadLocal<>();

    private final Runnable client;
    private int steps;

    private LongWork(final Runnable client) {
        this.client = client;
    }

    /** Runs {@code work}, which serves {@code aeron} if that client has no thread of its own. */
    public static void serving(final Aeron aeron, final Runnable work) {
        final AgentInvoker invoker = aeron.conductorAgentInvoker();
        if (invoker == null) {
            work.run();
        } else {
            serving((Runnable)invoker::invoke, work);
        }
    }

    /** Runs {@code work}, which calls {@code client} on the way. Work inside other such work serves that one's client. */
    public static void serving(final Runnable client, final Runnable work) {
        Objects.requireNonNull(client, "client");
        if (CURRENT.get() != null) {
            work.run();
            return;
        }
        CURRENT.set(new LongWork(client));
        try {
            work.run();
        } finally {
            CURRENT.remove();
        }
    }

    /** One more record is done. */
    public static void step() {
        final LongWork work = CURRENT.get();
        if (work != null && (++work.steps & (EVERY - 1)) == 0) {
            work.client.run();
        }
    }

    /** A larger piece is done. */
    public static void serve() {
        final LongWork work = CURRENT.get();
        if (work != null) {
            work.client.run();
        }
    }
}
