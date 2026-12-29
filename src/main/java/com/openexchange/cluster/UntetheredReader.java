// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster;

import io.aeron.Subscription;
import io.aeron.logbuffer.FragmentHandler;

/**
 * Reads a stream that belongs to somebody else. {@code tether=false} does not keep such a reader from holding the stream
 * back: one that is a whole window behind stops the sender until the driver lets it go
 * ({@code aeron.untethered.window.limit.timeout}, Aeron's default 5 s). On the consensus stream that is longer than the
 * leader heartbeat timeout. So a reader here never takes a number of messages, it reads to the end of what has arrived.
 */
final class UntetheredReader {
    /** Messages between two looks at the clock. */
    static final int BATCH = 256;
    /** The most time of one call, past the batch that crosses it: a full window of small messages takes less. */
    static final long LIMIT_NS = 200_000;

    private UntetheredReader() {
    }

    /** True when {@code handler} has seen everything that had arrived; false when the time ran out before. */
    static boolean readToEnd(final Subscription subscription, final FragmentHandler handler) {
        final long startNs = System.nanoTime();
        while (subscription.poll(handler, BATCH) >= BATCH) {
            if (System.nanoTime() - startNs > LIMIT_NS) {
                return false;
            }
        }
        return true;
    }
}
