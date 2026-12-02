// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.replica;

import io.aeron.exceptions.AeronException;

/**
 * A replay of L opened by the follower and not mapped yet. The follower checks it once per pass and never blocks on
 * it, so the genesis guard keeps running while the image is pending.
 */
final class ReplayImageWait {

    /** The verdict on a pending replay at one follower pass. */
    enum Outcome {
        /** The image is mapped: follow it. */
        MAPPED,
        /** Not mapped yet, nothing says it never will be: check again at the next pass. */
        WAITING,
        /** The client could not map the replay's log buffer (the publication closed first): close it. */
        MAP_FAILED,
        /** L stopped at or below {@code from}: the replay carries no bytes and its publication is gone: close it. */
        NOTHING_TO_REPLAY,
        /** SHADOW_LOAD_TIMEOUT_MS passed with no image and no other verdict: close it. */
        TIMED_OUT
    }

    private ReplayImageWait() {
    }

    /**
     * Pure: the verdict at one pass. A mapped image wins; then the client's mapping error for this replay's channel;
     * then L not alive with {@code stop <= from} (the alive-then-stopped window of a backup cycle: the replay was
     * opened from the old stop during the brief extension, the reset stopped L, the linger=0 publication is gone);
     * then the load timeout. L stopped with bytes beyond {@code from} keeps waiting: a catch-up replay may still map.
     *
     * @param stopPosition L's stop position, read only when L is not alive (ignored when alive)
     */
    static Outcome decide(final boolean imageMapped, final boolean mapFailed, final boolean recordingAlive,
                          final long stopPosition, final long from, final long nowNs, final long deadlineNs) {
        if (imageMapped) {
            return Outcome.MAPPED;
        }
        if (mapFailed) {
            return Outcome.MAP_FAILED;
        }
        if (!recordingAlive && stopPosition <= from) {
            return Outcome.NOTHING_TO_REPLAY;
        }
        if (nowNs - deadlineNs >= 0) {
            return Outcome.TIMED_OUT;
        }
        return Outcome.WAITING;
    }

    /** The text of the Aeron client's mapping failure ({@code ClientConductor.logBuffers}, Aeron 1.54). */
    static final String MAP_FAILURE = "Failed to map log buffer with registrationId=";

    /**
     * Pure: {@code t} is the Aeron client's failure to map the log buffer of an image of a subscription on exactly
     * {@code channel} (the replay's channel carries its session id, so another replay's failure never matches).
     */
    static boolean isMapFailure(final Throwable t, final String channel) {
        if (!(t instanceof AeronException) || channel == null) {
            return false;
        }
        final String m = t.getMessage();
        return m != null && m.contains(MAP_FAILURE) && m.endsWith(", channel=" + channel);
    }

    /**
     * The mapping failures of the one replay the follower awaits, fed by the Aeron client's error handler (the client
     * conductor thread). Remembers the failed channel, not a flag, so a late error of a closed replay never marks the
     * next one.
     */
    static final class MapFailures {
        private volatile String awaited;
        private volatile String failed;

        /** The follower opens a replay on {@code channel}; before its subscription is added. */
        void await(final String channel) {
            failed = null;
            awaited = channel;
        }

        /** The replay closed (mapped, abandoned or stopped). */
        void clear() {
            awaited = null;
            failed = null;
        }

        /** The client reported a mapping failure for {@code channel} while it was awaited. */
        boolean failed(final String channel) {
            return channel != null && channel.equals(failed);
        }

        /** From the Aeron client's error handler; any other error is ignored here. */
        void onError(final Throwable t) {
            final String a = awaited;
            if (a != null && isMapFailure(t, a)) {
                failed = a;
            }
        }
    }
}
