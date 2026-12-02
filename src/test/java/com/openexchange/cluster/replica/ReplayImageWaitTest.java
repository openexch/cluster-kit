// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.replica;

import io.aeron.exceptions.AeronException;
import org.junit.Test;

import java.io.IOException;
import java.util.concurrent.TimeUnit;

import static com.openexchange.cluster.replica.ReplayImageWait.Outcome.MAPPED;
import static com.openexchange.cluster.replica.ReplayImageWait.Outcome.MAP_FAILED;
import static com.openexchange.cluster.replica.ReplayImageWait.Outcome.NOTHING_TO_REPLAY;
import static com.openexchange.cluster.replica.ReplayImageWait.Outcome.TIMED_OUT;
import static com.openexchange.cluster.replica.ReplayImageWait.Outcome.WAITING;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * A replay of L waiting for its image. The window: L's counter reads alive during a backup cycle's brief extension,
 * the follower opens a replay from the old stop, the backup resets and stops L, and the linger=0 IPC replay publication
 * closes before the client maps it. The wait must end at the next follower pass that sees L stopped at or below
 * {@code from}, or at the client's mapping error for that replay's channel, never only at SHADOW_LOAD_TIMEOUT_MS.
 */
public class ReplayImageWaitTest {

    static final long LOAD_TIMEOUT_MS = 60_000;
    static final long BACKOFF_MS = 250;
    static final long FROM = 4_096;
    static final String CHANNEL = "aeron:ipc?linger=0|sparse=true|session-id=-1785942014";

    static String mapFailureText(final String channel) {
        return "[clientId=7, clientName=] Failed to map log buffer with registrationId=1234, channel=" + channel;
    }

    /** One follower pass per ms after a replay opened at t=0 while L was alive; L stops at {@code stop} at t=5 ms. */
    static long firstVerdictMs(final long stop, final boolean mapErrorAtStop, final ReplayImageWait.Outcome[] out) {
        final long deadlineNs = TimeUnit.MILLISECONDS.toNanos(LOAD_TIMEOUT_MS);
        for (long ms = 0; ms <= LOAD_TIMEOUT_MS + 1; ms++) {
            final boolean alive = ms < 5;
            final boolean mapFailed = mapErrorAtStop && !alive;
            final ReplayImageWait.Outcome o = ReplayImageWait.decide(false, mapFailed, alive,
                    alive ? -1 : stop, FROM, TimeUnit.MILLISECONDS.toNanos(ms), deadlineNs);
            if (o != WAITING) {
                out[0] = o;
                return ms;
            }
        }
        throw new AssertionError("no verdict");
    }

    @Test
    public void aliveThenStoppedAtFromEndsTheWaitAtTheNextPassNotTheLoadTimeout() {
        final ReplayImageWait.Outcome[] out = new ReplayImageWait.Outcome[1];
        final long ms = firstVerdictMs(FROM, false, out);
        assertEquals(NOTHING_TO_REPLAY, out[0]);
        assertTrue("the wait ended at " + ms + " ms; it must end within one attach backoff of the stop",
                ms <= 5 + BACKOFF_MS);
    }

    @Test
    public void aliveThenStoppedBelowFromEndsTheWait() {
        final ReplayImageWait.Outcome[] out = new ReplayImageWait.Outcome[1];
        final long ms = firstVerdictMs(FROM - 1, false, out);
        assertEquals(NOTHING_TO_REPLAY, out[0]);
        assertTrue(ms <= 5 + BACKOFF_MS);
    }

    @Test
    public void mapErrorForTheReplayEndsTheWaitEvenWithBytesBeyondFrom() {
        final ReplayImageWait.Outcome[] out = new ReplayImageWait.Outcome[1];
        final long ms = firstVerdictMs(FROM + 512, true, out);
        assertEquals(MAP_FAILED, out[0]);
        assertTrue(ms <= 5 + BACKOFF_MS);
    }

    @Test
    public void stoppedWithBytesBeyondFromAndNoMapErrorKeepsWaiting() {
        // a catch-up replay after a backup reset: bytes to replay, the image may still map
        assertEquals(WAITING, ReplayImageWait.decide(false, false, false, FROM + 1, FROM, 10, 1_000));
    }

    @Test
    public void aliveKeepsWaitingUntilTheLoadTimeout() {
        assertEquals(WAITING, ReplayImageWait.decide(false, false, true, -1, FROM, 999, 1_000));
        assertEquals(TIMED_OUT, ReplayImageWait.decide(false, false, true, -1, FROM, 1_000, 1_000));
    }

    @Test
    public void aMappedImageWinsOverEverything() {
        assertEquals(MAPPED, ReplayImageWait.decide(true, true, false, FROM, FROM, 2_000, 1_000));
    }

    @Test
    public void mapErrorWinsOverAStoppedRecording() {
        assertEquals(MAP_FAILED, ReplayImageWait.decide(false, true, false, FROM, FROM, 10, 1_000));
    }

    @Test
    public void theClientsMappingErrorMatchesOnlyThatReplaysChannel() {
        final AeronException e = new AeronException(mapFailureText(CHANNEL), new IOException("No such file"));
        assertTrue(ReplayImageWait.isMapFailure(e, CHANNEL));
        assertFalse(ReplayImageWait.isMapFailure(e, "aeron:ipc?linger=0|sparse=true|session-id=42"));
        assertFalse(ReplayImageWait.isMapFailure(new AeronException(mapFailureText(CHANNEL + "1")), CHANNEL));
        assertFalse(ReplayImageWait.isMapFailure(new AeronException("some other error, channel=" + CHANNEL),
                CHANNEL));
        assertFalse(ReplayImageWait.isMapFailure(new IllegalStateException(mapFailureText(CHANNEL)), CHANNEL));
        assertFalse(ReplayImageWait.isMapFailure(new AeronException((String)null), CHANNEL));
    }

    @Test
    public void theLatchReportsAFailureOnlyForTheAwaitedChannel() {
        final ReplayImageWait.MapFailures f = new ReplayImageWait.MapFailures();
        final AeronException e = new AeronException(mapFailureText(CHANNEL));
        f.onError(e); // nothing awaited
        f.await(CHANNEL);
        assertFalse(f.failed(CHANNEL));
        f.onError(new AeronException(mapFailureText("aeron:ipc?session-id=9")));
        assertFalse(f.failed(CHANNEL));
        f.onError(e);
        assertTrue(f.failed(CHANNEL));
        final String next = "aeron:ipc?linger=0|sparse=true|session-id=77";
        f.await(next);
        assertFalse("a new replay starts clean", f.failed(next));
        f.onError(e); // a late error of the previous replay
        assertFalse(f.failed(next));
        f.clear();
        f.onError(new AeronException(mapFailureText(next)));
        assertFalse("nothing is awaited after the replay closed", f.failed(next));
    }
}
