// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.time;

import io.aeron.cluster.MillisecondClusterClock;
import io.aeron.cluster.service.ClusterClock;
import org.junit.Test;

import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;

/**
 * The microsecond cluster clock: microseconds of the epoch at microsecond resolution, the millisecond read from any
 * thread, and the nanosecond values the consensus module mixes on one timescale.
 */
public class MicrosecondClusterClockTest {

    private static final int TRIES = 1_000_000;

    /**
     * The smallest positive step seen between two consecutive reads within {@link #TRIES} reads, or -1 if the source
     * never moved.
     */
    static long smallestStep(final LongSupplier source) {
        long smallest = Long.MAX_VALUE;
        long previous = source.getAsLong();
        for (int i = 0; i < TRIES; i++) {
            final long now = source.getAsLong();
            final long step = now - previous;
            if (step > 0 && step < smallest) {
                smallest = step;
                if (smallest == 1) {
                    break;
                }
            }
            previous = now;
        }
        return smallest == Long.MAX_VALUE ? -1 : smallest;
    }

    @Test
    public void theUnitIsMicroseconds() {
        assertSame(TimeUnit.MICROSECONDS, new MicrosecondClusterClock().timeUnit());
    }

    @Test
    public void microsecondResolutionIsSeen() {
        final ClusterClock clock = new MicrosecondClusterClock();
        assertEquals("two reads 1 us apart within " + TRIES + " tries", 1L, smallestStep(clock::time));
    }

    /** Control: a millisecond wall clock read in microseconds never steps by less than 1000. */
    @Test
    public void controlAMillisecondSourceInMicrosecondsIsReportedByItsStep() {
        final ClusterClock ms = new MillisecondClusterClock();
        final long step = smallestStep(() -> ms.time() * 1_000L);
        assertTrue("smallest step " + step, step >= 1_000L);
    }

    @Test
    public void timeIsEpochMicrosecondsOfTheWallClock() {
        final ClusterClock clock = new MicrosecondClusterClock();
        final long beforeMs = System.currentTimeMillis();
        final long us = clock.time();
        final long afterMs = System.currentTimeMillis();
        assertTrue(beforeMs + " ms <= " + us + " us <= " + afterMs + " ms",
                us >= beforeMs * 1_000L && us < (afterMs + 1) * 1_000L);
        // a microsecond epoch, not nanoseconds: about 1.7e15 today, below 2^53 until about the year 2255
        assertTrue(Long.toString(us), us > 1_600_000_000_000_000L && us < (1L << 53));
    }

    @Test
    public void millisAreTheWallClockAndMicrosAreTime() {
        final ClusterClock clock = new MicrosecondClusterClock();
        final long before = System.currentTimeMillis();
        final long ms = clock.timeMillis();
        assertTrue(ms >= before && ms <= System.currentTimeMillis());
        final long t0 = clock.time();
        final long micros = clock.timeMicros();
        final long t1 = clock.time();
        assertTrue(t0 + " <= " + micros + " <= " + t1, micros >= t0 && micros <= t1);
    }

    /** The consensus module compares {@code timeNanos()} with {@code convertToNanos(time())}: one timescale. */
    @Test
    public void nanosAndConvertedTimesShareOneTimescale() {
        final ClusterClock clock = new MicrosecondClusterClock();
        assertEquals(1_700_000_000_123_456_000L, clock.convertToNanos(1_700_000_000_123_456L));
        final long t = clock.time();
        final long nanos = clock.timeNanos();
        final long t2 = clock.time();
        assertTrue(clock.convertToNanos(t) + " <= " + nanos + " <= " + clock.convertToNanos(t2),
                nanos >= clock.convertToNanos(t) && nanos <= clock.convertToNanos(t2));
        assertEquals("nanos carry microsecond resolution", 0L, nanos % 1_000L);
    }

    @Test
    public void ofTheSettingUnit() {
        assertSame(ClusterTime.of(TimeUnit.MICROSECONDS).unit(), new MicrosecondClusterClock().timeUnit());
    }
}
