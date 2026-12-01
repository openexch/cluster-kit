// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.time;

import org.junit.Test;

import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

public class ClusterTimeTest {

    private static final ClusterTime MS = ClusterTime.of(TimeUnit.MILLISECONDS);
    private static final ClusterTime US = ClusterTime.of(TimeUnit.MICROSECONDS);
    private static final long EPOCH_MS = 1_700_000_000_123L;

    @Test
    public void onlyMillisecondsAndMicrosecondsAreUnits() {
        assertSame(TimeUnit.MILLISECONDS, MS.unit());
        assertSame(TimeUnit.MICROSECONDS, US.unit());
        for (final TimeUnit other : new TimeUnit[] {TimeUnit.NANOSECONDS, TimeUnit.SECONDS, TimeUnit.MINUTES,
                TimeUnit.HOURS, TimeUnit.DAYS}) {
            try {
                ClusterTime.of(other);
                fail("accepted " + other);
            } catch (final IllegalArgumentException expected) {
                assertTrue(expected.getMessage(), expected.getMessage().contains(other.toString()));
            }
        }
        try {
            ClusterTime.of(null);
            fail("accepted null");
        } catch (final NullPointerException expected) {
            // named by requireNonNull
        }
    }

    @Test
    public void durationsInClusterUnits() {
        assertEquals(15 * 60_000L, MS.millis(15 * 60_000L));
        assertEquals(15 * 60_000_000L, US.millis(15 * 60_000L));
        assertEquals(1_000L, MS.seconds(1));
        assertEquals(1_000_000L, US.seconds(1));
        assertEquals(60_000L, MS.minutes(1));
        assertEquals(60_000_000L, US.minutes(1));
        assertEquals(0L, US.millis(0));
    }

    @Test
    public void durationsSaturate() {
        assertEquals(Long.MAX_VALUE, US.millis(Long.MAX_VALUE / 1_000 + 1));
        assertEquals(Long.MAX_VALUE - Long.MAX_VALUE % 1_000, US.millis(Long.MAX_VALUE / 1_000));
        assertEquals(Long.MIN_VALUE, US.millis(Long.MIN_VALUE / 1_000 - 1));
        assertEquals(Long.MAX_VALUE, MS.millis(Long.MAX_VALUE));
        assertEquals(Long.MAX_VALUE, MS.seconds(Long.MAX_VALUE / 1_000 + 1));
        assertEquals(Long.MAX_VALUE, US.minutes(Long.MAX_VALUE / 60_000));
        assertEquals(Long.MAX_VALUE, MS.minutes(Long.MAX_VALUE));
    }

    @Test
    public void plusSaturatesBothWays() {
        assertEquals(EPOCH_MS + 10_000, MS.plus(EPOCH_MS, MS.millis(10_000)));
        assertEquals(Long.MAX_VALUE, MS.plus(EPOCH_MS, Long.MAX_VALUE));
        assertEquals(Long.MAX_VALUE, US.plus(Long.MAX_VALUE - 1, 2));
        assertEquals(Long.MIN_VALUE, US.plus(Long.MIN_VALUE + 1, -2));
        assertEquals(-1L, US.plus(Long.MAX_VALUE, Long.MIN_VALUE));
    }

    @Test
    public void bucketIsFloorDivision() {
        assertEquals(EPOCH_MS / 1_000, MS.bucket(EPOCH_MS, MS.seconds(1)));
        assertEquals(EPOCH_MS / 1_000, US.bucket(EPOCH_MS * 1_000, US.seconds(1)));
        assertEquals(EPOCH_MS / 60_000, US.bucket(EPOCH_MS * 1_000 + 999, US.minutes(1)));
        assertEquals(-1L, MS.bucket(-1, MS.seconds(1)));
        for (final long bad : new long[] {0, -1}) {
            try {
                MS.bucket(EPOCH_MS, bad);
                fail("period " + bad);
            } catch (final IllegalArgumentException expected) {
                assertTrue(expected.getMessage(), expected.getMessage().contains(Long.toString(bad)));
            }
        }
    }

    @Test
    public void epochConversionsRoundTrip() {
        assertEquals(EPOCH_MS, MS.fromEpochMillis(EPOCH_MS));
        assertEquals(EPOCH_MS * 1_000, US.fromEpochMillis(EPOCH_MS));
        assertEquals(Long.MAX_VALUE, US.fromEpochMillis(Long.MAX_VALUE));
        assertEquals(EPOCH_MS, MS.toMillis(EPOCH_MS));
        assertEquals(EPOCH_MS, US.toMillis(EPOCH_MS * 1_000 + 999));
        assertEquals(-1L, US.toMillis(-1));
        assertEquals(EPOCH_MS * 1_000, MS.toMicros(EPOCH_MS));
        assertEquals(EPOCH_MS * 1_000 + 7, US.toMicros(EPOCH_MS * 1_000 + 7));
        assertEquals(Long.MAX_VALUE, MS.toMicros(Long.MAX_VALUE));
    }

    @Test
    public void scalingInvariance() {
        // the property step 2 relies on: every rule written through ClusterTime decides the same on a log whose
        // times are x1000 when the unit is microseconds
        final long[] gaps = {0, 1, 999, 1_000, 14 * 60_000L, 15 * 60_000L, 15 * 60_000L + 1};
        for (final long gap : gaps) {
            final long t0 = EPOCH_MS;
            final boolean msExpired = MS.plus(t0, MS.millis(15 * 60_000L)) < t0 + gap;
            final boolean usExpired = US.plus(t0 * 1_000, US.millis(15 * 60_000L)) < (t0 + gap) * 1_000;
            assertEquals("gap " + gap, msExpired, usExpired);
            assertEquals("bucket gap " + gap, MS.bucket(t0 + gap, MS.minutes(1)),
                    US.bucket((t0 + gap) * 1_000, US.minutes(1)));
        }
    }
}
