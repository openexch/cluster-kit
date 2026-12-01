// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.replica;

import com.openexchange.cluster.NodeReadiness;
import com.openexchange.cluster.time.ClusterTime;
import org.junit.Test;

import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * The replica's time-lag input and its metric compare the wall clock (ms) with the cluster time of the last applied
 * frame converted out of the log's unit: the same lag reads the same on a millisecond and a microsecond log.
 */
public class ReplicaReadinessUnitTimeTest {

    private static final ClusterTime MS = ClusterTime.of(TimeUnit.MILLISECONDS);
    private static final ClusterTime US = ClusterTime.of(TimeUnit.MICROSECONDS);

    private static ReplicaReadinessTest harness(final ClusterTime time) {
        final ReplicaReadinessTest h = new ReplicaReadinessTest();
        h.time = time;
        return h;
    }

    /** The cluster time {@code lagMs} behind the harness's wall clock, in {@code time}'s unit. */
    private static long behind(final ReplicaReadinessTest h, final ClusterTime time, final long lagMs) {
        return time.fromEpochMillis(h.wallMs[0] - lagMs);
    }

    private static void row(final ClusterTime time) {
        final ReplicaReadinessTest h = harness(time);
        final ReplicaReadiness r = h.readiness();
        h.healthy(r);
        r.appliedClusterTime(behind(h, time, 100));
        NodeReadiness.Probe p = r.probe();
        assertEquals(time + " 100 ms behind", "ready", ReplicaReadinessTest.reason(p));
        assertTrue(time + " " + p.detail(), p.detail().contains(" timeLagMs=100 "));

        r.appliedClusterTime(behind(h, time, ReplicaReadinessTest.TIME_LAG_MS));
        assertEquals(time + " at the bound", "ready", ReplicaReadinessTest.reason(r.probe()));

        r.appliedClusterTime(behind(h, time, ReplicaReadinessTest.TIME_LAG_MS + 1));
        p = r.probe();
        assertEquals(time + " 1 ms past the bound", "time-lag", ReplicaReadinessTest.reason(p));
        assertFalse(p.ready());
        assertTrue(time + " " + p.detail(),
                p.detail().contains(" timeLagMs=" + (ReplicaReadinessTest.TIME_LAG_MS + 1) + " "));
    }

    @Test
    public void millisecondsRow() {
        row(MS);
    }

    @Test
    public void microsecondsRow() {
        row(US);
    }

    @Test
    public void metricRowReadsMillisecondsOnEitherUnit() {
        final long wallMs = 1_700_000_000_000L;
        assertEquals(250, ReplicaReadiness.timeLagMs(wallMs, wallMs - 250, MS));
        assertEquals(250, ReplicaReadiness.timeLagMs(wallMs, (wallMs - 250) * 1_000, US));
        // the cluster time floors to the millisecond it is in: a frame in the past never reads a negative lag
        assertEquals(250, ReplicaReadiness.timeLagMs(wallMs, (wallMs - 250) * 1_000 + 999, US));
        assertEquals(-1, ReplicaReadiness.timeLagMs(wallMs, -1, MS));
        assertEquals(-1, ReplicaReadiness.timeLagMs(wallMs, -1, US));
    }

    @Test
    public void aMicrosecondPastTheBoundIsPastIt() {
        final ReplicaReadinessTest h = harness(US);
        final ReplicaReadiness r = h.readiness();
        h.healthy(r);
        final long atBound = US.fromEpochMillis(h.wallMs[0] - ReplicaReadinessTest.TIME_LAG_MS);
        r.appliedClusterTime(atBound);
        assertEquals("ready", ReplicaReadinessTest.reason(r.probe()));
        // the cluster time floors to the millisecond it is in: 30 000.001 ms behind reads 30 001
        r.appliedClusterTime(atBound - 1);
        assertEquals("time-lag", ReplicaReadinessTest.reason(r.probe()));
    }
}
