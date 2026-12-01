// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster;

import com.openexchange.cluster.time.ClusterTime;
import org.junit.Test;

import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * The reader registry's replicated bounds stay milliseconds by name ({@code leaseMs}, {@code maxLagMs}) and are
 * compared with cluster time in the log's unit: a lease expires, and a hold strands, after the same span on a
 * millisecond and a microsecond log.
 */
public class ReaderRegistryUnitTimeTest {

    private static final long EPOCH = 7_001L;
    private static final long T0_MS = 1_700_000_000_000L;
    private static final long LEASE_MS = 5_000L;
    private static final long MAX_LAG_MS = 60_000L;
    private static final int[] MEMBERS = {0};

    private static void row(final ClusterTime time) {
        final ReaderRegistry r = new ReaderRegistry(EPOCH, MEMBERS, time);
        r.configure(1L, MAX_LAG_MS, Long.MAX_VALUE, false);
        final long t0 = time.fromEpochMillis(T0_MS);
        assertEquals(ReaderRegistry.Reject.NONE, r.register("bridge", ReaderRegistry.Kind.BRIDGE, EPOCH, LEASE_MS, t0));
        assertEquals(ReaderRegistry.Reject.NONE, r.checkpoint("bridge", EPOCH, 1, 100, 1, 10_000L, t0));

        r.decide(10_000L, 10_000L, t0 + time.millis(LEASE_MS));
        assertEquals(time + ": lease not expired at the lease", ReaderRegistry.Status.ACTIVE,
                r.reader("bridge").status);
        r.decide(10_000L, 10_000L, t0 + time.millis(LEASE_MS) + 1);
        assertEquals(time + ": lease expired one unit past it", ReaderRegistry.Status.HOLD, r.reader("bridge").status);
        final long holdSince = t0 + time.millis(LEASE_MS) + 1;

        r.decide(10_000L, 10_000L, holdSince + time.millis(MAX_LAG_MS) - 1);
        assertEquals(time + ": held one unit short of the bound", ReaderRegistry.Status.HOLD,
                r.reader("bridge").status);
        final ReaderRegistry.Decision d = r.decide(10_000L, 10_000L, holdSince + time.millis(MAX_LAG_MS));
        assertEquals(time + ": stranded at the bound", ReaderRegistry.Status.STRANDED, r.reader("bridge").status);
        assertTrue(d.stranded.toString(), d.stranded.contains("bridge"));
        assertTrue(r.reader("bridge").strandReason, r.reader("bridge").strandReason.contains(">=60000ms"));
    }

    private static void memberRow(final ClusterTime time) {
        final ReaderRegistry r = new ReaderRegistry(EPOCH, new int[] {0, 1}, time);
        r.configure(1L, MAX_LAG_MS, Long.MAX_VALUE, false);
        final long t0 = time.fromEpochMillis(T0_MS);
        r.observeMembers(t0, new int[] {0, 1}, new long[] {100L, 9_000L}, new boolean[] {true, true});
        r.observeMembers(t0 + time.millis(1_000), new int[] {0, 1}, new long[] {100L, 9_500L},
                new boolean[] {false, true});
        assertTrue(time + ": a member stale one unit short of the bound",
                r.decide(10_000L, 10_000L, t0 + time.millis(MAX_LAG_MS) - 1).stranded.isEmpty());
        assertEquals(time + ": a member stale for the bound", java.util.List.of("member0"),
                r.decide(10_000L, 10_000L, t0 + time.millis(MAX_LAG_MS)).stranded);
    }

    @Test
    public void millisecondsRow() {
        row(ClusterTime.of(TimeUnit.MILLISECONDS));
        memberRow(ClusterTime.of(TimeUnit.MILLISECONDS));
    }

    @Test
    public void microsecondsRow() {
        row(ClusterTime.of(TimeUnit.MICROSECONDS));
        memberRow(ClusterTime.of(TimeUnit.MICROSECONDS));
    }

    @Test
    public void theSnapshotKeepsTheBoundsInMilliseconds() {
        final ClusterTime us = ClusterTime.of(TimeUnit.MICROSECONDS);
        final ReaderRegistry r = new ReaderRegistry(EPOCH, MEMBERS, us);
        r.configure(1L, MAX_LAG_MS, Long.MAX_VALUE, false);
        r.register("bridge", ReaderRegistry.Kind.BRIDGE, EPOCH, LEASE_MS, us.fromEpochMillis(T0_MS));
        final org.agrona.ExpandableArrayBuffer buf = new org.agrona.ExpandableArrayBuffer(1024);
        final int len = r.serialize(buf, 0);
        final ReaderRegistry restored = new ReaderRegistry(EPOCH, MEMBERS, us);
        assertEquals(len, restored.deserialize(buf, 0));
        assertEquals(LEASE_MS, restored.reader("bridge").leaseMs);
        assertEquals(us.fromEpochMillis(T0_MS), restored.reader("bridge").lastSeen);
    }
}
