// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.replica;

import com.openexchange.cluster.log.LogCursor;
import com.openexchange.cluster.shadow.ShadowKind;
import com.openexchange.cluster.shadow.ShadowWriter;
import com.openexchange.cluster.shadow.ShadowWriterThread;
import org.agrona.DirectBuffer;
import org.junit.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * What the trigger policy reports: trigger, serialize, hand-off, write result (size, hand-off-to-recorded duration),
 * skips, and each member compare verdict with the oracle state it leaves.
 */
public class ShadowTriggerPolicyActivityTest {

    final ShadowTriggerPolicyTest h = new ShadowTriggerPolicyTest();
    final AtomicLong wallUs = new AtomicLong(1_700_000_000_000_000L);
    final ReplicaActivity activity = new ReplicaActivity(256, wallUs::get, line -> { });

    List<ReplicaActivity.Kind> kinds() {
        final List<ReplicaActivity.Event> e = new ArrayList<>(activity.page(0, 256).events());
        java.util.Collections.reverse(e);
        return e.stream().map(ReplicaActivity.Event::kind).toList();
    }

    ReplicaActivity.Event last(final ReplicaActivity.Kind kind) {
        for (final ReplicaActivity.Event e : activity.page(0, 256).events()) {
            if (e.kind() == kind) {
                return e;
            }
        }
        throw new AssertionError("no " + kind + " in " + kinds());
    }

    static ShadowWriter.WriteResult ok(final long bytes) {
        return new ShadowWriter.WriteResult(ShadowWriter.Reason.OK, null, null, -1, 42, "alias", bytes,
                TimeUnit.MILLISECONDS.toNanos(3), TimeUnit.MILLISECONDS.toNanos(4),
                new ShadowWriter.Purge(ShadowWriter.Purge.Kind.NOT_ATTEMPTED, -1, null));
    }

    @Test
    public void aStandbyWriteReportsTriggerSerializeHandOffAndResult() {
        final ShadowTriggerPolicy p = h.policy();
        p.activity(activity);
        p.onSnapshotAction(8192, 3, 2_000, 1);
        h.cursor = new LogCursor(8192, 2_000, 3, 0);
        assertEquals(ShadowKind.STANDBY, p.producePending());
        assertEquals(List.of(ReplicaActivity.Kind.SHADOW_TRIGGER, ReplicaActivity.Kind.SHADOW_SERIALIZED,
                ReplicaActivity.Kind.SHADOW_WRITE_STARTED), kinds());
        final ReplicaActivity.Event ser = last(ReplicaActivity.Kind.SHADOW_SERIALIZED);
        assertEquals(ShadowKind.STANDBY, ser.shadow());
        assertEquals(8192, ser.position());
        assertEquals(h.serializeLength, ser.bytes());

        h.now[0] += TimeUnit.MILLISECONDS.toNanos(7); // the write takes 7 ms of the policy's clock
        wallUs.addAndGet(7_000);
        final ShadowWriterThread.Request r = h.writer.offered.get(0);
        p.onResult(r, ok(70_000));
        final ReplicaActivity.Event done = last(ReplicaActivity.Kind.SHADOW_WRITE_DONE);
        assertEquals(ShadowKind.STANDBY, done.shadow());
        assertEquals(8192, done.position());
        assertEquals(70_000, done.bytes());
        assertEquals(7_000, done.durationUs());
        assertTrue(done.message(), done.message().contains("rec=42"));
        assertEquals(70_000, p.lastBytes(ShadowKind.STANDBY));
        assertEquals(7_000, p.lastWriteUs(ShadowKind.STANDBY));
        assertEquals(wallUs.get(), p.lastWriteWallUs(ShadowKind.STANDBY));
        assertEquals(-1, p.lastBytes(ShadowKind.ALIGNED));
    }

    @Test
    public void aFailedWriteIsCountedPerKind() {
        final ShadowTriggerPolicy p = h.policy();
        p.activity(activity);
        p.onSnapshotAction(8192, 3, 2_000, 1);
        h.cursor = new LogCursor(8192, 2_000, 3, 0);
        p.producePending();
        p.onResult(h.writer.offered.get(0), new ShadowWriter.WriteResult(ShadowWriter.Reason.ARCHIVE_REFUSED,
                "refused", null, 7, -1, null, 0, 0, 0,
                new ShadowWriter.Purge(ShadowWriter.Purge.Kind.NOT_ATTEMPTED, -1, null)));
        assertEquals(1, p.failedTotal(ShadowKind.STANDBY));
        assertEquals(0, p.failedTotal(ShadowKind.ALIGNED));
        final ReplicaActivity.Event f = last(ReplicaActivity.Kind.SHADOW_WRITE_FAILED);
        assertTrue(f.message(), f.message().contains("ARCHIVE_REFUSED"));
        assertEquals(-1, p.lastBytes(ShadowKind.STANDBY));
    }

    @Test
    public void aBusyWriterSkipIsReported() {
        final ShadowTriggerPolicy p = h.policy();
        p.activity(activity);
        h.writer.idleAtNs = Long.MAX_VALUE;
        p.onSnapshotAction(8192, 3, 2_000, 1);
        assertNull(p.producePending());
        final ReplicaActivity.Event s = last(ReplicaActivity.Kind.SHADOW_SKIPPED);
        assertEquals(ShadowKind.STANDBY, s.shadow());
        assertTrue(s.message(), s.message().contains("the writer is still writing"));
    }

    @Test
    public void aHeldAlignedReportsItsCompareThenItsWrite() {
        final Map<Long, DirectBuffer> retrieved = new HashMap<>();
        final AlignmentTrust trust = new AlignmentTrust(new AlignmentTrust.MemberSnapshots() {
            @Override
            public long[] positions() {
                return retrieved.keySet().stream().mapToLong(Long::longValue).toArray();
            }

            @Override
            public DirectBuffer payload(final long position) {
                return retrieved.get(position);
            }
        }, () -> h.now[0], 120_000, 1, 0, false);
        trust.start(true, 0);
        final ShadowTriggerPolicy p = h.policy();
        p.activity(activity);
        p.alignmentTrust(trust);
        p.onSnapshotAction(4096, 1, 1_000, 0);
        h.cursor = new LogCursor(4096, 1_000, 1, 0);
        p.producePending();
        assertTrue("held", p.holding());
        assertNull("no verdict before the member copy", p.lastVerdict());
        retrieved.put(4096L, ShadowTriggerPolicyTest.enveloped(h.serializeLength, false));
        h.now[0] += TimeUnit.SECONDS.toNanos(1);
        p.pollHeld(4096);
        assertEquals(1, h.writer.offered.size());
        assertEquals("EQUAL", p.lastVerdict());
        assertEquals(4096, p.lastVerdictPosition());
        assertEquals(wallUs.get(), p.lastVerdictWallUs());
        final List<ReplicaActivity.Kind> k = kinds();
        assertEquals(k.toString(), List.of(ReplicaActivity.Kind.SHADOW_TRIGGER,
                ReplicaActivity.Kind.SHADOW_SERIALIZED, ReplicaActivity.Kind.ORACLE_MATCH,
                ReplicaActivity.Kind.SHADOW_WRITE_STARTED), k);
        assertTrue(last(ReplicaActivity.Kind.SHADOW_SERIALIZED).message().contains("held for the member snapshot"));
    }

    @Test
    public void aDifferentMemberCopyReportsTheMismatch() {
        final Map<Long, DirectBuffer> retrieved = new HashMap<>();
        final AlignmentTrust trust = new AlignmentTrust(new AlignmentTrust.MemberSnapshots() {
            @Override
            public long[] positions() {
                return retrieved.keySet().stream().mapToLong(Long::longValue).toArray();
            }

            @Override
            public DirectBuffer payload(final long position) {
                return retrieved.get(position);
            }
        }, () -> h.now[0], 120_000, 1, 0, false);
        trust.start(true, 0);
        final ShadowTriggerPolicy p = h.policy();
        p.activity(activity);
        p.alignmentTrust(trust);
        retrieved.put(4096L, ShadowTriggerPolicyTest.enveloped(h.serializeLength, true));
        p.onSnapshotAction(4096, 1, 1_000, 0);
        h.cursor = new LogCursor(4096, 1_000, 1, 0);
        p.producePending();
        p.pollHeld(4096);
        assertTrue("the replica fences: " + h.fences, h.families.contains(FenceFamily.MISMATCH));
        assertEquals("MISMATCH", p.lastVerdict());
        assertEquals(ReplicaActivity.Severity.CRITICAL, last(ReplicaActivity.Kind.ORACLE_MISMATCH).kind().severity());
        assertTrue(h.writer.offered.isEmpty());
    }
}
