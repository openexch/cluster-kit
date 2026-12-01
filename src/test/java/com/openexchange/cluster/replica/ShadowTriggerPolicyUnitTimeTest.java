// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.replica;

import com.openexchange.cluster.log.LogCursor;
import com.openexchange.cluster.shadow.ShadowKind;
import com.openexchange.cluster.time.ClusterTime;
import org.junit.Test;

import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;

/**
 * The LOCAL fallback ({@code SHADOW_STANDBY_FALLBACK_MINUTES}, held in ms) fires after the same span of cluster time
 * on a millisecond and on a microsecond log: the setting is converted into the log's unit once.
 */
public class ShadowTriggerPolicyUnitTimeTest {

    private static final long T0_MS = 1_700_000_000_000L;

    private static void row(final ClusterTime time) {
        final ShadowTriggerPolicyTest h = new ShadowTriggerPolicyTest();
        h.time = time;
        h.cursor = new LogCursor(4096, time.fromEpochMillis(T0_MS), 1, 0);
        final ShadowTriggerPolicy p = h.policy();
        final long fallback = time.millis(ShadowTriggerPolicyTest.FALLBACK_MS);

        h.frame(p, 5000, time.fromEpochMillis(T0_MS + 60_000));
        assertFalse(time + ": LOCAL one minute in (fallback is 30 minutes)", p.hasPending());
        h.frame(p, 5500, time.fromEpochMillis(T0_MS) + fallback - 1);
        assertFalse(time + ": LOCAL one unit before the deadline", p.hasPending());
        h.frame(p, 6000, time.fromEpochMillis(T0_MS) + fallback);
        assertEquals(time + ": LOCAL at the deadline", ShadowKind.LOCAL, p.pendingKind());
        assertEquals(ShadowKind.LOCAL, p.producePending());
        assertEquals(1, p.fallbackTotal());

        // an action frame restarts the deadline, in the log's unit
        final long action = time.fromEpochMillis(T0_MS) + 2 * fallback - time.millis(5);
        p.onSnapshotAction(7000, 1, action, 1);
        p.producePending();
        h.frame(p, 7100, time.fromEpochMillis(T0_MS) + 2 * fallback + time.millis(10));
        assertFalse(time + ": an action frame did not restart the LOCAL deadline", p.hasPending());
        h.frame(p, 7200, action + fallback);
        assertEquals(time + ": LOCAL a full fallback after the action", ShadowKind.LOCAL, p.pendingKind());
    }

    @Test
    public void millisecondsRow() {
        row(ClusterTime.of(TimeUnit.MILLISECONDS));
    }

    @Test
    public void microsecondsRow() {
        row(ClusterTime.of(TimeUnit.MICROSECONDS));
    }
}
