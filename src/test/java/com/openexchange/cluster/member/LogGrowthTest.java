// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.member;

import org.junit.Test;

import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

public class LogGrowthTest {

    private static final long S = TimeUnit.SECONDS.toNanos(1);
    private static final long GIB = 1L << 30;

    @Test
    public void theTimeUntilTheDiskIsFullComesFromTheLastTenMinutes() {
        final LogGrowth g = new LogGrowth();
        assertEquals(-1, g.secondsUntilFull());
        g.sample(0, 0, 100 * GIB, 200 * GIB);
        assertEquals("no growth seen yet", -1, g.secondsUntilFull());
        for (int i = 1; i <= 200; i++) { // 1 MiB/s, then 4 MiB/s
            g.sample(i * 10 * S, i <= 100 ? i * 10L << 20 : (1000L << 20) + ((i - 100) * 40L << 20), 100 * GIB, 200 * GIB);
        }
        assertEquals(4L << 20, g.bytesPerSecond());
        assertEquals(100 * GIB / (4L << 20), g.secondsUntilFull());
        assertEquals(50, g.usedPct());
        g.sample(2_010 * S, 5, 100 * GIB, 200 * GIB);
        assertEquals("another recording starts again", 0, g.bytesPerSecond());
    }

    @Test
    public void theAlarmComesAtFiveSnapshotsAndAgainFiveLater() {
        final LogGrowth g = new LogGrowth();
        g.sample(0, 0, 90 * GIB, 100 * GIB);
        g.sample(60 * S, 60L << 20, 90 * GIB, 100 * GIB);
        assertNull("the rule takes the third", g.withoutPair(4, 4, null));
        final String line = g.withoutPair(5, 5, null);
        assertNotNull(line);
        assertTrue(line, line.contains("for 5 snapshots") && line.contains("grows by 1024 KiB/s")
                && line.contains("full in about 25 hours") && line.contains("10 % is used"));
        assertNull(g.withoutPair(6, 6, null));
        assertNotNull(g.withoutPair(10, 10, null));
        assertNull(g.withoutPair(0, 0, null));
        assertNull("a former leader has none yet", g.withoutPair(8, 3, null));
        assertEquals("the metric says it all the same", 8, g.snapshotsWithoutPair());
        assertNotNull(g.withoutPair(10, 5, null));
    }

    @Test
    public void anotherMemberIsUpOnlyWhileItsLogKeepsUpAndTheAnswerIsFresh() {
        final OtherMembers o = new OtherMembers();
        assertFalse("not asked", o.up(0));
        o.look(Map.of(2, "c"), () -> 1_000, e -> 900, 100, () -> S);
        assertTrue(o.up(S));
        assertFalse("too old", o.up(S + OtherMembers.FRESH_NS + 1));
        o.look(Map.of(2, "c", 1, "b"), () -> 1_000, e -> {
            if (e.equals("b")) {
                throw new IllegalStateException("timeout");
            }
            return 899;
        }, 100, () -> S);
        assertFalse(o.up(S));
        assertEquals("member 1 does not answer, member 2 is 101 B behind", o.text(S));
        o.look(Map.of(), () -> 1_000, e -> 0, 100, () -> S);
        assertTrue("a cluster of two has nobody else", o.up(S));
        o.forget();
        assertFalse(o.up(S));
    }
}
