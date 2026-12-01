// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.log;

import com.openexchange.cluster.testkit.HashChainEngine;
import com.openexchange.cluster.testkit.ShadowRestoreRunner;
import com.openexchange.cluster.time.ClusterTime;
import org.junit.Test;

import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * The replay container accepts exactly the cluster time unit it is configured with: a term event of the other unit
 * latches UNSUPPORTED_TIME_UNIT naming both units, and a container of the right unit replays the same log.
 */
public class ReplayContainerUnitTest {

    private static final ClusterTime MS = ClusterTime.of(TimeUnit.MILLISECONDS);
    private static final ClusterTime US = ClusterTime.of(TimeUnit.MICROSECONDS);
    private static final long T_MS = 1_700_000_000_000L;

    private static ReplayContainer container(final ClusterTime time) {
        final ReplayContainer c = new ReplayContainer(new HashChainEngine(), ShadowRestoreRunner.DEFAULT_APP_VERSION,
                ShadowRestoreRunner.DEFAULT_VALIDATOR, time, ShadowTriggerListener.NONE);
        c.genesis();
        return c;
    }

    private static void term(final ReplayContainer c, final TimeUnit unit, final long timestamp) {
        c.onNewLeadershipTermEvent(0, 64, timestamp, 0, 0, 1, unit, ShadowRestoreRunner.DEFAULT_APP_VERSION);
    }

    private static ReplayStoppedException refused(final ReplayContainer c, final TimeUnit unit, final long ts) {
        try {
            term(c, unit, ts);
        } catch (final ReplayStoppedException e) {
            assertTrue(c.failed());
            return e;
        }
        fail("a " + unit + " term event was accepted");
        return null;
    }

    @Test
    public void millisecondContainerAcceptsMilliseconds() {
        final ReplayContainer c = container(MS);
        term(c, TimeUnit.MILLISECONDS, T_MS);
        assertFalse(c.failed());
        assertEquals(T_MS, c.cursor().clusterTime());
    }

    @Test
    public void microsecondContainerAcceptsMicroseconds() {
        final ReplayContainer c = container(US);
        term(c, TimeUnit.MICROSECONDS, T_MS * 1_000);
        assertFalse(c.failed());
        assertEquals(T_MS * 1_000, c.cursor().clusterTime());
    }

    @Test
    public void millisecondContainerRefusesMicrosecondsNamingBothUnits() {
        final ReplayStoppedException e = refused(container(MS), TimeUnit.MICROSECONDS, T_MS * 1_000);
        assertEquals(ReplayStoppedException.Reason.UNSUPPORTED_TIME_UNIT, e.reason());
        assertTrue(e.getMessage(), e.getMessage().contains("log=MICROSECONDS configured=MILLISECONDS"));
    }

    @Test
    public void microsecondContainerRefusesMillisecondsNamingBothUnits() {
        final ReplayStoppedException e = refused(container(US), TimeUnit.MILLISECONDS, T_MS);
        assertEquals(ReplayStoppedException.Reason.UNSUPPORTED_TIME_UNIT, e.reason());
        assertTrue(e.getMessage(), e.getMessage().contains("log=MILLISECONDS configured=MICROSECONDS"));
    }

    @Test
    public void nanosecondsAreRefusedByEither() {
        for (final ClusterTime t : new ClusterTime[] {MS, US}) {
            final ReplayStoppedException e = refused(container(t), TimeUnit.NANOSECONDS, T_MS * 1_000_000);
            assertEquals(ReplayStoppedException.Reason.UNSUPPORTED_TIME_UNIT, e.reason());
            assertTrue(e.getMessage(), e.getMessage().contains("log=NANOSECONDS configured=" + t.unit()));
        }
    }

    @Test
    public void theLatchRecoversThroughAContainerOfTheRightUnit() {
        final ReplayContainer wrong = container(MS);
        refused(wrong, TimeUnit.MICROSECONDS, T_MS * 1_000);
        // latched: nothing more is applied, the same frame again is refused by the latch
        try {
            term(wrong, TimeUnit.MILLISECONDS, T_MS);
            fail("a latched container applied a frame");
        } catch (final ReplayStoppedException expected) {
            assertTrue(wrong.failed());
        }
        final ReplayContainer right = container(US);
        term(right, TimeUnit.MICROSECONDS, T_MS * 1_000);
        assertFalse(right.failed());
        assertEquals(64, right.cursor().logPosition());
    }

    @Test
    public void aContainerNeedsAUnit() {
        try {
            new ReplayContainer(new HashChainEngine(), ShadowRestoreRunner.DEFAULT_APP_VERSION,
                    ShadowRestoreRunner.DEFAULT_VALIDATOR, null, ShadowTriggerListener.NONE);
            fail("a container without a unit was built");
        } catch (final NullPointerException expected) {
            assertEquals("time", expected.getMessage());
        }
    }
}
