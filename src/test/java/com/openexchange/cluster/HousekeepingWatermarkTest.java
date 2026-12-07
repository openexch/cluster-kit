// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster;

import org.junit.Test;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * The watermark argument, which nearly shipped as the outage that caused it.
 *
 * <p>The historical call site passes a bare {@code "2"} in the third slot (a
 * long dead {@code snapshotsToKeep}). Read positionally, that parses cleanly as
 * a log position and means "purge nothing" — the log grows unbounded and the
 * disk fills, which is precisely 2026-07-25, reintroduced by an argument nobody
 * changed. Naming the flag is what makes that impossible.
 */
public class HousekeepingWatermarkTest {

    private static long parse(final String... args) throws Exception {
        final Method m = ArchiveHousekeeping.class.getDeclaredMethod("watermarkFrom", String[].class);
        m.setAccessible(true);
        return (long) m.invoke(null, (Object) args);
    }

    @Test
    public void namedFlagIsRead() throws Exception {
        assertEquals(1317464576L, parse("/dir", "/aeron", "--watermark=1317464576"));
    }

    @Test
    public void legacyPositionalArgumentIsNotAWatermark() throws Exception {
        // "2" parses as a position. If it were read as one, the purge would stop
        // dead and the disk would fill.
        assertEquals(Long.MAX_VALUE, parse("/dir", "/aeron", "2"));
    }

    @Test
    public void absentFlagMeansNoExternalConstraint() throws Exception {
        assertEquals(Long.MAX_VALUE, parse("/dir", "/aeron"));
    }

    @Test
    public void flagIsFoundAfterLeftoverPositionals() throws Exception {
        assertEquals(42L, parse("/dir", "/aeron", "2", "--watermark=42"));
    }

    // A negative watermark is a caller bug: no log position is negative. It is
    // refused, never read as "no external constraint", so a broken caller cannot
    // purge further than the consumers it was meant to protect.
    @Test
    public void negativeWatermarkIsRefused() throws Exception {
        assertRefused("negative --watermark=value: -1", "/dir", "/aeron", "--watermark=-1");
        assertRefused("negative --watermark=value: " + Long.MIN_VALUE,
                "/dir", "/aeron", "--watermark=" + Long.MIN_VALUE);
    }

    @Test
    public void unparseableWatermarkIsRefused() throws Exception {
        assertRefused("unparseable --watermark=value: abc", "/dir", "/aeron", "--watermark=abc");
        assertRefused("unparseable --watermark=value: ", "/dir", "/aeron", "--watermark=");
    }

    private static void assertRefused(final String message, final String... args) throws Exception {
        try {
            final long parsed = parse(args);
            fail("expected a refusal, got " + parsed);
        } catch (final InvocationTargetException e) {
            assertTrue(e.getCause() instanceof IllegalArgumentException);
            assertTrue(e.getCause().getMessage(), e.getCause().getMessage().startsWith(message));
        }
    }

    @Test
    public void zeroWatermarkPurgesNothing() throws Exception {
        // Zero is a legitimate value: "no consumer has passed anything yet".
        assertEquals(0L, parse("/dir", "/aeron", "--watermark=0"));
    }
}
