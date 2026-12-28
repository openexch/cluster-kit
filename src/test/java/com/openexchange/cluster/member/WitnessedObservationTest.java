// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.member;

import org.junit.Test;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;

/** Telling whether a pair is verified may fail; the arming, the sweep and the alarm after it still run. */
public class WitnessedObservationTest {

    @Test
    public void aFailureIsKeptAsTextAndDoesNotEscape() {
        final Runnable fails = () -> {
            throw new IllegalStateException("no recording log");
        };
        final String text = MemberShadowHousekeeping.guarded("it", "nothing", fails, null);
        assertEquals("java.lang.IllegalStateException: no recording log", text);
        assertEquals(text, MemberShadowHousekeeping.guarded("it", "nothing", fails, text));
        assertNull(MemberShadowHousekeeping.guarded("it", "nothing", () -> { }, text));
    }
}
