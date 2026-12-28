// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.shadow;

import com.openexchange.cluster.shadow.OverdueImageRule.Verdict;
import org.junit.Test;

import static org.junit.Assert.assertEquals;

public class OverdueImageRuleTest {

    @Test
    public void theThirdIsTakenByTheOneWriterWhileTheOthersKeepUp() {
        assertEquals(Verdict.SKIP, OverdueImageRule.decide(0, false, true, 99));
        assertEquals(Verdict.SKIP, OverdueImageRule.decide(1, false, true, 99));
        assertEquals(Verdict.TAKE, OverdueImageRule.decide(2, false, true, -1));
        assertEquals(Verdict.TAKE, OverdueImageRule.decide(7, false, true, 99));
    }

    @Test
    public void withAMemberAwayItWaitsUntilTheDiskFills() {
        assertEquals(Verdict.WAIT, OverdueImageRule.decide(2, false, false, 69));
        assertEquals(Verdict.TAKE_DISK, OverdueImageRule.decide(2, false, false, 70));
        assertEquals("an unknown disk is no reason", Verdict.WAIT, OverdueImageRule.decide(50, false, false, -1));
        assertEquals("still only every third", Verdict.SKIP, OverdueImageRule.decide(1, false, false, 95));
    }

    @Test
    public void oneThatFitsTheWindowIsTheThirdWhoeverIsAway() {
        assertEquals(Verdict.SKIP, OverdueImageRule.decide(1, true, false, 99));
        assertEquals(Verdict.TAKE_FITS, OverdueImageRule.decide(2, true, false, -1));
        assertEquals(Verdict.TAKE_FITS, OverdueImageRule.decide(2, true, true, 99));
    }
}
