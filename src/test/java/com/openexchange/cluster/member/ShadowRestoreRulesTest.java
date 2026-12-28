// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.member;

import com.openexchange.cluster.journal.JournalTail;
import com.openexchange.cluster.shadow.ShadowHeader;
import org.junit.Test;

import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * The pure rules of the restore: one recording under a tail, the precondition of a virtual genesis, and when a skip is
 * safe for the local journal.
 */
public class ShadowRestoreRulesTest {

    @Test
    public void singleRecordingPrecondition() {
        final List<ShadowRestore.Term> one = List.of(
                new ShadowRestore.Term(0, 0, 5, 1000),
                new ShadowRestore.Term(1, 1000, 5, Long.MAX_VALUE));
        assertNull(ShadowRestore.singleRecording(one, 500, 2000));
        assertNull(ShadowRestore.virtualGenesisPrecondition(one, 0, 2000));
        final List<ShadowRestore.Term> two = List.of(
                new ShadowRestore.Term(0, 0, 5, 1000),
                new ShadowRestore.Term(1, 1000, 6, Long.MAX_VALUE));
        assertEquals("tail range (500,2000] spans recordings 5,6: unsupported",
                ShadowRestore.singleRecording(two, 500, 2000));
        assertNull("a tail inside the second term only needs its recording", ShadowRestore.singleRecording(two, 1000,
                2000));
        assertNull("frames ending at the base belong to the earlier term", ShadowRestore.singleRecording(two, 0, 1000));
        assertEquals("the tail replays the recording the precondition named", 5, ShadowRestore.rangeRecording(two, 0,
                1000));
        assertEquals(6, ShadowRestore.rangeRecording(two, 1000, 2000));
        assertEquals(-1, ShadowRestore.rangeRecording(two, 500, 2000));
        assertEquals("log recording starts at 64", ShadowRestore.virtualGenesisPrecondition(one, 64, 2000));
        assertEquals("tail range (0,2000] spans recordings 5,6: unsupported",
                ShadowRestore.virtualGenesisPrecondition(two, 0, 2000));
        assertEquals("oldest term entry starts at 1000", ShadowRestore.virtualGenesisPrecondition(
                List.of(new ShadowRestore.Term(1, 1000, 5, Long.MAX_VALUE)), 0, 2000));
    }

    @Test
    public void skipSafeRule() {
        final ShadowHeader off = header(0, 9);
        final ShadowHeader on = header(1, 9);
        assertTrue("journaling off: always skip-safe", ShadowRestore.skipSafe(off, new JournalTail.NoJournal(0)));
        assertTrue(ShadowRestore.skipSafe(on, new JournalTail.Known(9, 1, 0)));
        assertTrue(ShadowRestore.skipSafe(on, new JournalTail.Known(10, 2, 0)));
        assertEquals(false, ShadowRestore.skipSafe(on, new JournalTail.Known(8, 1, 0)));
        assertEquals(false, ShadowRestore.skipSafe(on, new JournalTail.NoJournal(0)));
        assertEquals(false, ShadowRestore.skipSafe(on, new JournalTail.Unknown("archive down")));
        assertEquals(false, ShadowRestore.skipSafe(on, null));
    }

    private static ShadowHeader header(final int journalEnabled, final long journalSeq) {
        return new ShadowHeader(1, 0, 1, 1, 1, 1, 0x5EEDL, 4096, 0, 0, 1, journalEnabled, journalSeq, 64, 0, 64, 5);
    }
}
