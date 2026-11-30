// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster;

import org.junit.Test;

import java.io.File;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * A crash in the middle of a repair (after the intent and evidence, after the erase, after the later-segment step) is
 * finished by the next boot: the end state equals the uninterrupted run, and the intent left without completion is
 * logged as completed by file state.
 */
public class ArchiveTailCrashMidRepairTest {

    /** A torn last frame whose predecessor straddles a page too, so the repair erases AND writes the stop. */
    private static int[] build(final ArchiveTestSupport a, final long id) throws Exception {
        final ArchiveTestSupport.Segment s = a.segment(id, 0, 0);
        s.data(1000);
        s.data(1000);
        s.data(1000);
        final int prev = s.data(3000);   // 3168..6208, straddles 4096
        final int torn = s.data(3000);   // 6208..9248, straddles 8192
        final int end = s.cursor;
        s.zero(8192, end);
        s.write();
        assertTrue(prev / 4096 != (torn - 1) / 4096);
        return new int[] {torn, end};
    }

    private static void assertRepaired(final ArchiveTestSupport a, final long id, final int torn) throws Exception {
        final ArchiveCatalogFile.Descriptor d = ArchiveCatalogFile.read(a.dir).byId(id);
        assertEquals("stop at the torn frame start", torn, d.stopPosition());
        final File seg = new File(a.dir, ArchiveSegmentScan.name(id, 0));
        assertTrue(ArchiveTestSupport.allZero(a.read(seg, torn, a.segment)));
        assertEquals(a.segment, seg.length());
        assertEquals(null, a.bootAeron());
        assertEquals(torn, a.stopOf(id));
    }

    @Test
    public void uninterruptedRun() throws Exception {
        try (ArchiveTestSupport a = new ArchiveTestSupport()) {
            a.firstBoot();
            final long id = a.addRecording(0);
            final int[] t = build(a, id);
            assertEquals("TORN", a.prepare().classes().get(id));
            assertRepaired(a, id, t[0]);
        }
    }

    @Test
    public void crashAfterEachStepIsFinishedByTheNextBoot() throws Exception {
        for (int step = 1; step <= 3; step++) {
            try (ArchiveTestSupport a = new ArchiveTestSupport()) {
                a.firstBoot();
                final long id = a.addRecording(0);
                final int[] t = build(a, id);
                a.seams.crashAfterStep = step;
                try {
                    a.prepare();
                    fail("the crash seam must throw at step " + step);
                } catch (final ArchiveBoot.SimulatedCrash expected) {
                    // the process died here
                }
                assertTrue("intent recorded before step " + step, a.bootRecord().contains("phase=intent"));
                a.seams.crashAfterStep = 0;
                a.prepare();
                assertRepaired(a, id, t[0]);
                assertTrue("step " + step + ": " + a.lines, a.lines.stream().anyMatch(
                        l -> l.contains("without completion: completed by file state")));
                assertTrue(a.bootRecord(), a.bootRecord().contains("completed_by="));
            }
        }
    }
}
