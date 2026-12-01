// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.io.File;
import java.util.ArrayList;
import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * After a host restart at effective level 0, the newest segments are verified (at least M, and on while a verified
 * segment had damage), and the log is cut at the earliest lost write found. Damage below the window is NOT found
 * with {@code recent} (the heuristic's limit, asserted here, not hidden) and is found with {@code all}.
 */
public class HostRestartWindowTest {
    private static final int PAYLOAD = 9000;
    private ArchiveTestSupport a;
    private long id;
    private final List<ArchiveTestSupport.Segment> segs = new ArrayList<>();

    @Before
    public void setUp() throws Exception {
        a = new ArchiveTestSupport();
        a.firstBoot();
        id = a.addRecording(0);
        for (int k = 0; k < 5; k++) {
            final ArchiveTestSupport.Segment s = a.segment(id, (long)k * a.segment, 0);
            if (k < 4) {
                s.fill(PAYLOAD);
            } else {
                s.dataUntil(a.term + 20_000, PAYLOAD);
            }
            segs.add(s);
        }
    }

    @After
    public void tearDown() {
        a.close();
    }

    private void writeAll() throws Exception {
        for (final ArchiveTestSupport.Segment s : segs) {
            s.write();
        }
        a.hostRestart();
    }

    private long pos(final int segment, final int offset) {
        return (long)segment * a.segment + offset;
    }

    private void assertCutAt(final ArchiveBoot.TailReport r, final int segment, final int offset) throws Exception {
        final long c = pos(segment, offset);
        assertEquals(a.lines.toString(), "HOST_RESTART_CUT", r.classes().get(id));
        assertEquals(1, r.hostRestartCuts());
        assertEquals(java.util.Map.of(id, c), r.cutPositions());
        for (int k = segment + 1; k < segs.size(); k++) {
            assertFalse("segment " + k + " deleted", segs.get(k).file().exists());
        }
        final File cutFile = segs.get(segment).file();
        assertEquals(a.segment, cutFile.length());
        assertTrue("erased from the cut", ArchiveTestSupport.allZero(a.read(cutFile, offset, a.segment)));
        assertTrue(ArchiveLossAck.status(a.dir).pending());
        assertTrue(a.lines.toString(), a.lines.toString().contains("[ARCHIVE-HOST-RESTART] CUT archive=staging"
                + " recording=" + id + " kind=log cut_position=" + c));
        assertEquals(null, a.bootAeron());
        assertEquals(c, a.stopOf(id));
    }

    @Test
    public void damageInTheThreeNewestSegmentsCutsAtTheEarliest() throws Exception {
        segs.get(4).losePageInside(1);
        segs.get(3).losePageInside(5);
        final int at = segs.get(2).losePageInside(7);
        writeAll();
        assertCutAt(a.prepare(), 2, at);
    }

    @Test
    public void cleanNewestDamagedBelowIt() throws Exception {
        final int at = segs.get(3).losePageInside(2);
        writeAll();
        assertCutAt(a.prepare(), 3, at);
    }

    @Test
    public void damageBelowTheWindowIsNotFoundWithRecent() throws Exception {
        segs.get(1).losePageInside(3);
        writeAll();
        final ArchiveBoot.TailReport r = a.prepare();
        assertEquals("not found: the window is a heuristic", 0, r.hostRestartCuts());
        assertEquals(1, r.hostRestartVerifications());
        assertTrue(a.lines.toString(), a.lines.toString().contains("[ARCHIVE-HOST-RESTART] VERIFIED archive=staging"
                + " recording=" + id + " kind=log segments=2"));
        // nothing to cut, but after a host restart at level 0 a lost suffix reads as a clean end: still flagged
        final ArchiveLossAck.Status flag = ArchiveLossAck.status(a.dir);
        assertTrue(flag.pending());
        assertTrue(flag.healthText(), flag.healthText().contains("log ends at "));
    }

    @Test
    public void allModeFindsDamageInTheFirstSegment() throws Exception {
        a.durability = new ArchiveDurability(0, ArchiveDurability.Verify.ALL, 2, 1L << 30);
        final int at = segs.get(0).losePageInside(4);
        writeAll();
        assertCutAt(a.prepare(), 0, at);
    }

    @Test
    public void aZeroFrameHeaderWithDataAfterItIsTheCutPoint() throws Exception {
        final int frame = segs.get(4).frames.get(1);
        segs.get(4).zero(frame - frame % 4096, frame - frame % 4096 + 4096);
        writeAll();
        final ArchiveBoot.TailReport r = a.prepare();
        // the zeroed page [8192, 12288) holds the end of frame 0 and the header of frame 1: frame 0's CRC fails and
        // it has a zero page within it, so it is the first damage
        assertEquals(java.util.Map.of(id, pos(4, segs.get(4).frames.get(0))), r.cutPositions());
    }
}
