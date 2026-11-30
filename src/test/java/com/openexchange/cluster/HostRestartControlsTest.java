// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.util.ArrayList;
import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * Negative controls of the host-restart path: each rule switched off through a test seam, so the bad outcome the rule
 * prevents is seen to happen, under the named failure the real tests report.
 */
public class HostRestartControlsTest {
    private static final int PAYLOAD = 9000;
    private ArchiveTestSupport a;
    private long id;
    private final List<ArchiveTestSupport.Segment> segs = new ArrayList<>();

    @Before
    public void setUp() throws Exception {
        a = new ArchiveTestSupport();
        a.firstBoot();
        id = a.addRecording(0);
        for (int k = 0; k < 4; k++) {
            final ArchiveTestSupport.Segment s = a.segment(id, (long)k * a.segment, 0);
            if (k < 3) {
                s.fill(PAYLOAD);
            } else {
                s.dataUntil(a.term, PAYLOAD);
            }
            segs.add(s);
        }
    }

    @After
    public void tearDown() {
        a.close();
    }

    private void writeAllAndRestartHost() throws Exception {
        for (final ArchiveTestSupport.Segment s : segs) {
            s.write();
        }
        a.hostRestart();
    }

    @Test
    public void bootIdIgnoredReplaysAZeroFrameAfterAHostRestart() throws Exception {
        final int frame = segs.get(2).frames.get(3);
        segs.get(2).zero(frame, frame + 32); // a lost header below the last segment
        writeAllAndRestartHost();
        a.seams.bootIdIgnored = true;
        final ArchiveBoot.TailReport r = a.prepare();
        assertEquals("zero frame replayed after host restart: nothing cut", 0, r.hostRestartCuts());
        assertFalse(r.hostRestart());
    }

    @Test
    public void bootIdHonouredCutsAtTheZeroFrame() throws Exception {
        final int frame = segs.get(2).frames.get(3);
        segs.get(2).zero(frame, frame + 32);
        writeAllAndRestartHost();
        final ArchiveBoot.TailReport r = a.prepare();
        assertEquals(java.util.Map.of(id, 2L * a.segment + frame), r.cutPositions());
    }

    @Test
    public void cutWithoutTheLostPageSignatureRemovesDamageThatIsPresent() throws Exception {
        segs.get(3).poke(segs.get(3).frames.get(2) + 500, (byte)0x55);
        writeAllAndRestartHost();
        final ArchiveBoot.Refused r = a.refused();
        assertEquals("HOST_RESTART_UNEXPLAINED_DAMAGE", r.reason());
        a.seams.cutWithoutLostPage = true;
        assertEquals("removed a frame without the lost-page signature", 1, a.prepare().hostRestartCuts());
    }

    @Test
    public void laterSegmentFilesKept() throws Exception {
        final int at = segs.get(2).losePageInside(2);
        writeAllAndRestartHost();
        a.seams.keepLaterSegments = true;
        assertEquals(1, a.prepare().hostRestartCuts());
        assertTrue("later segment files survived", segs.get(3).file().exists());
        // a follower extends the cut log from the cut; its first roll-over meets the surviving file
        final long cut = 2L * a.segment + at;
        final List<String> errors = a.extend(id, cut, 3L * a.segment - cut + 8192);
        assertTrue("segment file already exists: " + errors,
                errors.stream().anyMatch(e -> e.contains("segment file already exists")));
    }

    @Test
    public void laterSegmentFilesDeletedTheExtensionRollsOver() throws Exception {
        final int at = segs.get(2).losePageInside(2);
        writeAllAndRestartHost();
        assertEquals(1, a.prepare().hostRestartCuts());
        final long cut = 2L * a.segment + at;
        final List<String> errors = a.extend(id, cut, 3L * a.segment - cut + 8192);
        assertTrue("no archive error on the roll-over: " + errors, errors.isEmpty());
        assertTrue(segs.get(3).file().exists());
    }

    @Test
    public void stopWrittenBeforeTheEraseAndACrashLeaveLaterSegments() throws Exception {
        segs.get(2).losePageInside(2);
        writeAllAndRestartHost();
        a.seams.stopBeforeErase = true;
        a.seams.crashAfterStep = 2;
        try {
            a.prepare();
            fail("the crash seam must throw");
        } catch (final ArchiveBoot.SimulatedCrash expected) {
            // died after the erase, before the later segments were deleted
        }
        a.seams.stopBeforeErase = false;
        a.seams.crashAfterStep = 0;
        assertTrue("later segment files survived a crash: the stop removed the recording from selection",
                segs.get(3).file().exists());
        // the stale-catalog rule (a stop with a segment file above it) still keeps such a member out
        assertEquals("HOST_RESTART_CATALOG_STALE", a.refused().reason());
    }

    @Test
    public void flagOffLeavesTheLossUnflagged() throws Exception {
        segs.get(3).losePageInside(1);
        writeAllAndRestartHost();
        a.seams.flagOff = true;
        assertEquals(1, a.prepare().hostRestartCuts());
        assertFalse("loss not flagged", ArchiveLossAck.status(a.dir).pending());
    }

    @Test
    public void windowStoppingAtMMissesDamageBelowIt() throws Exception {
        segs.get(3).losePageInside(1);
        segs.get(2).losePageInside(1);
        final int deepest = segs.get(1).losePageInside(1);
        writeAllAndRestartHost();
        a.seams.windowStopsAtM = true;
        final long cut = a.prepare().cutPositions().get(id);
        assertTrue("damage below the window missed: cut " + cut + " above " + (a.segment + deepest),
                cut > a.segment + deepest);
    }
}
