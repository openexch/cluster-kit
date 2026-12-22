// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster;

import io.aeron.archive.CatalogFixture;
import io.aeron.cluster.RecordingLog;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.io.File;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * The shapes of a host-restart cut and the forced levels: a cut at a missing segment, at a segment base, at the
 * recording start; at level 1 the one unforced block is cut without a flag and anything below it refused; every
 * level-0 host restart is flagged and its end checked like a cut; a catalog stop older than the data is refused.
 */
public class HostRestartCutShapesTest {
    private static final int PAYLOAD = 9000;
    private ArchiveTestSupport a;
    private long id;
    private final List<ArchiveTestSupport.Segment> segs = new ArrayList<>();

    @Before
    public void setUp() throws Exception {
        a = new ArchiveTestSupport();
    }

    @After
    public void tearDown() {
        a.close();
    }

    /** {@code full} full segments, then one holding {@code lastBytes} of frames. */
    private void build(final int full, final int lastBytes) throws Exception {
        a.firstBoot();
        id = a.addRecording(0);
        for (int k = 0; k <= full; k++) {
            final ArchiveTestSupport.Segment s = a.segment(id, (long)k * a.segment, 0);
            if (k < full) {
                s.fill(PAYLOAD);
            } else {
                s.dataUntil(lastBytes, PAYLOAD);
            }
            segs.add(s);
        }
    }

    private void writeAllAndRestartHost() throws Exception {
        for (final ArchiveTestSupport.Segment s : segs) {
            s.write();
        }
        a.hostRestart();
    }

    private void assertCut(final ArchiveBoot.TailReport r, final long c) {
        assertEquals(a.lines.toString(), Map.of(id, c), r.cutPositions());
        assertNull(a.bootAeron());
        assertEquals(c, a.stopOf(id));
        assertTrue(ArchiveLossAck.status(a.dir).healthText().contains("cut at " + c));
    }

    @Test
    public void missingSegmentFileIsTheCut() throws Exception {
        build(3, a.term);
        writeAllAndRestartHost();
        Files.delete(segs.get(1).file().toPath());
        final ArchiveBoot.TailReport r = a.prepare();
        assertCut(r, a.segment);
        assertTrue("the segment below the gap is kept whole", segs.get(0).file().exists());
        assertFalse(segs.get(2).file().exists());
        assertFalse(segs.get(3).file().exists());
    }

    @Test
    public void cutAtASegmentBaseDeletesThatSegment() throws Exception {
        build(3, a.term);
        segs.get(2).zero(0, 4096); // the first frame header of segment 2 lost
        writeAllAndRestartHost();
        final ArchiveBoot.TailReport r = a.prepare();
        assertCut(r, 2L * a.segment);
        assertFalse(segs.get(2).file().exists());
        assertFalse(segs.get(3).file().exists());
        assertTrue(segs.get(1).file().exists());
    }

    @Test
    public void cutAtTheRecordingStartDeletesEverySegment() throws Exception {
        build(1, a.term);
        segs.get(0).zero(0, 4096);
        writeAllAndRestartHost();
        final ArchiveBoot.TailReport r = a.prepare();
        assertCut(r, 0);
        assertFalse(segs.get(0).file().exists());
        assertFalse(segs.get(1).file().exists());
    }

    @Test
    public void level1CutsTheUnforcedBlockWithoutAFlag() throws Exception {
        a.durability = ArchiveTestSupport.durability(1);
        build(1, a.term + 30_000);
        final int lastIndex = segs.get(1).frames.size() - 1;
        final int at = segs.get(1).losePageInside(lastIndex);
        writeAllAndRestartHost();
        final ArchiveBoot.TailReport r = a.prepare();
        assertEquals(a.lines.toString(), "INFLIGHT_BLOCK", r.classes().get(id));
        assertEquals(1, r.tailRepairs());
        assertEquals("not a loss: nothing removed was acknowledged", 0, r.hostRestartCuts());
        assertFalse(ArchiveLossAck.status(a.dir).pending());
        assertNull(a.bootAeron());
        assertEquals(a.segment + at, a.stopOf(id));
    }

    @Test
    public void level1DamageBelowTheTailIsRefused() throws Exception {
        a.durability = ArchiveTestSupport.durability(1);
        build(1, a.term + 30_000);
        segs.get(1).losePageInside(1); // in the first term of the last segment, the data runs on into the next
        writeAllAndRestartHost();
        final TreeMap<String, String> before = a.digests();
        assertEquals("HOST_RESTART_DAMAGE_BELOW_TAIL", a.refused().reason());
        assertEquals(before, a.digests());
    }

    @Test
    public void level1InflightControlOffRefusesAsDataAfterTheTail() throws Exception {
        a.durability = ArchiveTestSupport.durability(1);
        build(1, a.term + 30_000);
        final int frame = segs.get(1).frames.get(segs.get(1).frames.size() - 1);
        segs.get(1).zero(frame, frame + 32);
        writeAllAndRestartHost();
        a.seams.inflightOff = true;
        assertEquals("DATA_AFTER_TAIL", a.refused().reason());
    }

    @Test
    public void everyLevel0HostRestartIsFlaggedEvenWithNothingToCut() throws Exception {
        build(1, a.term);
        writeAllAndRestartHost();
        final ArchiveBoot.TailReport r = a.prepare();
        assertEquals(0, r.hostRestartCuts());
        final ArchiveLossAck.Status flag = ArchiveLossAck.status(a.dir);
        assertTrue(flag.pending());
        assertTrue(flag.healthText(), flag.healthText().contains("log ends at " + (a.segment + a.term)));
        // the same host boot again: no host restart, nothing new is flagged
        a.prepare();
        assertEquals(1, ArchiveLossAck.status(a.dir).cuts().size());
    }

    @Test
    public void level0EndBelowTheNewestSnapshotIsRefused() throws Exception {
        a.role = ArchiveRole.CORE;
        a.clusterDir = new File(a.root, "cluster");
        a.clusterDir.mkdirs();
        build(1, a.term);
        final long snap = a.addRecording(0, 107);
        final ArchiveTestSupport.Segment s = a.segment(snap, 0, 0, 107);
        s.data(PAYLOAD);
        s.write();
        CatalogFixture.stop(a.dir, snap, s.cursor);
        try (RecordingLog rl = new RecordingLog(a.clusterDir, true)) {
            rl.appendTerm(id, 0, 0, 1);
            rl.appendSnapshot(snap, 0, 0, a.segment + a.term + 4096, 2, -1); // above where the log ends
        }
        writeAllAndRestartHost();
        final ArchiveBoot.Refused r = a.refused();
        assertEquals("HOST_RESTART_CUT_BELOW_SNAPSHOT", r.reason());
        assertTrue(r.line(), r.line().contains("end_position=" + (a.segment + a.term)));
    }

    @Test
    public void staleCatalogStopIsRefusedAfterAHostRestart() throws Exception {
        build(1, a.term);
        for (final ArchiveTestSupport.Segment s : segs) {
            s.write();
        }
        CatalogFixture.stop(a.dir, id, a.segment + 4L * PAYLOAD); // older than the data on disk
        a.prepare(); // same host boot: stopped recordings are never read
        a.hostRestart();
        final TreeMap<String, String> before = a.digests();
        final ArchiveBoot.Refused r = a.refused();
        assertEquals("HOST_RESTART_CATALOG_STALE", r.reason());
        assertTrue(r.line(), r.line().contains("data_after_stop_at="));
        assertEquals(before, a.digests());
    }

    @Test
    public void segmentFileAboveTheStopIsRefusedAfterAHostRestart() throws Exception {
        build(2, a.term);
        for (final ArchiveTestSupport.Segment s : segs) {
            s.write();
        }
        CatalogFixture.stop(a.dir, id, a.segment); // the end of segment 0... but segments 1 and 2 hold data
        a.hostRestart();
        final ArchiveBoot.Refused r = a.refused();
        assertEquals("HOST_RESTART_CATALOG_STALE", r.reason());
        assertTrue(r.line(), r.line().contains("segment_file_above_stop=" + segs.get(2).file().getName()));
    }

    /** A recording that filled a segment and more, then lost every segment file; its descriptor is still active. */
    private void loseEverySegment() throws Exception {
        build(1, a.term);
        for (final ArchiveTestSupport.Segment s : segs) {
            s.write();
            Files.delete(s.file().toPath());
        }
    }

    private void assertFlaggedWithoutSegments(final ArchiveBoot.TailReport r) {
        assertEquals("EMPTY", r.classes().get(id));
        assertEquals("nothing is cut", 0, r.hostRestartCuts());
        final ArchiveLossAck.Status flag = ArchiveLossAck.status(a.dir);
        assertTrue("flagged: " + a.lines, flag.pending());
        assertTrue(flag.healthText(), flag.healthText().contains("recording " + id + " has no segment file"));
        assertNull("the archive still launches", a.bootAeron());
        a.prepare();
        assertEquals("one flag for one loss", 1, ArchiveLossAck.status(a.dir).cuts().size());
    }

    @Test
    public void level1FlagsAnActiveRecordingWithoutAnySegmentFile() throws Exception {
        a.durability = ArchiveTestSupport.durability(1);
        loseEverySegment();
        a.hostRestart();
        assertFlaggedWithoutSegments(a.prepare());
    }

    @Test
    public void level2FlagsAnActiveRecordingWithoutAnySegmentFile() throws Exception {
        a.durability = ArchiveTestSupport.durability(2);
        loseEverySegment();
        a.hostRestart();
        assertFlaggedWithoutSegments(a.prepare());
    }

    @Test
    public void aProcessRestartFlagsAnActiveRecordingWithoutAnySegmentFile() throws Exception {
        loseEverySegment();
        final ArchiveBoot.TailReport r = a.prepare();
        assertFalse("the host stayed up", r.hostRestart());
        final String text = ArchiveLossAck.status(a.dir).healthText();
        assertFlaggedWithoutSegments(r);
        assertFalse("the host did not restart: " + text, text.contains("host restart"));
    }

    @Test
    public void aRecordingWhoseSegmentFileHoldsNoFrameIsNotFlagged() throws Exception {
        a.firstBoot();
        id = a.addRecording(0);
        a.segment(id, 0, 0).write(); // the archive creates the file before the first frame
        final ArchiveBoot.TailReport r = a.prepare();
        assertEquals("EMPTY", r.classes().get(id));
        assertFalse(a.lines.toString(), ArchiveLossAck.status(a.dir).pending());
    }

    @Test
    public void aFreshArchiveRaisesNoFlag() {
        a.firstBoot();
        assertFalse(ArchiveLossAck.status(a.dir).pending());
        a.prepare();
        assertFalse(ArchiveLossAck.status(a.dir).pending());
    }

    @Test
    public void theFlagNamesTheLogPositionTheRecordingLogStillHolds() throws Exception {
        a.durability = ArchiveTestSupport.durability(1);
        a.role = ArchiveRole.CORE;
        a.clusterDir = new File(a.root, "cluster");
        assertTrue(a.clusterDir.mkdirs());
        loseEverySegment();
        try (RecordingLog rl = new RecordingLog(a.clusterDir, true)) {
            rl.appendTerm(id, 0, 0, 1);
            rl.appendTerm(id, 1, a.term, 2);
        }
        a.prepare();
        final String cut = ArchiveLossAck.status(a.dir).cuts().get(0);
        assertEquals(cut, String.valueOf(a.term), ArchiveBoot.token(cut, "recorded_position"));
    }
}
