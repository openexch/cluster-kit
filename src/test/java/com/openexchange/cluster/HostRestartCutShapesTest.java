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

    // ------------------------------------------------------------------ a proven loss of the member's log

    /** A member whose log ends at {@code end}, with a recording log that holds a term base at {@code recorded}. */
    private void member(final long recorded) throws Exception {
        a.role = ArchiveRole.CORE;
        a.clusterDir = new File(a.root, "cluster");
        assertTrue(a.clusterDir.mkdirs());
        try (RecordingLog rl = new RecordingLog(a.clusterDir, true)) {
            rl.appendTerm(id, 0, 0, 1);
            if (recorded > 0) {
                rl.appendTerm(id, 1, recorded, 2);
            }
        }
    }

    /** The host state file says that every run since the host booted used {@code level}. */
    private void hostRanAt(final int level) throws Exception {
        final java.nio.file.Path host = a.dir.toPath().resolve(ArchiveBoot.HOST_FILE);
        final ArchiveBoot.HostState was = ArchiveBoot.HostState.parse(Files.readAllBytes(host));
        final List<String> lines = new ArrayList<>();
        for (final String[] kv : ArchiveKvFile.read(Files.readAllBytes(host), null)) {
            lines.add(kv[0] + "=" + (kv[1].equals(String.valueOf(was.minLevel())) && kv[0].contains("level")
                    ? String.valueOf(level) : kv[1]));
        }
        Files.write(host, ArchiveKvFile.seal(lines));
    }

    private void writeAll() throws Exception {
        for (final ArchiveTestSupport.Segment s : segs) {
            s.write();
        }
    }

    /** Refused with exit 78 on a process restart and after a host restart at levels 1 and 2, files unchanged. */
    private void assertLogDataMissing(final long end, final long recorded) throws Exception {
        for (int level = 0; level <= 2; level++) {
            a.durability = ArchiveTestSupport.durability(level);
            if (level > 0) {
                hostRanAt(level);
                a.hostRestart();
            }
            final TreeMap<String, String> before = a.digests();
            final ArchiveBoot.Refused r = a.refused();
            assertEquals("level " + level + ": " + r.line(), "LOG_DATA_MISSING", r.reason());
            assertTrue(r.line(), r.line().contains("end_position=" + end + " recorded_position=" + recorded));
            assertEquals(EngineLifecycle.EXIT_CONFIG, r.exitCode());
            assertEquals("nothing touched", before, a.digests());
        }
    }

    @Test
    public void aLogWithoutAnySegmentFileBelowItsTermBaseIsRefused() throws Exception {
        loseEverySegment();
        member(a.term);
        assertLogDataMissing(0, a.term);
    }

    @Test
    public void aLogThatLostItsNewestSegmentIsRefused() throws Exception {
        build(2, a.term);
        writeAll();
        Files.delete(segs.get(2).file().toPath());
        member(2L * a.segment + 4096);
        assertLogDataMissing(2L * a.segment, 2L * a.segment + 4096);
    }

    @Test
    public void aLogWhoseNewestSegmentReadsAsZerosIsRefused() throws Exception {
        build(1, a.term);
        writeAll();
        Files.write(segs.get(1).file().toPath(), new byte[a.segment]);
        member(a.segment + 4096L);
        assertLogDataMissing(a.segment, a.segment + 4096L);
    }

    @Test
    public void aLogBelowItsNewestSnapshotIsRefused() throws Exception {
        build(1, a.term);
        writeAll();
        Files.delete(segs.get(1).file().toPath());
        member(0);
        try (RecordingLog rl = new RecordingLog(a.clusterDir, false)) {
            rl.appendSnapshot(77, 0, 0, a.segment + 4096L, 2, -1);
        }
        final ArchiveBoot.Refused r = a.refused();
        assertEquals("LOG_DATA_MISSING", r.reason());
    }

    @Test
    public void aCleanlyStoppedLogWhoseFilesAreGoneIsRefused() throws Exception {
        build(1, a.term);
        writeAll();
        CatalogFixture.stop(a.dir, id, a.segment + a.term);
        member(0); // one term: only the stop position knows that there was data
        assertFalse(a.prepare().hostRestart());
        for (final ArchiveTestSupport.Segment s : segs) {
            Files.delete(s.file().toPath());
        }
        final ArchiveBoot.Refused r = a.refused();
        assertEquals("LOG_DATA_MISSING", r.reason());
        assertTrue(r.line(), r.line().contains("end_position=0") && r.line().contains("stop_position="
                + (a.segment + a.term)));
        a.hostRestart(); // level 0
        assertEquals("LOG_DATA_MISSING", a.refused().reason());
    }

    /**
     * What a member leaves when it dies at each point between the log write, the roll-over and the recording log
     * entry: the term base is at most the end of the data, and every such archive starts without a flag.
     */
    @Test
    public void aMemberKilledAnywhereAroundATermBaseStarts() throws Exception {
        build(1, a.term);
        final long end = a.segment + a.term;
        writeAll();
        member(end); // the entry is written once the log is recorded up to it, and not one byte more
        assertEquals(1, a.prepare().classes().size());
        // the roll-over: the term base at the end of a full segment, the next file not there, empty, or all zeros
        final File next = segs.get(1).file();
        Files.delete(next.toPath());
        org.agrona.IoUtil.delete(a.clusterDir, true);
        member(a.segment);
        assertFalse(a.prepare().hostRestart());
        Files.createFile(next.toPath());
        a.prepare();
        Files.write(next.toPath(), new byte[a.segment]);
        a.prepare();
        // cleanly stopped at that position, with and without the next file
        CatalogFixture.stop(a.dir, id, a.segment);
        a.prepare();
        Files.delete(next.toPath());
        a.prepare();
        assertFalse(a.lines.toString(), ArchiveLossAck.status(a.dir).pending());
    }

    @Test
    public void aNewLogWithATermBaseAtItsStartIsOnlyFlagged() throws Exception {
        a.firstBoot();
        id = a.addRecording(0); // died before the first segment file
        member(0);
        a.prepare();
        final ArchiveLossAck.Status flag = ArchiveLossAck.status(a.dir);
        assertEquals("recording " + id + " has no segment file", flag.healthText().split("; ")[1]);
    }

    @Test
    public void theFlagNamesTheLogPositionTheRecordingLogStillHolds() throws Exception {
        loseEverySegment();
        a.role = ArchiveRole.CORE;
        a.clusterDir = new File(a.root, "cluster");
        assertTrue(a.clusterDir.mkdirs());
        try (RecordingLog rl = new RecordingLog(a.clusterDir, true)) {
            rl.appendSnapshot(77, 0, 0, a.term, 2, -1); // no term names this recording as the log: no proof
        }
        a.prepare();
        final ArchiveLossAck.Status flag = ArchiveLossAck.status(a.dir);
        assertEquals(String.valueOf(a.term), ArchiveBoot.token(flag.cuts().get(0), "recorded_position"));
        assertTrue(flag.healthText(), flag.healthText().contains("has no segment file (the recording log holds"
                + " position " + a.term + ")"));
    }

    // ------------------------------------------------------------------ this boot's own interrupted cut

    private void interruptedCutAtTheStart(final int level, final int step) throws Exception {
        a.durability = ArchiveTestSupport.durability(level);
        build(level == 0 ? 1 : 0, level == 0 ? a.term : 9_032);
        segs.get(0).zero(0, 4096); // the first write is lost: the cut deletes the first segment file
        writeAllAndRestartHost();
        a.seams.crashAfterStep = step;
        try {
            a.prepare();
            throw new AssertionError("the crash seam must throw");
        } catch (final ArchiveBoot.SimulatedCrash expected) {
            // the segment file is deleted, the stop position not written
        }
        a.seams.crashAfterStep = 0;
        assertFalse(segs.get(0).file().exists());
        final ArchiveBoot.TailReport r = a.prepare();
        final ArchiveLossAck.Status flag = ArchiveLossAck.status(a.dir);
        for (final String cut : flag.cuts()) {
            assertNull("no missing file is reported: " + cut, ArchiveBoot.token(cut, "no_segment_file"));
        }
        assertEquals("one loss, one entry: " + flag.cuts(), level == 0 ? 1 : 0, flag.cuts().size());
        assertEquals("the cut is finished", 0, a.stopOf(id));
        assertEquals(a.bootRecord(), 0L, openIntents());
        assertNull(a.bootAeron());
        assertTrue(r.hostRestart());
    }

    private long openIntents() throws Exception {
        final java.util.Set<String> open = new java.util.HashSet<>();
        for (final String line : a.bootRecord().split("\n")) {
            if ("intent".equals(ArchiveBoot.token(line, "phase"))) {
                open.add(ArchiveBoot.token(line, "event"));
            } else if ("done".equals(ArchiveBoot.token(line, "phase"))) {
                open.remove(ArchiveBoot.token(line, "event"));
            }
        }
        return open.size();
    }

    @Test
    public void anInterruptedCutAtLevel1IsFinishedWithoutAFlag() throws Exception {
        interruptedCutAtTheStart(1, 2);
    }

    @Test
    public void anInterruptedCutAtLevel0IsFinishedUnderItsOneEntry() throws Exception {
        interruptedCutAtTheStart(0, 3);
    }

    // ------------------------------------------------------------------ an unfinished snapshot

    private void snapshotWithoutAFrame(final int level, final boolean named) throws Exception {
        a.durability = ArchiveTestSupport.durability(level);
        build(0, a.term);
        writeAll();
        final long snapshot = a.addRecording(0, 106);
        member(0);
        if (named) {
            try (RecordingLog rl = new RecordingLog(a.clusterDir, false)) {
                rl.appendSnapshot(snapshot, 0, 0, 4096, 2, 0);
            }
        }
        if (level == 0) {
            a.hostRestart();
        }
        a.prepare();
        final boolean flagged = ArchiveLossAck.status(a.dir).cuts().stream()
                .anyMatch(c -> String.valueOf(snapshot).equals(ArchiveBoot.token(c, "recording")));
        assertEquals(a.lines.toString(), named, flagged);
        assertEquals(!named, a.lines.stream().anyMatch(l -> l.contains("recording=" + snapshot + " ")
                && l.contains("an unfinished snapshot")));
    }

    @Test
    public void aSnapshotThatNeverHeldAFrameIsNotFlagged() throws Exception {
        snapshotWithoutAFrame(1, false);
    }

    @Test
    public void aSnapshotThatNeverHeldAFrameIsNotFlaggedAtLevel0() throws Exception {
        snapshotWithoutAFrame(0, false);
    }

    @Test
    public void aSnapshotTheRecordingLogNamesIsFlagged() throws Exception {
        snapshotWithoutAFrame(1, true);
    }
}
