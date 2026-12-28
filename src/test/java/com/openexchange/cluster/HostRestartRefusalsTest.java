// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster;

import io.aeron.archive.CatalogFixture;
import io.aeron.cluster.RecordingLog;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.io.File;
import java.io.RandomAccessFile;
import java.nio.ByteOrder;
import java.util.Set;
import java.util.TreeMap;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * The host-restart refusals that keep a member out instead of cutting, read from local files before launch (a real
 * {@link RecordingLog} and catalogs Aeron built): a cut below the newest snapshot or below the last term base, a
 * damaged snapshot the recovery plan would load, damage that is not a lost write, an odd segment, a journal kind
 * whose continuity is not shown, and a cut below every peer's log start. Each changes no file.
 */
public class HostRestartRefusalsTest {
    private static final int PAYLOAD = 9000;
    private ArchiveTestSupport a;
    private File clusterDir;
    private long log;
    private ArchiveTestSupport.Segment s0;
    private ArchiveTestSupport.Segment s1;

    @Before
    public void setUp() throws Exception {
        a = new ArchiveTestSupport();
        clusterDir = new File(a.root, "cluster");
        clusterDir.mkdirs();
        a.clusterDir = clusterDir;
        a.role = ArchiveRole.CORE;
        a.firstBoot();
        log = a.addRecording(0);
        s0 = a.segment(log, 0, 0);
        s0.fill(PAYLOAD);
        s1 = a.segment(log, a.segment, 0);
        s1.dataUntil(a.term, PAYLOAD);
    }

    @After
    public void tearDown() {
        a.close();
    }

    /** A whole snapshot recording on the consensus module's snapshot stream, stopped, of {@code frames} frames. */
    private long snapshot(final int frames) throws Exception {
        final long id = a.addRecording(0, 107);
        final ArchiveTestSupport.Segment s = a.segment(id, 0, 0, 107);
        for (int i = 0; i < frames; i++) {
            s.data(PAYLOAD);
        }
        s.write();
        CatalogFixture.stop(a.dir, id, s.cursor);
        lastSnapshotSegment = s;
        return id;
    }

    private ArchiveTestSupport.Segment lastSnapshotSegment;

    private void recordingLog(final long snapshotId, final long snapshotPosition, final long secondTermBase) {
        try (RecordingLog rl = new RecordingLog(clusterDir, true)) {
            rl.appendTerm(log, 0, 0, 1);
            if (snapshotId >= 0) {
                rl.appendSnapshot(snapshotId, 0, 0, snapshotPosition, 2, -1);
            }
            if (secondTermBase >= 0) {
                rl.appendTerm(log, 1, secondTermBase, 3);
            }
        }
    }

    private ArchiveBoot.Refused assertRefused(final String reason) throws Exception {
        s0.write();
        s1.write();
        a.hostRestart();
        final TreeMap<String, String> before = a.digests();
        final ArchiveBoot.Refused r = a.refused();
        assertEquals(r.line(), reason, r.reason());
        assertEquals(78, r.exitCode());
        assertTrue(r.line(), r.line().startsWith("[ARCHIVE-TAIL] REFUSED reason=" + reason + " archive=core"));
        assertEquals("a refusal changes no file", before, a.digests());
        return r;
    }

    @Test
    public void cutBelowTheNewestSnapshot() throws Exception {
        final long snap = snapshot(3);
        final int at = s0.losePageInside(3);
        recordingLog(snap, a.segment + 1024, -1);
        final ArchiveBoot.Refused r = assertRefused("HOST_RESTART_CUT_BELOW_SNAPSHOT");
        assertTrue(r.line(), r.line().contains("cut_position=" + at + " snapshot_log_position=" + (a.segment + 1024)));
        assertEquals("reseed this member and set aside (rename, never delete) any journal folder that the engine"
            + " keeps outside the member's cluster and archive directories", r.step());
    }

    @Test
    public void cutBelowTheLastTermBase() throws Exception {
        final int at = s0.losePageInside(3);
        recordingLog(-1, 0, a.term * 2L);
        final ArchiveBoot.Refused r = assertRefused("HOST_RESTART_CUT_BELOW_TERM_BASE");
        assertTrue(r.line(), r.line().contains("cut_position=" + at + " term_base_log_position=" + a.term * 2L));
    }

    @Test
    public void damagedSnapshotRecording() throws Exception {
        final long snap = snapshot(3);
        lastSnapshotSegment.losePageInside(1);
        lastSnapshotSegment.write();
        recordingLog(snap, 0, -1);
        final ArchiveBoot.Refused r = assertRefused("HOST_RESTART_SNAPSHOT_DAMAGED");
        assertTrue(r.line(), r.line().contains("snapshot_recording=" + snap));
    }

    @Test
    public void crcMismatchWithoutALostPage() throws Exception {
        recordingLog(-1, 0, -1);
        s1.poke(s1.frames.get(2) + 500, (byte)0x55);
        final ArchiveBoot.Refused r = assertRefused("HOST_RESTART_UNEXPLAINED_DAMAGE");
        assertTrue(r.line(), r.line().contains("crc_mismatch_without_zero_page"));
    }

    @Test
    public void nonZeroWrongHeader() throws Exception {
        recordingLog(-1, 0, -1);
        s1.buffer.putInt(s1.frames.get(2) + 16, 4242, ByteOrder.LITTLE_ENDIAN);
        final ArchiveBoot.Refused r = assertRefused("HOST_RESTART_UNEXPLAINED_DAMAGE");
        assertTrue(r.line(), r.line().contains("stream_id=4242"));
    }

    @Test
    public void oddSegmentSize() throws Exception {
        recordingLog(-1, 0, -1);
        s0.write();
        s1.write();
        try (RandomAccessFile raf = new RandomAccessFile(s0.file(), "rw")) {
            raf.setLength(a.segment - 4096);
        }
        a.hostRestart();
        final TreeMap<String, String> before = a.digests();
        assertEquals("SEGMENT_SIZE", a.refused().reason());
        assertEquals(before, a.digests());
    }

    @Test
    public void journalKindWithoutShownContinuityRefusesAndCutsOnceShown() throws Exception {
        recordingLog(-1, 0, -1);
        final long journal = a.addRecording(0, 4101);
        final ArchiveTestSupport.Segment j = a.segment(journal, 0, 0, 4101);
        j.dataUntil(a.term, PAYLOAD);
        final int at = j.losePageInside(2);
        j.write();
        final ArchiveBoot.Refused r = assertRefused("HOST_RESTART_CUT_UNSUPPORTED_KIND");
        assertTrue(r.line(), r.line().contains("kind=money_journal"));

        a.proven = Set.of("money_journal");
        final ArchiveBoot.TailReport report = a.prepare();
        assertEquals(java.util.Map.of(journal, (long)at), report.cutPositions());
    }

    @Test
    public void cutBelowEveryPeersLogStart() throws Exception {
        recordingLog(-1, 0, -1);
        final int at = s1.losePageInside(1);
        final long c = a.segment + at;
        a.peers = () -> new long[] {c + 32, c + 64};
        final ArchiveBoot.Refused r = assertRefused("HOST_RESTART_CUT_BELOW_PEER_LOG_START");
        assertTrue(r.line(), r.line().contains("cut_position=" + c + " peer_log_starts=" + (c + 32) + "," + (c + 64)));

        a.peers = () -> new long[] {c + 32, 0};
        assertEquals("one peer can serve the cut range", java.util.Map.of(log, c), a.prepare().cutPositions());
    }
}
