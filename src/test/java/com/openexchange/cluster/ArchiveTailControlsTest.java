// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster;

import io.aeron.archive.CatalogFixture;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.util.TreeMap;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

/**
 * Negative controls: each rule of the tail repair switched off through a test seam, so the bad outcome the rule
 * prevents is seen to happen. Each control states the named failure the real test would report.
 */
public class ArchiveTailControlsTest {
    private ArchiveTestSupport a;

    @Before
    public void setUp() throws Exception {
        a = new ArchiveTestSupport();
        a.firstBoot();
    }

    @After
    public void tearDown() {
        a.close();
    }

    /** The T1 shape: three frames, then a straddling frame torn at the page boundary. */
    private long torn() throws Exception {
        final long id = a.addRecording(0);
        final ArchiveTestSupport.Segment s = a.segment(id, 0, 0);
        s.data(1000);
        s.data(1000);
        s.data(1000);
        s.data(3000);
        s.zero(4096, s.cursor);
        s.write();
        return id;
    }

    @Test
    public void repairOffLeavesAeronsRefusal() throws Exception {
        torn();
        a.seams.repairOff = true;
        a.prepare();
        final Throwable launch = a.bootAeron();
        assertNotNull(launch);
        assertTrue(String.valueOf(launch), launch.getMessage().contains("Found potentially incomplete last fragment"));
    }

    @Test
    public void stopWriteOffLeavesAeronsRefusalOnAStraddlingPadding() throws Exception {
        final long id = a.addRecording(0);
        final ArchiveTestSupport.Segment s = a.segment(id, 0, 0);
        s.dataUntil(a.term - 10_000, 1000);
        s.pad();
        s.write();
        a.seams.stopWriteOff = true;
        a.prepare();
        final Throwable launch = a.bootAeron();
        assertNotNull(launch);
        assertTrue(String.valueOf(launch), launch.getMessage().contains("Found potentially incomplete last fragment"));
    }

    @Test
    public void tearCheckOffRemovesAFrameWithoutTheTearSignature() throws Exception {
        final long id = a.addRecording(0);
        final ArchiveTestSupport.Segment s = a.segment(id, 0, 0);
        s.data(1000);
        s.data(1000);
        final int last = s.data(3000);
        assertTrue(last / 4096 != (s.cursor - 1) / 4096);
        s.poke(last + 100, (byte)0x55); // a CRC mismatch, every page still holds data
        s.write();
        a.seams.tearCheckOff = true;
        assertEquals("removed a frame without the tear signature", "TORN", a.prepare().classes().get(id));
    }

    @Test
    public void zeroTailCheckOffAcceptsDataAfterTheTail() throws Exception {
        final long id = a.addRecording(0);
        final ArchiveTestSupport.Segment s = a.segment(id, 0, 0);
        s.data(1000);
        s.poke(s.cursor + 5000, (byte)1);
        s.write();
        a.seams.zeroTailCheckOff = true;
        assertEquals("accepted data after the tail", "CLEAN", a.prepare().classes().get(id));
    }

    @Test
    public void selectionWidenedTouchesAStoppedRecording() throws Exception {
        final long id = torn();
        CatalogFixture.stop(a.dir, id, 3168);
        final TreeMap<String, String> before = a.digests();
        a.prepare();
        assertEquals("a stopped recording is never touched", before.get("0-0.rec"), a.digests().get("0-0.rec"));
        assertEquals(before.get("archive.catalog"), a.digests().get("archive.catalog"));
        a.seams.selectStopped = true;
        a.prepare();
        assertNotEquals("touched a stopped recording", before.get("0-0.rec"), a.digests().get("0-0.rec"));
    }

    @Test
    public void markerGuardOffBootsAnUnmarkedArchive() throws Exception {
        try (ArchiveTestSupport b = new ArchiveTestSupport()) {
            b.dir.mkdirs();
            b.addRecording(0);
            assertEquals("ARCHIVE_NO_CHECKSUM_MARKER", b.refused().reason());
            b.seams.markerGuardOff = true;
            // the host state file is the next guard; with the marker guard off the first boot of this directory
            // writes neither, so the unmarked archive goes through
            java.nio.file.Files.write(b.dir.toPath().resolve(ArchiveBoot.HOST_FILE), ArchiveBoot.encodeHostState(
                    java.nio.file.Files.readString(b.bootIdFile).trim(), 0, 1 << 20, 1, "unknown", 1));
            b.prepare();
            assertTrue("booted an unmarked archive",
                    !java.nio.file.Files.exists(b.dir.toPath().resolve(ArchiveBoot.MARKER_FILE)));
        }
    }
}
