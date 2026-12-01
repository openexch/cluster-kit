// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.io.File;
import java.nio.file.Files;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * The kill -9 shape: the last DATA frame straddles a page and every byte from a page boundary inside it to its end
 * is zero. The repair removes exactly that frame (Aeron's own erase), keeps its bytes as evidence, and Aeron then
 * boots with the stop at the torn frame's start. A second boot finds nothing to do.
 */
public class ArchiveTailTornTest {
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

    @Test
    public void tornLastFrameIsRemovedAndAeronBoots() throws Exception {
        final long id = a.addRecording(0);
        final ArchiveTestSupport.Segment s = a.segment(id, 0, 0);
        s.data(1000);
        s.data(1000);
        s.data(1000);
        final int torn = s.data(3000);
        final int end = s.cursor;
        assertTrue("the frame straddles a page", torn / 4096 != (end - 1) / 4096);
        s.zero(4096, end);
        final File seg = s.write();
        final byte[] tornBytes = a.read(seg, torn, end);

        final ArchiveBoot.TailReport r = a.prepare();
        final Throwable launch = a.bootAeron();
        assertNull("Aeron boots on the prepared archive: " + launch, launch);

        assertEquals("TORN", r.classes().get(id));
        assertEquals(1, r.tailRepairs());
        assertTrue("the torn range reads zero", ArchiveTestSupport.allZero(a.read(seg, torn, end)));
        assertEquals("the segment keeps its length", a.segment, seg.length());
        final File[] evidence = new File(a.dir, ArchiveBoot.EVIDENCE_DIR).listFiles();
        assertEquals(1, evidence.length);
        assertTrue(java.util.Arrays.equals(tornBytes, Files.readAllBytes(evidence[0].toPath())));
        assertTrue(a.bootRecord(), a.bootRecord().contains("class=TORN phase=intent"));
        assertTrue(a.bootRecord(), a.bootRecord().contains("class=TORN phase=done"));

        assertEquals("stop at the torn frame's start", torn, a.stopOf(id));
        assertEquals(java.util.Map.of(id, (long)torn), r.expectedStops());

        final ArchiveBoot.TailReport second = a.prepare();
        assertEquals(0, second.tailRepairs());
        assertEquals(0, second.stopSets());
        assertTrue("nothing selected on the second boot", second.classes().isEmpty());
    }
}
