// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.io.File;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * 64 MiB segments, where Aeron's recovery reads in 1 MiB chunks: the decision must not depend on where a chunk ends.
 * The scan reads whole frames by file offset.
 */
public class ArchiveTailLargeSegmentTest {
    private static final int MIB = 1024 * 1024;
    private ArchiveTestSupport a;

    @Before
    public void setUp() throws Exception {
        a = new ArchiveTestSupport();
        a.term = 16 * MIB;
        a.segment = 64 * MIB;
        a.firstBoot();
    }

    @After
    public void tearDown() {
        a.close();
    }

    /** Recording start inside a page; the torn last frame lies in a later chunk, which starts inside a page. */
    @Test
    public void tornInLaterChunk() throws Exception {
        final int start = 1056;
        final long id = a.addRecording(start);
        final ArchiveTestSupport.Segment s = a.segment(id, 0, start);
        s.dataUntil(MIB + start + 8192, 4000);
        int torn = s.data(4000);
        while (torn / 4096 == (s.cursor - 1) / 4096) {
            torn = s.data(4000);
        }
        final int end = s.cursor;
        final int boundary = (torn / 4096 + 1) * 4096;
        s.zero(boundary, end);
        final File seg = s.write();

        final ArchiveBoot.TailReport r = a.prepare();
        final Throwable launch = a.bootAeron();
        assertNull("Aeron boots on the prepared archive: " + launch, launch);

        assertEquals("TORN", r.classes().get(id));
        assertTrue(ArchiveTestSupport.allZero(a.read(seg, torn, end)));
        assertEquals("stop at the torn frame start " + torn + ", not past it at " + end, torn, a.stopOf(id));
    }

    /** A complete, CRC-valid last frame crossing file offset 1 MiB (a chunk end and a page boundary). */
    @Test
    public void validAcrossChunkEnd() throws Exception {
        final long id = a.addRecording(0);
        final ArchiveTestSupport.Segment s = a.segment(id, 0, 0);
        s.dataUntil(MIB - 2048, 4000);
        final int last = s.data(4000);
        final int end = s.cursor;
        assertTrue("the frame crosses 1 MiB", last < MIB && end > MIB);
        final File seg = s.write();
        final byte[] before = a.read(seg, last, end);

        final ArchiveBoot.TailReport r = a.prepare();
        final Throwable launch = a.bootAeron();
        assertNull("Aeron boots on the prepared archive: " + launch, launch);

        assertEquals("VALID_STRADDLE", r.classes().get(id));
        assertArrayEquals("frame bytes unchanged", before, a.read(seg, last, end));
        assertEquals("stop at the frame end", end, a.stopOf(id));
    }
}
