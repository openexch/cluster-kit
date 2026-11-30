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
 * A complete last frame whose payload after a page boundary is all zeros (a legitimate message, not a tear): its CRC
 * matches, so nothing is cut; the stop is written at its end so Aeron does not judge it by its empty page.
 */
public class ArchiveTailLegitZeroTest {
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
    public void completeFrameWithZeroPayloadIsKept() throws Exception {
        final long id = a.addRecording(0);
        final ArchiveTestSupport.Segment s = a.segment(id, 0, 0);
        s.data(1000);
        s.data(1000);
        s.data(1000);
        final int last = s.data(3000, 4096);
        final int end = s.cursor;
        final File seg = s.write();
        final byte[] before = a.read(seg, last, end);

        final ArchiveBoot.TailReport r = a.prepare();
        final Throwable launch = a.bootAeron();
        assertNull("Aeron boots on the prepared archive: " + launch, launch);

        assertEquals("VALID_STRADDLE", r.classes().get(id));
        assertEquals(0, r.tailRepairs());
        assertEquals(1, r.stopSets());
        assertArrayEquals("nothing cut", before, a.read(seg, last, end));
        assertEquals("stop at the frame end", end, a.stopOf(id));
        assertTrue(a.lines.toString(), a.lines.toString().contains("class=VALID_STRADDLE"));
    }
}
