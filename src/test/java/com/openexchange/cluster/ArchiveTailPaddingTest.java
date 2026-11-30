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
 * A padding frame as the last fragment, straddling a page: the recorder writes only its header and no CRC, so Aeron
 * 1.54.3 cannot validate it. It is complete by construction; the stop is written at the term end.
 */
public class ArchiveTailPaddingTest {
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
    public void straddlingPaddingIsKeptAndStopIsTheTermEnd() throws Exception {
        final long id = a.addRecording(0);
        final ArchiveTestSupport.Segment s = a.segment(id, 0, 0);
        s.dataUntil(a.term - 10_000, 1000);
        final int pad = s.pad();
        assertEquals(a.term, s.cursor);
        assertTrue("the padding straddles a page", pad / 4096 != (a.term - 1) / 4096);
        final File seg = s.write();
        final byte[] before = a.read(seg, 0, a.term);

        final ArchiveBoot.TailReport r = a.prepare();
        final Throwable launch = a.bootAeron();
        assertNull("Aeron boots on the prepared archive: " + launch, launch);

        assertEquals("PADDING_STRADDLE", r.classes().get(id));
        assertEquals(1, r.stopSets());
        assertArrayEquals("no byte removed", before, a.read(seg, 0, a.term));
        assertEquals("stop at the term end", a.term, a.stopOf(id));
    }
}
