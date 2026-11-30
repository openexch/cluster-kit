// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster;

import io.aeron.archive.ArchiveTool;
import io.aeron.archive.CatalogFixture;
import io.aeron.archive.codecs.RecordingState;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.util.EnumSet;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * The kit's own stop-position write into Aeron's catalog, held against Aeron 1.54.3 itself: after the write the
 * archive launches, Aeron's catalog view reports exactly that stop and the state VALID, ArchiveTool describes it and
 * verifies the recording with CRC-32C (and keeps it VALID), and the descriptor checksum equals the one Aeron's catalog
 * computes for the same body. A layout change in a later Aeron fails here before any member runs it.
 */
public class ArchiveDescriptorWriteRoundTripTest {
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

    private void writeStopAndCheck(final long id, final long stop) throws Exception {
        writeStopAndCheck(id, stop, true);
    }

    private void writeStopAndCheck(final long id, final long stop, final boolean verifyAccepts) throws Exception {
        final ArchiveCatalogFile.Descriptor d = ArchiveCatalogFile.read(a.dir).byId(id);
        ArchiveCatalogFile.writeStop(a.dir, d, stop, 1_764_000_000_000L);

        final int[] sums = CatalogFixture.checksums(a.dir, id);
        assertTrue("a descriptor checksum is written", sums[0] != 0);
        assertEquals("our descriptor checksum is the one Aeron's catalog computes", sums[1], sums[0]);

        assertNull(a.bootAeron());
        assertEquals(stop, a.stopOf(id));
        assertEquals(RecordingState.VALID.value(), CatalogFixture.state(a.dir, id));

        final ByteArrayOutputStream described = new ByteArrayOutputStream();
        ArchiveTool.describeRecording(new PrintStream(described, true, StandardCharsets.UTF_8), a.dir, id);
        assertTrue(described.toString(StandardCharsets.UTF_8), described.toString(StandardCharsets.UTF_8)
                .contains("stopPosition=" + stop));

        final ByteArrayOutputStream verified = new ByteArrayOutputStream();
        final boolean ok = ArchiveTool.verify(new PrintStream(verified, true, StandardCharsets.UTF_8), a.dir,
                EnumSet.of(ArchiveTool.VerifyOption.APPLY_CHECKSUM, ArchiveTool.VerifyOption.VERIFY_ALL_SEGMENT_FILES),
                "CRC-32C", f -> false);
        if (!verifyAccepts) {
            // the state a cut at a segment base leaves (the segment at the stop deleted, as Aeron's own truncate
            // does): ArchiveTool verify calls the stop past the last segment an invariant violation and marks the
            // recording INVALID. Archive.launch accepts it. Hence: never run ArchiveTool verify on a member.
            assertTrue(verified.toString(StandardCharsets.UTF_8), !ok
                    && verified.toString(StandardCharsets.UTF_8).contains("exceed max segment file position"));
            return;
        }
        assertTrue(verified.toString(StandardCharsets.UTF_8), ok);
        assertEquals(RecordingState.VALID.value(), CatalogFixture.state(a.dir, id));
        assertEquals(stop, a.stopOf(id));
    }

    @Test
    public void stopAtAFrameEnd() throws Exception {
        final long id = a.addRecording(0);
        final ArchiveTestSupport.Segment s = a.segment(id, 0, 0);
        s.data(1000);
        s.data(3000);
        s.write();
        writeStopAndCheck(id, s.cursor);
    }

    @Test
    public void stopAtASegmentBase() throws Exception {
        final long id = a.addRecording(0);
        final ArchiveTestSupport.Segment s = a.segment(id, 0, 0);
        s.fill(3000);
        s.write();
        writeStopAndCheck(id, a.segment, false); // no file at the stop: the state after a cut at a segment base
    }

    @Test
    public void stopAtTheStart() throws Exception {
        final long start = 3L * a.term + 1024;
        final long id = a.addRecording(start);
        writeStopAndCheck(id, start);
    }
}
