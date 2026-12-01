// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster;

import io.aeron.archive.codecs.CatalogHeaderDecoder;
import org.agrona.SemanticVersion;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.io.File;
import java.io.RandomAccessFile;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.StandardOpenOption;
import java.util.TreeMap;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * Every tail that is not a process-kill tail is refused by name with its manual step (exit 78), and the refusal
 * changes no file: a CRC mismatch without the tear signature, two torn frames, data after the tail, an interior CRC
 * mismatch, a wrong header, an odd segment size, a segment name that does not parse, an older catalog layout.
 */
public class ArchiveTailRefusalsTest {
    private ArchiveTestSupport a;
    private long id;
    private ArchiveTestSupport.Segment s;

    @Before
    public void setUp() throws Exception {
        a = new ArchiveTestSupport();
        a.firstBoot();
        id = a.addRecording(0);
        s = a.segment(id, 0, 0);
        s.data(1000);
        s.data(1000);
        s.data(1000);
    }

    @After
    public void tearDown() {
        a.close();
    }

    private ArchiveBoot.Refused assertRefused(final String reason) throws Exception {
        final TreeMap<String, String> before = a.digests();
        final ArchiveBoot.Refused r = a.refused();
        assertEquals(r.line(), reason, r.reason());
        assertEquals(78, r.exitCode());
        assertTrue(r.line(), r.line().startsWith("[ARCHIVE-TAIL] REFUSED reason=" + reason + " archive=staging dir="));
        assertTrue(r.line(), r.line().contains(" step="));
        assertTrue(r.line(), !r.step().contains("ArchiveTool verify"));
        assertEquals("a refusal changes no file", before, a.digests());
        return r;
    }

    @Test
    public void crcMismatchWithDataInTheLastPage() throws Exception {
        final int last = s.data(3000);
        s.poke(last + 100, (byte)0x55); // a changed byte, every page still holds data
        s.write();
        final ArchiveBoot.Refused r = assertRefused("CRC_MISMATCH_NO_TEAR");
        assertTrue(r.line(), r.line().contains("straddles=1"));
        assertTrue(r.step(), r.step().startsWith("not a process-kill tail"));
    }

    @Test
    public void crcMismatchInsideOnePage() throws Exception {
        final int last = s.data(200);
        s.poke(last + 100, (byte)0x55);
        s.write();
        final ArchiveBoot.Refused r = assertRefused("CRC_MISMATCH_NO_TEAR");
        assertTrue(r.line(), r.line().contains("straddles=0"));
    }

    @Test
    public void twoTornFrames() throws Exception {
        s.dataUntil(8192 - 2000, 1000);
        final int first = s.data(3000);   // straddles 8192
        final int second = s.data(5000);  // straddles 12288
        final int end = s.cursor;
        s.zero((first / 4096 + 1) * 4096, second);
        s.zero((second / 4096 + 1) * 4096, end);
        s.write();
        assertRefused("MULTIPLE_TORN");
    }

    @Test
    public void nonZeroByteAfterTheTail() throws Exception {
        s.data(1000);
        s.poke(s.cursor + 5000, (byte)1);
        s.write();
        assertRefused("DATA_AFTER_TAIL");
    }

    @Test
    public void interiorCrcMismatch() throws Exception {
        s.poke(1056 + 200, (byte)0x55);
        s.data(1000);
        s.write();
        assertRefused("INTERIOR_CRC_MISMATCH");
    }

    @Test
    public void wrongTermIdInAHeader() throws Exception {
        final int last = s.data(1000);
        s.buffer.putInt(last + 20, 999, ByteOrder.LITTLE_ENDIAN);
        s.write();
        final ArchiveBoot.Refused r = assertRefused("HEADER_MISMATCH");
        assertTrue(r.line(), r.line().contains("term_id=999"));
    }

    @Test
    public void oddSegmentSize() throws Exception {
        final File f = s.write();
        try (RandomAccessFile raf = new RandomAccessFile(f, "rw")) {
            raf.setLength(a.segment - 4096);
        }
        assertRefused("SEGMENT_SIZE");
    }

    @Test
    public void segmentNameThatDoesNotParse() throws Exception {
        s.write();
        Files.createFile(new File(a.dir, id + "-x12.rec").toPath());
        assertRefused("SEGMENT_NAME");
    }

    @Test
    public void catalogMajorVersionTwo() throws Exception {
        s.write();
        try (FileChannel ch = FileChannel.open(new File(a.dir, "archive.catalog").toPath(), StandardOpenOption.WRITE)) {
            final ByteBuffer v = ByteBuffer.allocate(4).order(ByteOrder.LITTLE_ENDIAN);
            v.putInt(0, SemanticVersion.compose(2, 0, 0));
            ch.write(v, CatalogHeaderDecoder.versionEncodingOffset());
        }
        final ArchiveBoot.Refused r = assertRefused("CATALOG_VERSION");
        assertTrue(r.line(), r.line().contains("catalog_major=2"));
    }
}
