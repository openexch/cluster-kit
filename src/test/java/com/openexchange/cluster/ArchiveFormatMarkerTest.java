// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster;

import io.aeron.archive.CatalogFixture;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.TreeMap;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * Every row of the format marker guard: a fresh directory gets the marker; a directory with data and no valid marker,
 * a marker without a catalog next to segment files, and a catalog descriptor without a checksum are refused by name,
 * and a refusal changes no file.
 */
public class ArchiveFormatMarkerTest {
    private ArchiveTestSupport a;

    @Before
    public void setUp() throws Exception {
        a = new ArchiveTestSupport();
    }

    @After
    public void tearDown() {
        a.close();
    }

    private Path marker() {
        return a.dir.toPath().resolve(ArchiveBoot.MARKER_FILE);
    }

    private void assertRefusedUnchanged(final String reason) throws Exception {
        final TreeMap<String, String> before = a.digests();
        final ArchiveBoot.Refused r = a.refused();
        assertEquals(r.line(), reason, r.reason());
        assertEquals(EngineLifecycle.EXIT_CONFIG, r.exitCode());
        assertTrue(r.line(), r.line().startsWith("[ARCHIVE-TAIL] REFUSED reason=" + reason + " archive=staging"));
        assertTrue(r.line(), r.line().contains(" step=this directory was not created with record checksums"));
        assertTrue(a.lines.toString(), a.lines.contains(r.line()));
        assertEquals("a refusal changes no file", before, a.digests());
    }

    @Test
    public void freshDirectoryGetsTheMarkerAndAWipeGetsANewOne() throws Exception {
        a.firstBoot();
        final String text = Files.readString(marker(), StandardCharsets.US_ASCII);
        assertTrue(text, text.startsWith("format=oe-archive-format/1\nrecord_checksum=crc32c\n"
                + "created_by=staging/abcdef1\naeron=1.54.3\ncreated_at_epoch_ms="));
        assertNull(ArchiveBoot.markerInvalid(marker()));
        assertTrue(Files.exists(a.dir.toPath().resolve(ArchiveBoot.HOST_FILE)));

        // a wipe (member restore) and the first boot again: one marker per empty directory
        org.agrona.IoUtil.delete(a.dir, false);
        assertTrue(!Files.exists(marker()));
        a.firstBoot();
        assertNull(ArchiveBoot.markerInvalid(marker()));
    }

    @Test
    public void catalogWithoutMarkerIsRefused() throws Exception {
        a.dir.mkdirs();
        a.addRecording(0);
        assertRefusedUnchanged("ARCHIVE_NO_CHECKSUM_MARKER");
    }

    @Test
    public void segmentFilesWithoutMarkerAreRefused() throws Exception {
        a.dir.mkdirs();
        a.segment(3, 0, 0).write();
        assertRefusedUnchanged("ARCHIVE_NO_CHECKSUM_MARKER");
    }

    @Test
    public void malformedMarkersAreRefused() throws Exception {
        a.firstBoot();
        a.addRecording(0);
        final String good = Files.readString(marker(), StandardCharsets.US_ASCII);
        final String body = good.substring(0, good.lastIndexOf("sha256="));
        for (final String bad : List.of(
                good.replace("crc32c", "crc32x"),                                  // digest mismatch
                seal(body.replace("record_checksum=crc32c", "record_checksum=crc32")), // not crc32c
                seal(body + "extra=1\n"),                                          // unknown key
                seal(body.replace("format=oe-archive-format/1", "format=oe-archive-format/2")),
                seal(body.replace("created_by=staging/abcdef1", "created_by=nobody/abcdef1")),
                "garbage")) {
            Files.writeString(marker(), bad, StandardCharsets.US_ASCII);
            assertRefusedUnchanged("ARCHIVE_MARKER_INVALID");
        }
    }

    @Test
    public void markerWithSegmentFilesButNoCatalogIsRefused() throws Exception {
        a.firstBoot();
        a.segment(0, 0, 0).write();
        assertRefusedUnchanged("ARCHIVE_CATALOG_MISSING");
    }

    @Test
    public void descriptorWithoutChecksumContradictsTheMarker() throws Exception {
        a.firstBoot();
        CatalogFixture.addRecordingWithoutChecksum(a.dir, 0, ArchiveTestSupport.INITIAL_TERM_ID, a.segment, a.term,
                ArchiveTestSupport.LOG_STREAM);
        assertRefusedUnchanged("ARCHIVE_MARKER_CONTRADICTED");
    }

    static String seal(final String body) {
        final byte[] covered = body.getBytes(StandardCharsets.US_ASCII);
        return body + "sha256=" + OffBoxWatermark.sha256Hex(covered, covered.length) + "\n";
    }
}
