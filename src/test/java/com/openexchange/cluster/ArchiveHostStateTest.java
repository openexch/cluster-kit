// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.TreeMap;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * Host restart detection by the kernel boot id: every row of the host state table, the boot id source, and the
 * lowest sync level since the host booted (dirty pages of a level-0 run stay dirty under a later level-1 run).
 */
public class ArchiveHostStateTest {
    private ArchiveTestSupport a;

    @Before
    public void setUp() throws Exception {
        a = new ArchiveTestSupport();
    }

    @After
    public void tearDown() {
        a.close();
    }

    private Path hostFile() {
        return a.dir.toPath().resolve(ArchiveBoot.HOST_FILE);
    }

    private ArchiveBoot.HostState host() throws Exception {
        return ArchiveBoot.HostState.parse(Files.readAllBytes(hostFile()));
    }

    private void assertRefusedUnchanged(final String reason) throws Exception {
        final TreeMap<String, String> before = a.digests();
        final ArchiveBoot.Refused r = a.refused();
        assertEquals(r.line(), reason, r.reason());
        assertEquals(78, r.exitCode());
        assertEquals("a refusal changes no file", before, a.digests());
    }

    @Test
    public void freshDirectoryRecordsThisBoot() throws Exception {
        a.durability = ArchiveTestSupport.durability(1);
        a.firstBoot();
        final ArchiveBoot.HostState h = host();
        assertEquals(Files.readString(a.bootIdFile).trim(), h.bootId());
        assertEquals(1, h.minLevel());
        assertEquals(ProcessHandle.current().pid(), h.pid());
        assertEquals("abcdef1", h.build());
        assertTrue(h.fileIoMaxLength() > 0);
    }

    @Test
    public void dataWithoutHostFileIsRefused() throws Exception {
        a.firstBoot();
        a.addRecording(0);
        Files.delete(hostFile());
        assertRefusedUnchanged("ARCHIVE_HOST_STATE_MISSING");
    }

    @Test
    public void malformedOrTamperedHostFileIsRefused() throws Exception {
        a.firstBoot();
        a.addRecording(0);
        final String good = Files.readString(hostFile(), StandardCharsets.US_ASCII);
        final String body = good.substring(0, good.lastIndexOf("sha256="));
        for (final String bad : new String[] {
                good.replace("min_sync_level_since_boot=0", "min_sync_level_since_boot=1"), // digest
                ArchiveFormatMarkerTest.seal(body + "extra=1\n"),
                ArchiveFormatMarkerTest.seal(body.replace("min_sync_level_since_boot=0",
                        "min_sync_level_since_boot=3")),
                ArchiveFormatMarkerTest.seal(body.replaceFirst("boot_id=[^\n]*", "boot_id=NOT-A-UUID")),
                ""}) {
            Files.writeString(hostFile(), bad, StandardCharsets.US_ASCII);
            assertRefusedUnchanged("ARCHIVE_HOST_STATE_INVALID");
        }
    }

    @Test
    public void bootIdSourceMissingOrNotAUuidIsRefused() throws Exception {
        a.firstBoot();
        a.addRecording(0);
        Files.delete(a.bootIdFile);
        assertRefusedUnchanged("HOST_BOOT_ID_UNAVAILABLE");
        Files.writeString(a.bootIdFile, "not-a-uuid\n");
        assertRefusedUnchanged("HOST_BOOT_ID_UNAVAILABLE");
    }

    @Test
    public void sameIdOtherIdSameIdAndTheMinimumLevel() throws Exception {
        a.durability = ArchiveTestSupport.durability(1);
        a.firstBoot();
        a.addRecording(0);

        a.durability = ArchiveTestSupport.durability(0);
        assertFalse(a.prepare().hostRestart());
        assertEquals("a level-0 run lowers the minimum", 0, host().minLevel());

        a.durability = ArchiveTestSupport.durability(2);
        assertFalse(a.prepare().hostRestart());
        assertEquals("a later level-2 run on the same boot does not raise it", 0, host().minLevel());

        a.hostRestart();
        final String now = Files.readString(a.bootIdFile).trim();
        final ArchiveBoot.TailReport r = a.prepare();
        assertTrue(r.hostRestart());
        assertEquals("the host restart is judged at the recorded minimum", 0, r.effectiveLevel);
        assertEquals(now, host().bootId());
        assertEquals("a new boot starts from the configured level", 2, host().minLevel());

        assertFalse(a.prepare().hostRestart());
        assertEquals(2, host().minLevel());
    }
}
