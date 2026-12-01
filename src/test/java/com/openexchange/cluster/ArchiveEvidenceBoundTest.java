// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.io.File;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.HexFormat;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * Evidence never blocks recovery: near the bound the removed bytes are kept cut short, at the bound they are omitted,
 * the repair runs either way, the SHA-256 of ALL removed bytes is recorded, and nothing is deleted.
 */
public class ArchiveEvidenceBoundTest {
    private static final int TORN_LENGTH = 3040;
    private ArchiveTestSupport a;
    private long id;
    private byte[] removed;

    @Before
    public void setUp() throws Exception {
        a = new ArchiveTestSupport();
        a.firstBoot();
        id = a.addRecording(0);
        final ArchiveTestSupport.Segment s = a.segment(id, 0, 0);
        s.data(1000);
        s.data(1000);
        s.data(1000);
        final int torn = s.data(3000);
        s.zero(4096, s.cursor);
        final File seg = s.write();
        removed = a.read(seg, torn, torn + TORN_LENGTH);
    }

    @After
    public void tearDown() {
        a.close();
    }

    private Path evidenceDir() {
        return a.dir.toPath().resolve(ArchiveBoot.EVIDENCE_DIR);
    }

    private String sha() throws Exception {
        return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(removed));
    }

    private Path existing(final int bytes) throws Exception {
        Files.createDirectories(evidenceDir());
        final Path old = evidenceDir().resolve("earlier.bin");
        Files.write(old, new byte[bytes]);
        return old;
    }

    @Test
    public void underTheBoundEverythingIsKept() throws Exception {
        a.durability = new ArchiveDurability(0, ArchiveDurability.Verify.RECENT, 2, 1 << 20);
        assertEquals(1, a.prepare().tailRepairs());
        final Path kept = evidenceDir().resolve(id + "-0-3168.bin");
        assertArrayEquals(removed, Files.readAllBytes(kept));
        assertTrue(a.bootRecord(), a.bootRecord().contains("evidence=" + kept.getFileName() + " evidence_sha256="
                + sha() + " removed_bytes=" + TORN_LENGTH));
    }

    @Test
    public void nearTheBoundTheEvidenceIsCutShort() throws Exception {
        final Path old = existing(9_000);
        a.durability = new ArchiveDurability(0, ArchiveDurability.Verify.RECENT, 2, 10_000);
        assertEquals("the repair still runs", 1, a.prepare().tailRepairs());
        final byte[] kept = Files.readAllBytes(evidenceDir().resolve(id + "-0-3168.bin"));
        assertEquals(1_000, kept.length);
        assertArrayEquals(java.util.Arrays.copyOf(removed, 1_000), kept);
        assertTrue(a.bootRecord(), a.bootRecord().contains("evidence=truncated kept=1000 of=" + TORN_LENGTH));
        assertTrue(a.bootRecord(), a.bootRecord().contains("evidence_sha256=" + sha()));
        assertTrue("nothing deleted", Files.exists(old));
    }

    @Test
    public void atTheBoundTheEvidenceIsOmitted() throws Exception {
        final Path old = existing(10_000);
        a.durability = new ArchiveDurability(0, ArchiveDurability.Verify.RECENT, 2, 10_000);
        assertEquals("the repair still runs", 1, a.prepare().tailRepairs());
        assertTrue(a.bootRecord(), a.bootRecord().contains("evidence=omitted evidence_bound=10000"));
        assertTrue(a.bootRecord(), a.bootRecord().contains("evidence_sha256=" + sha()));
        assertEquals("only the earlier file", 1, evidenceDir().toFile().list().length);
        assertTrue("nothing deleted", Files.exists(old));
    }
}
