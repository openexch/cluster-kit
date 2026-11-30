// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster;

import io.aeron.archive.Archive;
import org.agrona.IoUtil;
import org.junit.Test;

import java.io.File;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * CRC-32C on JDK 21 needs {@code --add-opens java.base/java.util.zip=ALL-UNNAMED}: Agrona's CRC-32C opens a private
 * JDK method in its static initialiser. Two forked JVMs: without the flag the boot is refused by name, naming the flag,
 * and no file is written; with it the archive is prepared.
 */
public class ArchiveCrc32cAccessTest {

    private static final String[] BASE_OPENS = {
        "--add-opens", "java.base/jdk.internal.misc=ALL-UNNAMED",
        "--add-opens", "java.base/java.nio=ALL-UNNAMED",
        "--add-opens", "java.base/sun.nio.ch=ALL-UNNAMED",
    };

    private static int child(final File dir, final Path out, final boolean withFlag) throws Exception {
        final List<String> cmd = new ArrayList<>();
        cmd.add(Path.of(System.getProperty("java.home"), "bin", "java").toString());
        cmd.addAll(List.of(BASE_OPENS));
        if (withFlag) {
            cmd.add("--add-opens");
            cmd.add("java.base/java.util.zip=ALL-UNNAMED");
        }
        cmd.add("-cp");
        cmd.add(System.getProperty("java.class.path"));
        cmd.add(ArchiveCrc32cAccessTest.class.getName());
        cmd.add(dir.getAbsolutePath());
        final Process p = new ProcessBuilder(cmd).redirectErrorStream(true).redirectOutput(out.toFile()).start();
        assertTrue("child finished", p.waitFor(60, TimeUnit.SECONDS));
        return p.exitValue();
    }

    @Test
    public void withoutTheFlagRefusedByNameWithItPrepared() throws Exception {
        final File root = Files.createTempDirectory("crc32c-").toFile();
        try {
            final File without = new File(root, "without");
            final Path log1 = root.toPath().resolve("without.log");
            final int exit1 = child(without, log1, false);
            final String text1 = Files.readString(log1);
            assertEquals(text1, 78, exit1);
            assertTrue(text1, text1.contains("[ARCHIVE-TAIL] REFUSED reason=CRC32C_UNAVAILABLE archive=staging"));
            assertTrue(text1, text1.contains("--add-opens java.base/java.util.zip=ALL-UNNAMED"));
            assertFalse("no file written", without.exists());

            final File with = new File(root, "with");
            final Path log2 = root.toPath().resolve("with.log");
            final int exit2 = child(with, log2, true);
            final String text2 = Files.readString(log2);
            assertEquals(text2, 0, exit2);
            assertTrue(text2, text2.contains("PREPARED"));
            assertTrue(new File(with, ArchiveBoot.MARKER_FILE).exists());
        } finally {
            IoUtil.delete(root, true);
        }
    }

    /** The child: prepare a fresh staging archive in {@code args[0]}; exit 78 on a refusal. */
    public static void main(final String[] args) throws Exception {
        final File dir = new File(args[0]);
        final Path bootId = Files.createTempFile("boot-id-", "");
        Files.writeString(bootId, UUID.randomUUID() + "\n");
        try (ArchiveBoot.TailReport r = ArchiveBoot.prepare(new Archive.Context().archiveDir(dir), ArchiveRole.STAGING,
                new ArchiveDurability(0, ArchiveDurability.Verify.RECENT, 2, 1 << 20), "test", BuildInfo.unknown(),
                System.out::println, ArchiveBoot.Options.defaults().withBootIdFile(bootId))) {
            System.out.println("PREPARED " + r.archiveDir());
        } catch (final ArchiveBoot.Refused e) {
            System.out.flush();
            System.exit(e.exitCode());
        } finally {
            Files.deleteIfExists(bootId);
        }
        System.exit(0);
    }
}
