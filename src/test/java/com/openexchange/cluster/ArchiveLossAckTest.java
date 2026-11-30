// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster;

import org.agrona.IoUtil;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * The host-restart loss flag: raised by a cut, read on every scrape (gauge 1, the health text), acknowledged by an
 * operator through the CLI (gauge 0 without a restart, the acked file kept with who, when and why), and a malformed
 * flag reported as such and never cleared.
 */
public class ArchiveLossAckTest {
    private File dir;

    @Before
    public void setUp() throws Exception {
        dir = Files.createTempDirectory("loss-ack-").toFile();
    }

    @After
    public void tearDown() {
        IoUtil.delete(dir, true);
    }

    @Test
    public void raiseReadAck() throws Exception {
        assertEquals("archive_x_archive_host_restart_loss_unacked{archive=\"core\"} 0\n".replace("archive_x", "core"),
                ArchiveLossAck.metricsLines(dir, "core", ArchiveRole.CORE));
        ArchiveLossAck.raise(dir, "recording=0 kind=log cut_position=4096 previous_end=9000");
        ArchiveLossAck.raise(dir, "recording=3 kind=log cut_position=8192 previous_end=9000");
        final ArchiveLossAck.Status s = ArchiveLossAck.status(dir);
        assertTrue(s.pending());
        assertFalse(s.invalid());
        assertEquals(2, s.cuts().size());
        assertEquals("rejoined after host restart with possible loss of acknowledged data; cut at 4096, 8192",
                s.healthText());
        assertEquals("core_archive_host_restart_loss_unacked{archive=\"core\"} 1\n",
                ArchiveLossAck.metricsLines(dir, "core", ArchiveRole.CORE));

        final Path acked = ArchiveLossAck.ack(dir, "emre", "reviewed the cut", 1_764_000_000_000L);
        assertEquals(ArchiveLossAck.ACKED_PREFIX + "1764000000000", acked.getFileName().toString());
        assertEquals("core_archive_host_restart_loss_unacked{archive=\"core\"} 0\n",
                ArchiveLossAck.metricsLines(dir, "core", ArchiveRole.CORE));
        final String text = Files.readString(acked, StandardCharsets.US_ASCII);
        assertTrue(text, text.contains("cut=recording=0 kind=log cut_position=4096")
                && text.endsWith("acked_by=emre\nacked_at_epoch_ms=1764000000000\nnote=reviewed the cut\n"));
        assertFalse(Files.exists(ArchiveLossAck.pendingFile(dir)));
    }

    @Test
    public void malformedFlagIsReportedAndNeverCleared() throws Exception {
        Files.writeString(ArchiveLossAck.pendingFile(dir), "format=oe-host-restart-loss/1\ncut=x\nsha256=00\n");
        final ArchiveLossAck.Status s = ArchiveLossAck.status(dir);
        assertTrue(s.pending() && s.invalid());
        assertEquals("core_archive_host_restart_loss_unacked{archive=\"core\",flag_invalid=\"1\"} 1\n",
                ArchiveLossAck.metricsLines(dir, "core", ArchiveRole.CORE));
        try {
            ArchiveLossAck.ack(dir, "emre", "note", 1L);
            fail("a malformed flag is not acknowledged by the tool");
        } catch (final ArchiveLossAck.Refusal expected) {
            assertTrue(expected.getMessage(), expected.getMessage().contains("malformed"));
        }
        assertTrue("never cleared", Files.exists(ArchiveLossAck.pendingFile(dir)));

        // a new cut on top of a malformed flag: the malformed one is moved aside, never deleted
        ArchiveLossAck.raise(dir, "recording=0 kind=log cut_position=1");
        assertFalse(ArchiveLossAck.status(dir).invalid());
        assertEquals(1, dir.list((d, n) -> n.startsWith(ArchiveLossAck.INVALID_PREFIX)).length);
    }

    @Test
    public void ackNeedsOperatorAndNote() throws Exception {
        ArchiveLossAck.raise(dir, "recording=0 kind=log cut_position=1");
        for (final String[] bad : List.of(new String[] {"", "n"}, new String[] {"op", " "},
                new String[] {null, "n"})) {
            try {
                ArchiveLossAck.ack(dir, bad[0], bad[1], 1L);
                fail("refused without operator and note");
            } catch (final ArchiveLossAck.Refusal expected) {
                assertTrue(ArchiveLossAck.status(dir).pending());
            }
        }
    }

    /** The CLI an operator runs, in its own JVM. */
    @Test
    public void theCommandLine() throws Exception {
        ArchiveLossAck.raise(dir, "recording=0 kind=log cut_position=4096");
        final Path out = dir.toPath().resolve("cli.log");
        final Process p = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-cp", System.getProperty("java.class.path"), ArchiveLossAck.class.getName(), dir.getAbsolutePath(),
                "--operator", "emre", "--note", "checked on the console").redirectErrorStream(true)
                .redirectOutput(out.toFile()).start();
        assertTrue(p.waitFor(60, TimeUnit.SECONDS));
        assertEquals(Files.readString(out), 0, p.exitValue());
        assertFalse(ArchiveLossAck.status(dir).pending());

        final Process again = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-cp", System.getProperty("java.class.path"), ArchiveLossAck.class.getName(), dir.getAbsolutePath(),
                "--operator", "emre", "--note", "x").redirectErrorStream(true).redirectOutput(out.toFile()).start();
        assertTrue(again.waitFor(60, TimeUnit.SECONDS));
        assertEquals("nothing pending: refused", 78, again.exitValue());
    }
}
