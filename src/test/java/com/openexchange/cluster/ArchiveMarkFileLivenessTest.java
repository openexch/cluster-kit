// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster;

import io.aeron.archive.Archive;
import io.aeron.archive.ArchiveThreadingMode;
import io.aeron.archive.ArchivingMediaDriver;
import io.aeron.archive.codecs.MessageHeaderDecoder;
import io.aeron.archive.codecs.mark.MarkFileHeaderDecoder;
import io.aeron.driver.MediaDriver;
import io.aeron.driver.ThreadingMode;
import org.agrona.IoUtil;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.io.File;
import java.lang.reflect.Field;
import java.nio.MappedByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * The mark-file probe, the second check after the OS lock: a live archive (its activity timestamp moves) is refused;
 * a cleanly closed one passes at once; a killed one (a recent timestamp that no longer moves) passes once it ages past
 * Aeron's liveness timeout, so a kill followed by an immediate restart is never refused; a file without the message
 * header is not probed. The timeout is Aeron's.
 */
public class ArchiveMarkFileLivenessTest {
    private File root;
    private File archiveDir;

    @Before
    public void setUp() throws Exception {
        root = Files.createTempDirectory("mark-probe-").toFile();
        archiveDir = new File(root, "archive");
    }

    @After
    public void tearDown() {
        IoUtil.delete(root, true);
    }

    private File markFile() {
        return new File(archiveDir, "archive-mark.dat");
    }

    private void probe() throws Exception {
        ArchiveBoot.probeMarkFile(ArchiveRole.STAGING, archiveDir, markFile(), System::currentTimeMillis);
    }

    private ArchivingMediaDriver launch() {
        final String aeronDir = new File(root, "aeron").getAbsolutePath();
        return ArchivingMediaDriver.launch(new MediaDriver.Context().aeronDirectoryName(aeronDir)
                        .threadingMode(ThreadingMode.SHARED).dirDeleteOnStart(true).dirDeleteOnShutdown(true),
                new Archive.Context().aeronDirectoryName(aeronDir).archiveDir(archiveDir)
                        .controlChannel("aeron:udp?endpoint=localhost:0").localControlChannel("aeron:ipc")
                        .replicationChannel("aeron:udp?endpoint=localhost:0").recordingEventsEnabled(false)
                        .threadingMode(ArchiveThreadingMode.SHARED).deleteArchiveOnStart(false));
    }

    @Test
    public void livenessTimeoutIsAerons() throws Exception {
        final Field f = Archive.Configuration.class.getDeclaredField("LIVENESS_TIMEOUT_MS");
        f.setAccessible(true);
        assertEquals(f.getLong(null), ArchiveBoot.MARK_FILE_LIVENESS_TIMEOUT_MS);
    }

    @Test
    public void liveArchiveIsRefusedClosedOnePasses() throws Exception {
        try (ArchivingMediaDriver ignored = launch()) {
            try {
                probe();
                fail("a live archive must be refused");
            } catch (final ArchiveBoot.Refused r) {
                assertEquals("ARCHIVE_ACTIVE", r.reason());
                assertTrue(r.line(), r.line().contains("activity_timestamp_moving=1"));
            }
        }
        final long t0 = System.currentTimeMillis();
        probe();
        assertTrue("a cleanly closed archive passes at once", System.currentTimeMillis() - t0 < 2_000);
    }

    @Test
    public void killedArchiveRestartedAtOncePassesAfterTheTimeout() throws Exception {
        try (ArchivingMediaDriver ignored = launch()) {
            Thread.sleep(10);
        }
        // the state a SIGKILL leaves: a recent activity timestamp that nobody moves any more
        final MappedByteBuffer m = IoUtil.mapExistingFile(markFile(), FileChannel.MapMode.READ_WRITE, "mark");
        try {
            new UnsafeBuffer(m).putLongVolatile(MessageHeaderDecoder.ENCODED_LENGTH
                    + MarkFileHeaderDecoder.activityTimestampEncodingOffset(), System.currentTimeMillis());
            m.force();
        } finally {
            IoUtil.unmap(m);
        }
        final long t0 = System.currentTimeMillis();
        probe();
        final long waited = System.currentTimeMillis() - t0;
        assertTrue("waited " + waited + " ms for the stale timestamp to age out", waited >= 9_000);
    }

    @Test
    public void aFileWithoutTheMessageHeaderIsNotProbed() throws Exception {
        archiveDir.mkdirs();
        Files.write(markFile().toPath(), new byte[8192]);
        probe();
    }
}
