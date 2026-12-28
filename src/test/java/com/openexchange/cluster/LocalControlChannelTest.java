// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster;

import io.aeron.archive.Archive;
import io.aeron.archive.ArchiveThreadingMode;
import io.aeron.archive.ArchivingMediaDriver;
import io.aeron.archive.client.AeronArchive;
import io.aeron.driver.MediaDriver;
import io.aeron.driver.ThreadingMode;
import org.agrona.IoUtil;
import org.junit.Test;

import java.io.File;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.stream.Stream;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/** What a client of the archive takes in the driver's directory, on a driver whose own terms are 16 MiB. */
public class LocalControlChannelTest {

    private static final int DRIVER_TERM = 16 * 1024 * 1024;

    @Test(timeout = 60_000)
    public void aSessionTakesTwoShortLogs() throws Exception {
        final File dir = Files.createTempDirectory("local-control-").toFile();
        final String aeronDir = new File(dir, "aeron").getAbsolutePath();
        try (ArchivingMediaDriver driver = ArchivingMediaDriver.launch(
                new MediaDriver.Context().aeronDirectoryName(aeronDir).threadingMode(ThreadingMode.SHARED)
                        .ipcTermBufferLength(DRIVER_TERM).dirDeleteOnStart(true),
                new Archive.Context().aeronDirectoryName(aeronDir).archiveDir(new File(dir, "archive"))
                        .controlChannel("aeron:udp?endpoint=localhost:0")
                        .localControlChannel(StagingArchive.LOCAL_CONTROL_CHANNEL)
                        .replicationChannel("aeron:udp?endpoint=localhost:0").recordingEventsEnabled(false)
                        .segmentFileLength(1024 * 1024).threadingMode(ArchiveThreadingMode.SHARED));
             AeronArchive client = AeronArchive.connect(new AeronArchive.Context().aeronDirectoryName(aeronDir)
                     .controlRequestChannel(StagingArchive.LOCAL_CONTROL_CHANNEL)
                     .controlResponseChannel(StagingArchive.LOCAL_CONTROL_CHANNEL))) {
            assertEquals(0, client.listRecordings(0, 10, (a, b, c, d, e, f, g, h, i, j, k, l, m, n, o, p) -> { }));
            final List<Long> logs;
            try (Stream<Path> files = Files.walk(Path.of(aeronDir))) {
                logs = files.filter(f -> f.toString().endsWith(".logbuffer")).map(f -> f.toFile().length()).toList();
            }
            assertEquals("requests and responses: " + logs, 2, logs.size());
            for (final long length : logs) {
                assertTrue("a log of " + length + " bytes", length >= 3L * StagingArchive.LOCAL_CONTROL_TERM_LENGTH
                        && length < 4L * StagingArchive.LOCAL_CONTROL_TERM_LENGTH);
            }
        } finally {
            IoUtil.delete(dir, true);
        }
    }
}
